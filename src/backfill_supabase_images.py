import hashlib
import os
import sys
import httpx
from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dish_image_agent import (
    _load_runtime_secrets,
    generate_and_upload_dish_image,
    get_s3_client,
    is_complete_menu_dish,
    normalize_dish_name,
)


def _get_existing_s3_slugs(s3, bucket: str, region: str) -> dict[str, str]:
    slug_map: dict[str, str] = {}
    s3_host = ".".join([bucket, "s3", region, "amazonaws", "com"])
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix="dish-images/"):
        for obj in page.get("Contents", []):
            key = obj.get("Key", "")
            filename = key.rsplit("/", 1)[-1]
            if "." in filename:
                slug = filename.rsplit(".", 1)[0]
                slug_map[slug] = f"https://{s3_host}/{key}"
    return slug_map


def _patch_ids(sb_url: str, headers: dict, row_ids: list[str], s3_url: str) -> None:
    for i in range(0, len(row_ids), 100):
        chunk = row_ids[i : i + 100]
        resp = httpx.patch(
            f"{sb_url}/rest/v1/menu_items",
            headers=headers,
            params={"id": f"in.({','.join(chunk)})"},
            json={"image_url": s3_url},
            timeout=20.0,
        )
        resp.raise_for_status()


def backfill_supabase_images(batch_limit: int = 25) -> None:
    load_dotenv()
    _load_runtime_secrets()

    sb_url = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
    sb_key = os.getenv("SUPABASE_SERVICE_ROLE_KEY", os.getenv("SUPABASE_KEY", "")).strip()
    bucket = os.getenv("S3_BUCKET_NAME", os.getenv("AWS_S3_BUCKET", "")).strip()
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-2").strip()

    if not sb_url or not sb_key:
        raise RuntimeError("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required")
    if not bucket:
        raise RuntimeError("S3_BUCKET_NAME (or AWS_S3_BUCKET) is required")

    headers = {
        "apikey": sb_key,
        "Authorization": f"Bearer {sb_key}",
        "Content-Type": "application/json",
        "Prefer": "return=minimal",
    }

    s3 = get_s3_client()
    existing_s3 = _get_existing_s3_slugs(s3, bucket, region)
    print(f"Found {len(existing_s3)} existing dish images in S3 bucket '{bucket}'.")

    rows: list[dict] = []
    offset = 0
    while True:
        resp = httpx.get(
            f"{sb_url}/rest/v1/menu_items",
            headers=headers,
            params={
                "select": "id,dish_name,cuisine,category,description",
                "or": "(image_url.is.null,image_url.not.ilike.*amazonaws.com*)",
                "limit": "1000",
                "offset": str(offset),
            },
            timeout=25.0,
        )
        resp.raise_for_status()
        page = resp.json()
        if not page:
            break
        rows.extend(page)
        offset += len(page)

    groups: dict[str, dict] = {}
    for r in rows:
        raw_name = (r.get("dish_name") or "").strip()
        row_id = str(r.get("id") or "").strip()
        if not raw_name or not row_id:
            continue
        norm = normalize_dish_name(raw_name)
        if not norm:
            continue
        cat = (r.get("cuisine") or r.get("category") or "").strip()
        desc = (r.get("description") or "").strip()
        if norm not in groups:
            groups[norm] = {
                "dish_name": raw_name,
                "category": cat,
                "description": desc,
                "ids": [],
            }
        groups[norm]["ids"].append(row_id)
        if not groups[norm]["category"] and cat:
            groups[norm]["category"] = cat
        if not groups[norm]["description"] and desc:
            groups[norm]["description"] = desc

    sorted_groups = sorted(groups.items(), key=lambda kv: len(kv[1]["ids"]), reverse=True)
    print(f"Found {len(sorted_groups)} unique missing dishes across {len(rows)} rows.")

    synced_from_s3 = 0
    generated_new = 0
    skipped = 0
    rows_updated = 0
    consecutive_failures = 0

    for norm, info in sorted_groups:
        dish_name = info["dish_name"]
        category = info["category"]
        description = info["description"]
        row_ids = info["ids"]

        if not is_complete_menu_dish(dish_name, category):
            skipped += 1
            continue

        slug = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]
        if slug in existing_s3:
            s3_url = existing_s3[slug]
            _patch_ids(sb_url, headers, row_ids, s3_url)
            synced_from_s3 += 1
            rows_updated += len(row_ids)
            print(f"[S3 SYNC] {dish_name} -> {len(row_ids)} row(s)")
            continue

        if generated_new >= batch_limit:
            continue

        s3_url = generate_and_upload_dish_image(dish_name, category, description)
        if s3_url:
            _patch_ids(sb_url, headers, row_ids, s3_url)
            generated_new += 1
            rows_updated += len(row_ids)
            print(f"[GENERATED {generated_new}/{batch_limit}] {dish_name} -> {len(row_ids)} row(s): {s3_url}")
        else:
            consecutive_failures += 1
            print(f"[FAILED] {dish_name} (no image returned)")
            if consecutive_failures >= 3:
                print("Daily image generation quota reached (3 consecutive failures). Stopping cleanly.")
                break

    print(
        f"Done. Synced from S3: {synced_from_s3} | Generated new: {generated_new} | "
        f"Skipped non-dishes: {skipped} | Total Supabase rows updated: {rows_updated}"
    )


if __name__ == "__main__":
    batch = int(os.getenv("DISH_IMAGE_BATCH", "25"))
    backfill_supabase_images(batch_limit=batch)