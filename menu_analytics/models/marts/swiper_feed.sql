WITH items AS (
    SELECT * FROM {{ ref('silver_menu_items') }}
),

restaurants AS (
    SELECT * FROM {{ ref('silver_restaurants') }}
),

images AS (
    SELECT normalized_dish_name, image_url, image_source
    FROM workspace.dbt_tcheung.canonical_dish_images
)

SELECT
    i.menu_item_id,
    i.restaurant_id,
    r.restaurant_name,
    r.cuisine,
    r.address,
    r.rating AS restaurant_rating,
    r.latitude,
    r.longitude,
    r.website_uri,
    i.dish_name,
    i.cleaned_dish_name,
    i.category,
    i.description,
    i.price,
    i.price_tier,
    img.image_url,
    img.image_source,
    i.source_url,
    i.source_system,
    i.ingested_at
FROM items i
INNER JOIN restaurants r
    ON i.restaurant_id = r.restaurant_id
LEFT JOIN images img
    ON LOWER(TRIM(COALESCE(i.cleaned_dish_name, i.dish_name))) = img.normalized_dish_name
