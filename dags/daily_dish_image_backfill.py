from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "tommy",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_dish_image_backfill",
    default_args=default_args,
    description="Generate S3 dish photos directly into Supabase right after 00:00 UTC Cloudflare reset",
    start_date=datetime(2026, 12, 1),
    schedule="5 0 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["zurt", "images", "supabase", "s3"],
) as dag:
    backfill_supabase_dish_images = BashOperator(
        task_id="backfill_supabase_dish_images",
        bash_command=(
            "cd /Users/tommy/myProjects/menu && "
            "DISH_IMAGE_BATCH=55 /Users/tommy/.pyenv/versions/3.10.0/bin/python3 src/backfill_supabase_images.py"
        ),
    )