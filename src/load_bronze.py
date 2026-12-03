import os, json, boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.dbutils import DBUtils

class S3BronzeLoader:
    def __init__(self):
        self.spark = SparkSession.builder.getOrCreate()
        dbutils = DBUtils(self.spark)
        access_key = dbutils.secrets.get(scope="aws", key="access_key_id")
        secret_key = dbutils.secrets.get(scope="aws", key="secret_access_key")
        self.s3 = boto3.client('s3',aws_access_key_id=access_key,aws_secret_access_key=secret_key)
        self.bucket_name='qt-menu-data-lake'

    def ensure_bronze_tables (self):
        self.spark.sql ("""CREATE SCHEMA IF NOT EXISTS workspace.dbt_tcheung""")
        self.spark.sql ("""CREATE TABLE IF NOT EXISTS workspace.dbt_tcheung.bronze_restaurants (
            raw_payload VARIANT,
            source_file STRING,
            ingested_at TIMESTAMP
            ) 
            using delta"""
        )
        self.spark.sql ("""CREATE TABLE IF NOT EXISTS workspace.dbt_tcheung.bronze_menu_items (
            raw_payload VARIANT,
            source_file STRING,
            ingested_at TIMESTAMP 
            )
            using delta"""
        )

    def load_prefix (self, prefix: str, target_table: str):
        new_rows = []
        loaded_rows = self.spark.sql(f"SELECT DISTINCT source_file FROM {target_table}").collect()
        loaded_files = {row.source_file for row in loaded_rows}

        response = self.s3.list_objects_v2(Bucket=self.bucket_name,Prefix=prefix)
        for obj in response.get('Contents', []):
            key = obj['Key']
            s3_uri = f"s3://{self.bucket_name}/{key}"
            if key.endswith('jsonl') and s3_uri not in loaded_files:
                body = self.s3.get_object(Bucket=self.bucket_name,Key=key)['Body'].read().decode('utf-8')
                for line in body.splitlines():
                    if line.strip():
                        json.loads(line)
                        new_rows.append((line.strip(),s3_uri))
        if not new_rows:
            print (f"No new files found for {target_table}.")
            return
        df = self.spark.createDataFrame(new_rows,["raw_json","source_file"])
        df.select(
        F.parse_json(F.col("raw_json")).alias("raw_payload"),
        F.col("source_file"),
        F.current_timestamp().alias("ingested_at")).write.format("delta").mode("append").saveAsTable(target_table)

if __name__ == "__main__":
    loadr = S3BronzeLoader()
    loadr.ensure_bronze_tables()
    loadr.load_prefix("bronze/raw_restaurants_events","workspace.dbt_tcheung.bronze_restaurants")
    loadr.load_prefix("bronze/raw_menu_items_events","workspace.dbt_tcheung.bronze_menu_items")
