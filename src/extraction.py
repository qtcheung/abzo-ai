import os

class FileReader:

    def __init__ (self,spark, bucket_name="qt-menu-data-lake"):
        self.spark = spark
        self.s3_path = f"s3://{bucket_name}/bronze"

    def extract_menu_data(self):
        
        restaurants_path = f"{self.s3_path}/restaurants"
        menu_items_path = f"{self.s3_path}/menu_items"

        print(f"Pull data to S3 Cloud Storage:\n - {restaurants_path}\n - {menu_items_path}")

        df_restaurants = self.spark.read.csv(restaurants_path,header=True,inferSchema=True)
        df_menu_items = self.spark.read.csv(menu_items_path,header=True,inferSchema=True)
        
        return df_restaurants, df_menu_items