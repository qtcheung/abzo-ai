class DeltaWriter:
    def __init__ (self, spark):
        self.spark = spark

    def write_leading_restaurants(self,df_restaurants, restaurant_name: str):
        df_restaurants.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(f"default.{restaurant_name}")

    def write_leading_menus(self,df_menu_items, menu_item: str):
        df_menu_items.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(f"default.{menu_item}")    
        
    def write_gold_table(self, df, table_name: str):

        df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(f"default.{table_name}")
    