import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

class MenuTransform:
    def calculate_menu(self, df_restaurants, df_menu_items):
        """
        CLEANSE Data by filtering the price between 0 to 200
        """
        df_menu_items_cleaned = df_menu_items.filter((col("price") > 0.0) & (col("price") < 200.0))

        """
        Join both restaurants and menus dataframes.  added cleaned filter to join
        """
        joined_df = df_menu_items_cleaned.join(df_restaurants, on="restaurant_id" ,how="inner")

        """
        Aggregate 

        QT 11/7 12:56pm PST
        create a window spec based on price restaurant_name by price 
        """

        window_spec = Window.partitionBy("restaurant_name").orderBy(col("price").desc()) 

        # rename column name
        df_standardized_name = joined_df.withColumnRenamed("name","restaurant_name")

        # ranking menu item by price in descending order
        df_ranked = df_standardized_name.withColumn("rank",row_number().over(window_spec))

        # ranked each item highest price
        analytics_output = df_ranked.filter(col("rank") == 1)
        
        #rank each item for each restaurant
        #analytics_output = df_ranked.orderBy("restaurant_name",col("price").desc())

        return analytics_output