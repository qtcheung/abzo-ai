import os, sys

src_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(src_dir)
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from pyspark.sql import SparkSession
from databricks import sql
from extraction import FileReader

# Initialize or retrieve the active Spark Session so it works via terminal shell execution
spark = SparkSession.builder.getOrCreate()

# 1 Bronze Layer Extraction
file_reader = FileReader(spark)
print("Reading Raw source CSV files from S3 data lake")
df_restaurants, df_menu_items = file_reader.extract_menu_data()

# 2 Silver Layer Registration
print("Registering leading tables inside databricks 'default' schema")
with sql.connect(
    server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
    http_path=os.environ["DATABRICKS_HTTP_PATH"],
    access_token=os.environ["DATABRICKS_TOKEN"],
) as connection:
    with connection.cursor() as cursor:
        print("Writing Leading tables into Databricks")
        # 1 convert to panda dataframe to list
        pd_restaurants = df_restaurants.toPandas()
        pd_menu_items = df_menu_items.toPandas()

        # 2 Build values text strings
        def format_row(row):
            formatted_value = []
            for val in row:
                if val is None or str(val).lower == 'nat' or str(val).lower == 'nan':
                    formatted_value.append("NULL")
                elif isinstance(val,(int, float)):
                    formatted_value.append(str(val))
                else:
                    clean_str = str(val).replace("'","'")
                    formatted_value.append(f"'{clean_str}'")
            return f"({','.join(formatted_value)})"
        
        restaurant_rows = [format_row(row) for row in pd_restaurants.values]
        menu_rows = [format_row(row) for row in pd_menu_items.values]

        # 3. CREATE TABLE LAYER: This automatically builds the tables if they don't exist yet!
        print("Ensuring tables exist in Unity Catalog...")
        cursor.execute("""
            CREATE OR REPLACE TABLE workspace.default.restaurants (
                id STRING, 
                name STRING, 
                cuisine STRING, 
                location STRING
            ) USING delta
        """)
        cursor.execute("""
            CREATE OR REPLACE TABLE workspace.default.menu_items (
                id STRING, 
                restaurant_id STRING, 
                dish_name STRING, 
                category STRING, 
                price DOUBLE
            ) USING delta
        """)
        
        # 4. Truncate existing metadata tables and inject raw strings directly!
        if restaurant_rows:
            cursor.execute("TRUNCATE TABLE workspace.default.restaurants")
            cursor.execute(f"INSERT INTO workspace.default.restaurants VALUES {', '.join(restaurant_rows)}")
            
        if menu_rows:
            cursor.execute("TRUNCATE TABLE workspace.default.menu_items")
            cursor.execute(f"INSERT INTO workspace.default.menu_items VALUES {', '.join(menu_rows)}")

print("Ingestion pipeline successfully completed! Databricks is ready for dbt models.")
