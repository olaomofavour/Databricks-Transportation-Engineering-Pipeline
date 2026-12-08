from pyspark.sql.functions import col
from pyspark import pipelines as dp
from pyspark.sql import functions as f 

@dp.materialized_view(
    name="transportation.silver.city",
    comment= "cleansed Silver table for city data",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)

def city_silver():
    df_bronze=spark.read.table("transportation.bronze.city")
    df_silver=df_bronze.select(col("city_id"),col("city_name"),col("ingested_datatime").alias("bronze_ingested_datatime"))
    
    df_silver=df_silver.withColumn("Silver_ingested_datatime", f.current_timestamp())
    return df_silver
