from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.functions import md5, concat_ws, sha2

city_source="/Volumes/transportation/default/transportsystem_raw/City/city.csv"

@dp.materialized_view(
    name="transportation.bronze.city",
    comment="City Raw Data Processing",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)

def read_city_data():
  df=spark.read.format("csv").option("header", "true").option("inferSchema", "true").option("mode", "PERMISSIVE").option("MargeSchema", "true").option("columnNameOfCorruptRecord", "_corrupt_record").load(city_source)
  
  df=df.withColumn("FileName",col("_metadata.file_path")).withColumn("ingested_datatime",current_timestamp())

  return df 
