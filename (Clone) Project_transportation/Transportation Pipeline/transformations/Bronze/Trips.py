from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.functions import md5, concat_ws, sha2

Trips_source_target="/Volumes/transportation/default/transportsystem_raw/Trips"


@dp.table(
    name="transportation.bronze.trips",
    comment="Streming ingestion of raw orders with auto loader",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)

def trips_raw():
   df_trips=(spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("cloudFiles.schemaEvolutionMode", "rescue").option("cloudFiles.inferColumnTypes", "true").option("cloudFiles.maxFilesPerTrigger", 100).option("header", "true").load(Trips_source_target))

        # Rename the problematic column
   df_trips= df_trips.withColumnRenamed(
        "distance_travelled(km)",
        "distance_travelled_km"
    )

   df_trips = df_trips.withColumn("ingest_datetime", current_timestamp())

   return df_trips
