from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

# ---------------------- Bronze Users Table ----------------------------------------------------------------
@dp.table(
    name = "users",
    comment = "Ingestion from User Volumes into Bronze Users Streaming table"
)
def bronze_users():
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "parquet")\
        .option("rescuedDataColumn", "_autoloader_rescued")\
        .load("/Volumes/kobopay/bronze/landing_vol/users")\
        .select("*",
        col("_metadata.file_path").alias("_source_file"),
        current_timestamp().alias("_ingested_at"))\
        .drop("_rescued_data", "_autoloader_rescued")
        
    return df


# ---------------------- Bronze Banks Table ----------------------------------------------------------------
@dp.table(
    name = "banks",
    comment = "Ingestion from banks Volumes into Bronze banks Streaming table"
)
def bronze_banks():
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "parquet")\
        .option("rescuedDataColumn", "_autoloader_rescued")\
        .load("/Volumes/kobopay/bronze/landing_vol/banks")\
        .select("*",
        col("_metadata.file_path").alias("_source_file"),
        current_timestamp().alias("_ingested_at"))\
        .drop("_rescued_data", "_autoloader_rescued")
        
    return df