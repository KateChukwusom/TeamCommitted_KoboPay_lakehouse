from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

# ---------------------- Bronze Users Table ----------------------------------------------------------------
@dp.table(
    name = "kobopay.bronze.users",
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
    name = "kobopay.bronze.banks",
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


    # ---------------------- Bronze failed_payment_reasons Table ----------------------------------------------------------------
@dp.table(
    name = "kobopay.bronze.failed_payment_reasons",
    comment = "Ingestion from failed_payment_reasons Volumes into Bronze failed_payment_reasons Streaming table"
)
def bronze_failed_payment_reasons():
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "parquet")\
        .option("rescuedDataColumn", "_autoloader_rescued")\
        .load("/Volumes/kobopay/bronze/landing_vol/failed_payment_reasons")\
        .select("*",
        col("_metadata.file_path").alias("_source_file"),
        current_timestamp().alias("_ingested_at"))\
        .drop("_rescued_data", "_autoloader_rescued")
        
    return df

# ---------------Bronze wallets bronze table-----------------
@dp.table(
    name = "kobopay.bronze.wallets",
    comment = "Ingestion from wallets Volumes into Bronze wallets streaming table"
)
def bronze_wallets():
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "parquet")\
        .option("rescuedDataColumn", "_autoloader_rescued")\
        .load("/Volumes/kobopay/bronze/landing_vol/wallets")\
        .select("*",
        col("_metadata.file_path").alias("_source_file"),
        current_timestamp().alias("_ingested_at"))\
        .drop("_rescued_data", "_autoloader_rescued")
        
    return df


# ---------------Bronze transactions bronze table-----------------
@dp.table(
    name = "kobopay.bronze.transaction",
    comment = "Ingestion from transaction Volumes into Bronze transaction streaming table"
)
def bronze_transaction():
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", "parquet")\
        .option("rescuedDataColumn", "_autoloader_rescued")\
        .load("/Volumes/kobopay/bronze/landing_vol/transaction")\
        .select("*",
        col("_metadata.file_path").alias("_source_file"),
        current_timestamp().alias("_ingested_at"))\
        .drop("_rescued_data", "_autoloader_rescued")
        
    return df


