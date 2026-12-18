
from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim, upper, when

# -- banks table -- 
@dp.table(
    name="kobopay.silver.banks")

#It reads the bronze banks table, trims the spaces from its text columns
#keeps one row per bank code, and saves the result as a table called silver_banks
def silver_banks():
    return (
        spark.readStream.table("banks")
        .select(
            trim(col("bank_code")).alias("bank_code"),
            trim(col("bank_name")).alias("bank_name"),
            trim(col("bank_type")).alias("bank_type"),
            col("_ingested_at"),
        )
        .dropDuplicates(["bank_code"])
    )

# -- Failed payment reasons table --
@dp.table(
    "Kobopay.silver.failed_payment_reasons"
)

#streams the table, trims the columns, upprcases the code and category
def silver_failed_payment_reasons():
    retry = upper(trim(col("is_retryable")))
    return (
        spark.readStream.table("failed_payment_reasons")
        .select(
            upper(trim(col("reason_code"))).alias("reason_code"),
            trim(col("reason_description")).alias("reason_description"),
            upper(trim(col("reason_category"))).alias("reason_category"),
            # Y becomes True, N becomes False, anything else becomes null
            when(retry == "Y", True).when(retry == "N", False).alias("is_retryable"),
            col("_ingested_at"),
        )
        .dropDuplicates(["reason_code"])
    )