from pyspark import pipelines as dp
from pyspark.sql.functions import *

# Bank name patterns mapped to the bank names in the banks reference table.
# Patterns are checked in order and the first match wins, so "FIRST CITY"
# must be listed before "FIRST BANK".
bank_rules = [
    (r"^O-?PAY", "OPay"), (r"^MONIE", "Moniepoint"), (r"^(GT|GUARANTY)", "GTBank"),
    (r"^ACCESS", "Access Bank"), (r"^ZENITH", "Zenith Bank"), (r"^PALM", "PalmPay"),
    (r"^(UBA|U\.B\.A|UNITED BANK)", "UBA"), (r"^(FIRST CITY|FCMB)", "FCMB"),
    (r"^(FIRST ?BANK|FBN|1ST)", "First Bank"), (r"^KUDA", "Kuda Bank"),
    (r"^FIDELITY", "Fidelity Bank"), (r"^(WEMA|ALAT)", "Wema Bank"),
    (r"^STERLING", "Sterling Bank"), (r"^POLARIS", "Polaris Bank"),
    (r"^STANBIC", "Stanbic IBTC"), (r"^UNION", "Union Bank"),
    (r"^ECO", "Ecobank"), (r"^KEYSTONE", "Keystone Bank"),
]

# State abbreviations and aliases mapped to the full state name.
# Any other value is left as is and only has its letter case corrected.
state_alias = {
    "ABI": "ABIA", "AKW": "AKWA IBOM", "ANA": "ANAMBRA", "DEL": "DELTA", "ENU": "ENUGU",
    "KAD": "KADUNA", "KAN": "KANO", "KWA": "KWARA", "LAG": "LAGOS", "OGU": "OGUN",
    "OND": "ONDO", "OSU": "OSUN", "PLA": "PLATEAU", "RIV": "RIVERS",
    "ABUJA": "FCT", "FCT ABUJA": "FCT", "ABUJA FCT": "FCT",
}
alias_map = create_map(*[lit(x) for kv in state_alias.items() for x in kv])


@dp.table(name="kobopay.silver.transaction")
@dp.expect_or_drop("transaction_id_present", "transaction_id IS NOT NULL")   # the key must exist
@dp.expect_all({
    "timestamp_parsed": "created_ts IS NOT NULL",
    "status_recognised": "status IN ('SUCCESS','FAILED','PENDING','REVERSED')",
    "bank_recognised": "bank_name != 'UNMAPPED'",
    "fee_valid": "fee IS NOT NULL",
    "failure_code_consistent": "(status = 'FAILED' AND failure_reason_code IS NOT NULL) OR (status != 'FAILED' AND failure_reason_code IS NULL)",
})
@dp.expect("valid_amount", "NOT is_invalid_amount")   # warn only: rows are kept, the rate is tracked
def silver_transaction():

    # Timestamp, ISO format: replace the 'T' with a space and cut off the +01:00 offset
    iso = expr("try_to_timestamp(replace(substring(created_at,1,19),'T',' '), 'yyyy-MM-dd HH:mm:ss')")

    # Bank name: map every spelling to one reference name.
    # A missing bank is UNKNOWN. A name that no rule recognises is UNMAPPED.
    raw_bank = upper(trim(col("bank_name")))
    mapped_bank = lit(None).cast("string")
    for pattern, name in reversed(bank_rules):
        mapped_bank = when(raw_bank.rlike(pattern), lit(name)).otherwise(mapped_bank)
    bank = when(col("bank_name").isNull(), lit("UNKNOWN")).otherwise(coalesce(mapped_bank, lit("UNMAPPED")))

    # Destination state: remove a trailing "STATE", expand abbreviations, fix the case
    # (for example "Lagos State", "lagos" and "LAG" all become "Lagos").
    # If there is no state: NOT_APPLICABLE for non-transfers, UNKNOWN for transfers.
    state_key = regexp_replace(upper(trim(col("dest_state"))), r"\s+STATE$", "")
    state_full = coalesce(try_element_at(alias_map, state_key), state_key)
    state_clean = when(state_full == "FCT", lit("FCT")).otherwise(initcap(state_full))
    state = coalesce(
        state_clean,
        when(upper(col("txn_type")) != "TRANSFER", lit("NOT_APPLICABLE")).otherwise(lit("UNKNOWN")),
    )

    # Status: reduce the spelling variants to SUCCESS, FAILED, PENDING and REVERSED
    raw_status = upper(trim(col("status")))
    status = (when(raw_status == "SUCCESSFUL", "SUCCESS")
              .when(raw_status == "FAIL", "FAILED")
              .otherwise(raw_status))

    # Wallet ids that exist (static table, read fresh for each micro-batch),
    # used later to find senders with no wallet
    known_wallets = (
        spark.read.table("kobopay.bronze.wallets")
        .select(col("wallet_id").alias("sender_wallet_id"), lit(True).alias("wallet_found"))
        .dropDuplicates(["sender_wallet_id"])
    )

    df = (
        spark.readStream.table("kobopay.bronze.transaction")

        # Select and rename the columns we need. Empty text in columns that can be
        # missing is converted to NULL, so there is only one kind of missing value.
        # created_at is kept until the timestamp is parsed.
        .select(
            col("txn_id").alias("transaction_id"),
            col("sender_wallet_id"),
            col("sender_user_id"),
            col("txn_type"),
            nullif(trim(col("amount_ngn")), lit("")).alias("amount_ngn"),
            nullif(trim(col("fee_ngn")), lit("")).alias("fee_ngn"),
            nullif(trim(col("bank_name")), lit("")).alias("bank_name"),
            nullif(trim(col("dest_state")), lit("")).alias("dest_state"),
            col("channel"),
            col("status"),
            nullif(trim(col("failure_reason_code")), lit("")).alias("failure_reason_code"),
            col("wallet_debited"),
            col("created_at"),
            col("_ingested_at"),
        )

        # Timestamp: try each of the four formats and keep the first that matches
        .withColumn(
            "created_ts",
            coalesce(
                iso,
                try_to_timestamp(col("created_at"), lit("dd/MM/yyyy HH:mm:ss")),
                try_to_timestamp(col("created_at"), lit("dd-MMM-yyyy HH:mm:ss")),
            ),
        )

        # Amount and fee: convert text to numbers ("25" and "25.0" both become 25.00).
        # A missing amount stays NULL on purpose and is marked by is_invalid_amount below.
        .withColumn("amount", expr("try_cast(amount_ngn as decimal(18,2))"))
        .withColumn("fee", expr("try_cast(fee_ngn as decimal(18,2))"))

        # Standardise the text columns
        .withColumn("bank_name", bank)
        .withColumn("dest_state", state)
        .withColumn("status", status)

        # Remove the raw columns that have now been replaced
        .drop("created_at", "amount_ngn", "fee_ngn")

        # Keep one row per transaction. In a stream this needs a time window:
        # transaction ids are remembered for 7 days after they are first seen.
        # A copy re-delivered after that window will not be removed.
        .withWatermark("_ingested_at", "7 days")
        .dropDuplicatesWithinWatermark(["transaction_id"])

        # Data quality flags (rows are kept, never dropped)

        # 1. The payment failed but the customer's wallet was debited
        .withColumn("is_failed_but_debited", (col("status") == "FAILED") & (col("wallet_debited") == "Y"))

        # 2. Created later than the load time, allowing one hour for local time versus UTC
        .withColumn("is_future_dated", coalesce(col("created_ts") > col("_ingested_at") + expr("INTERVAL 1 HOUR"), lit(False)))

        # 3. The amount is missing, zero or negative
        .withColumn("is_invalid_amount", col("amount").isNull() | (col("amount") <= 0))

        # 4. The sender wallet does not exist in the wallets table at processing time
        .join(broadcast(known_wallets), "sender_wallet_id", "left")
        .withColumn("is_orphan_sender", col("wallet_found").isNull())
        .drop("wallet_found")

        # When this row was processed by the pipeline
        .withColumn("transaction_processed_at", current_timestamp())
    )

    return df