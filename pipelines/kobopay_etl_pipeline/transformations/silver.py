from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import *


# ------------------------------------------------------------------------------
# LOOKUPS
# ------------------------------------------------------------------------------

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

# State standardisation (used by users and transaction).
# Bronze state has 87 spellings for 18 states (e.g. "LAG", "lagos", "Lagos State", "Abuja FCT").
# Keys are upper-cased with any trailing " State" removed; values are the canonical names.
STATE_LOOKUP = {
    "ABIA": "Abia", "ABI": "Abia",
    "AKWA IBOM": "Akwa Ibom", "AKW": "Akwa Ibom",
    "ANAMBRA": "Anambra", "ANA": "Anambra",
    "DELTA": "Delta", "DEL": "Delta",
    "EDO": "Edo",
    "ENUGU": "Enugu", "ENU": "Enugu",
    "FCT": "FCT", "ABUJA": "FCT", "ABUJA FCT": "FCT", "FCT ABUJA": "FCT",
    "IMO": "Imo",
    "KADUNA": "Kaduna", "KAD": "Kaduna",
    "KANO": "Kano", "KAN": "Kano",
    "KWARA": "Kwara", "KWA": "Kwara",
    "LAGOS": "Lagos", "LAG": "Lagos",
    "OGUN": "Ogun", "OGU": "Ogun",
    "ONDO": "Ondo", "OND": "Ondo",
    "OSUN": "Osun", "OSU": "Osun",
    "OYO": "Oyo",
    "PLATEAU": "Plateau", "PLA": "Plateau",
    "RIVERS": "Rivers", "RIV": "Rivers",
}
VALID_STATES_SQL = ", ".join("'{}'".format(s) for s in sorted(set(STATE_LOOKUP.values())))
STATE_MAP = create_map(*[lit(x) for kv in STATE_LOOKUP.items() for x in kv])


def standardize_state(col_name):
    """Map any known state variant to its canonical name; unknown values pass through trimmed."""
    key = upper(trim(regexp_replace(col(col_name), r"(?i)\s+state\s*$", "")))
    return coalesce(try_element_at(STATE_MAP, key), trim(col(col_name)))


# Daily limit (NGN) expected for each KYC tier
TIER_LIMIT_SQL = "CASE user_kyc_tier WHEN 1 THEN 50000 WHEN 2 THEN 200000 WHEN 3 THEN 5000000 END"


# ------------------------------------------------------------------------------
# TRANSACTION TABLE (streaming table)
# ------------------------------------------------------------------------------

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

    # Destination state: standardised with the shared function.
    # If there is no state: NOT_APPLICABLE for non-transfers, UNKNOWN for transfers.
    state = coalesce(
        standardize_state("dest_state"),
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

        # Keep one row per transaction using watermarking within a window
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

        # 4. The sender wallet does not exist in the wallets table at processing time (stream-static join)
        .join(broadcast(known_wallets), "sender_wallet_id", "left")
        .withColumn("is_orphan_sender", col("wallet_found").isNull())
        .drop("wallet_found")

        # When this row was processed by the pipeline
        .withColumn("transaction_processed_at", current_timestamp())
    )

    return df


# -----------------------------------------------------------------------------
# BANKS TABLE (materialized view)
# -----------------------------------------------------------------------------

@dp.materialized_view(name="kobopay.silver.banks")
@dp.expect_or_drop("bank_code_present", "bank_code IS NOT NULL AND bank_code != ''")
@dp.expect("bank_name_present", "bank_name IS NOT NULL AND bank_name != ''")
def silver_banks():
    return (
        spark.read.table("kobopay.bronze.banks")
        .select(
            trim(col("bank_code")).alias("bank_code"), # kept as text tp retain preceeding zero on codes e.g 011
            trim(col("bank_name")).alias("bank_name"),
            trim(col("bank_type")).alias("bank_type"),
            col("_ingested_at"),
        )
        .dropDuplicates(["bank_code"])
        .withColumn("banks_processed_at", current_timestamp())
    )


# -----------------------------------------------------------------------------
# FAILED PAYMENT REASONS TABLE (materialized view)
# -----------------------------------------------------------------------------

@dp.materialized_view(name="kobopay.silver.failed_payment_reasons")
@dp.expect_or_drop("reason_code_present", "reason_code IS NOT NULL AND reason_code != ''")
@dp.expect("is_retryable_valid", "is_retryable IS NOT NULL")
def silver_failed_payment_reasons():
    retry = upper(trim(col("is_retryable")))
    return (
        spark.read.table("kobopay.bronze.failed_payment_reasons")
        .select(
            upper(trim(col("reason_code"))).alias("reason_code"),
            trim(col("reason_description")).alias("reason_description"),
            upper(trim(col("reason_category"))).alias("reason_category"),
            # Y becomes True, N becomes False, anything else becomes null
            when(retry == "Y", True).when(retry == "N", False).alias("is_retryable"),
            col("_ingested_at"),
        )
        .dropDuplicates(["reason_code"])
        .withColumn("failed_payment_reasons_processed_at", current_timestamp())
    )


# ------------------------------------------------------------------------------
# SILVER USERS (materialized view)
# ------------------------------------------------------------------------------

@dp.materialized_view(
    name="kobopay.silver.users",
    comment="Cleaned users: standardised state, latest record per user_id, typed signup_date and kyc_tier"
)
@dp.expect_or_fail("user_id_not_null", "user_id IS NOT NULL")
@dp.expect("valid_user_id_format", "user_id RLIKE '^U[0-9]{5}$'")
@dp.expect("valid_state", "state IN ({})".format(VALID_STATES_SQL))
@dp.expect("valid_signup_date", "signup_date IS NOT NULL AND signup_date <= CAST(_ingested_at AS DATE)")
@dp.expect("valid_kyc_tier", "kyc_tier IN (1, 2, 3)")
@dp.expect("valid_account_status", "account_status IN ('ACTIVE', 'DORMANT')")
def silver_users():
    latest = Window.partitionBy("user_id").orderBy(
        col("_ingested_at").desc(), col("_source_file").desc()
    )
    return (
        spark.read.table("kobopay.bronze.users")
        # 1. Keep the latest record per user_id
        .withColumn("_rn", row_number().over(latest))
        .filter("_rn = 1")
        .drop("_rn")
        # 2. Standardise state
        .withColumn("state", standardize_state("state"))
        # 3. Cast to proper types (bad values become NULL instead of failing)
        .withColumn("signup_date", expr("try_to_date(signup_date, 'yyyy-MM-dd')"))
        .withColumn("kyc_tier", expr("try_cast(kyc_tier as int)"))
        .withColumn("users_processed_at", current_timestamp())
        .select(
            "user_id", "full_name", "state", "city", "signup_date",
            "kyc_tier", "account_status", "_source_file", "_ingested_at", "users_processed_at"
        )
    )


# --------------------------------------------------------------------------------------
# SILVER WALLETS (materialized view; source: bronze wallets + kobopay.silver.users)
# --------------------------------------------------------------------------------------
# Fixes applied:
#   1. data types       : opened_date STRING to DATE, daily_limit_ngn and current_balance_ngn STRING to DECIMAL(18,2)
#                         (bad values become NULL instead of failing)
#   2. orphan wallets   : has_matching_user = 'Yes'/'No' for the 12 wallets (U99000-U99011) with no user
#                         (kept, not dropped, so they can be reviewed)
#   3. effective_status : 'Yes' only when the wallet is ACTIVE and its owner's account is ACTIVE, else 'No'
#                         (bronze wallet_status is always ACTIVE, even for DORMANT users)
#   4. multiple wallets : user_wallet_count; 394 users hold PERSONAL and MERCHANT wallets.
#                         Count customers with COUNT(DISTINCT user_id), never COUNT(wallet_id).
#   5. balance vs limit : balance_above_limit = 'Yes'/'No' (322 wallets). Informational only: the limit
#                         caps daily spending, not the balance, so this is NOT an error.
#   6. consistency      : expectations that daily_limit matches KYC tier and opened_date = user signup_date

@dp.materialized_view(
    name="kobopay.silver.wallets",
    comment="Cleaned wallets: typed columns, effective_status derived from owner status, orphan wallets flagged"
)
@dp.expect_or_fail("wallet_id_not_null", "wallet_id IS NOT NULL")
@dp.expect("has_matching_user", "has_matching_user = 'Yes'")
@dp.expect("valid_opened_date", "opened_date IS NOT NULL AND opened_date <= CAST(_ingested_at AS DATE)")
@dp.expect("valid_daily_limit", "daily_limit_ngn IS NOT NULL AND daily_limit_ngn > 0")
@dp.expect("valid_balance", "current_balance_ngn IS NOT NULL AND current_balance_ngn >= 0")
@dp.expect("valid_wallet_type", "wallet_type IN ('PERSONAL', 'MERCHANT')")
@dp.expect("limit_matches_kyc_tier", "has_matching_user = 'No' OR daily_limit_ngn = {}".format(TIER_LIMIT_SQL))
@dp.expect("opened_on_signup_date", "has_matching_user = 'No' OR opened_date = user_signup_date")
def silver_wallets():
    users = spark.read.table("kobopay.silver.users").select(
        "user_id",
        col("account_status").alias("user_account_status"),
        col("kyc_tier").alias("user_kyc_tier"),
        col("signup_date").alias("user_signup_date"),
    )
    latest = Window.partitionBy("wallet_id").orderBy(
        col("_ingested_at").desc(), col("_source_file").desc()
    )
    per_user = Window.partitionBy("user_id")

    return (
        spark.read.table("kobopay.bronze.wallets")
        # Keep the latest record per wallet_id
        .withColumn("_rn", row_number().over(latest))
        .filter("_rn = 1")
        .drop("_rn")
        # 1. Cast to proper types (bad values become NULL instead of failing)
        .withColumn("opened_date", expr("try_to_date(opened_date, 'yyyy-MM-dd')"))
        .withColumn("daily_limit_ngn", expr("try_cast(daily_limit_ngn as decimal(18,2))"))
        .withColumn("current_balance_ngn", expr("try_cast(current_balance_ngn as decimal(18,2))"))
        .withColumn("wallet_status", upper(trim(col("wallet_status"))))
        # 4. Number of wallets this user holds
        .withColumn("user_wallet_count", count("wallet_id").over(per_user))
        # Bring in owner details (left join keeps orphan wallets)
        .join(users, "user_id", "left")
        # 2. Orphan wallet flag
        .withColumn(
            "has_matching_user",
            when(col("user_account_status").isNotNull(), "Yes").otherwise("No")
        )
        # 3. Effective status
        .withColumn(
            "effective_status",
            when(
                (col("wallet_status") == "ACTIVE") & (col("user_account_status") == "ACTIVE"), "Yes"
            ).otherwise("No")
        )
        # 5. Balance above daily limit (informational flag)
        .withColumn(
            "balance_above_limit",
            when(col("current_balance_ngn") > col("daily_limit_ngn"), "Yes").otherwise("No")
        )
        .withColumn("wallets_processed_at", current_timestamp())
        .select(
            "wallet_id", "user_id", "wallet_type", "opened_date", "daily_limit_ngn",
            "current_balance_ngn", "balance_above_limit", "wallet_status", "user_account_status",
            "effective_status", "has_matching_user", "user_wallet_count", "user_kyc_tier",
            "user_signup_date", "_source_file", "_ingested_at", "wallets_processed_at"
        )
    )