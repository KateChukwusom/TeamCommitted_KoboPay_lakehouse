from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Daily limit (NGN) expected for each KYC tier
TIER_LIMIT_SQL = "CASE user_kyc_tier WHEN 1 THEN 50000 WHEN 2 THEN 200000 WHEN 3 THEN 5000000 END"


# ====================== SILVER WALLETS (source: bronze `wallets` + kobopay.silver.users) ===========================
# Fixes applied:
#   1. data types        -> opened_date STRING -> DATE, daily_limit_ngn / current_balance_ngn STRING -> DECIMAL(18,2)
#   2. orphan wallets    -> has_matching_user = 'Yes'/'No' for the 12 wallets (U99000-U99011) with no user
#                           (kept, not dropped, so they can be reviewed)
#   3. effective_status  -> 'Yes' only when the wallet is ACTIVE and its owner's account is ACTIVE, else 'No'
#                           (bronze wallet_status is always ACTIVE, even for DORMANT users)
#   4. multiple wallets  -> user_wallet_count; 394 users hold PERSONAL + MERCHANT wallets.
#                           Count customers with COUNT(DISTINCT user_id), never COUNT(wallet_id).
#   5. balance vs limit  -> balance_above_limit = 'Yes'/'No' (322 wallets). Informational only: the limit
#                           caps daily spending, not the balance, so this is NOT an error.
#   6. consistency       -> expectations that daily_limit matches KYC tier and opened_date = user signup_date
@dp.table(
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
    users = dp.read("kobopay.silver.users").select(
        "user_id",
        F.col("account_status").alias("user_account_status"),
        F.col("kyc_tier").alias("user_kyc_tier"),
        F.col("signup_date").alias("user_signup_date"),
    )
    wallet_counts = (
        dp.read("wallets")
        .groupBy("user_id")
        .agg(F.count("wallet_id").alias("user_wallet_count"))
    )
    return (
        dp.read_stream("wallets")
        # 1. Cast to proper types
        .withColumn("opened_date", F.to_date("opened_date", "yyyy-MM-dd"))
        .withColumn("daily_limit_ngn", F.col("daily_limit_ngn").cast("decimal(18,2)"))
        .withColumn("current_balance_ngn", F.col("current_balance_ngn").cast("decimal(18,2)"))
        # Bring in owner status and wallet count (left joins keep orphan wallets)
        .join(users, "user_id", "left")
        .join(wallet_counts, "user_id", "left")
        # 2. Orphan wallet flag
        .withColumn(
            "has_matching_user",
            F.when(F.col("user_account_status").isNotNull(), "Yes").otherwise("No")
        )
        # 3. Effective status
        .withColumn(
            "effective_status",
            F.when(
                (F.col("wallet_status") == "ACTIVE") & (F.col("user_account_status") == "ACTIVE"), "Yes"
            ).otherwise("No")
        )
        # 5. Balance above daily limit (informational flag)
        .withColumn(
            "balance_above_limit",
            F.when(F.col("current_balance_ngn") > F.col("daily_limit_ngn"), "Yes").otherwise("No")
        )
        .select(
            "wallet_id", "user_id", "wallet_type", "opened_date", "daily_limit_ngn",
            "current_balance_ngn", "balance_above_limit", "wallet_status", "user_account_status",
            "effective_status", "has_matching_user", "user_wallet_count", "user_kyc_tier",
            "user_signup_date", "_source_file", "_ingested_at"
        )
    )
