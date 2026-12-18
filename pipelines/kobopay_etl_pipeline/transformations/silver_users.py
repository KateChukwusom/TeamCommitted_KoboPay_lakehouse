from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------------------- 1. State standardisation ----------------------------------------------------------------
# Bronze `state` has 87 spellings for 18 states (e.g. "LAG", "lagos", "Lagos State", "Abuja FCT").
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
VALID_STATES = sorted(set(STATE_LOOKUP.values()))


def standardize_state(col_name):
    """Map any known state variant to its canonical name; unknown values pass through trimmed."""
    key = F.upper(F.trim(F.regexp_replace(F.col(col_name), r"(?i)\s+state\s*$", "")))
    lookup = F.create_map(*[F.lit(x) for kv in STATE_LOOKUP.items() for x in kv])
    return F.coalesce(lookup[key], F.trim(F.col(col_name)))


# ====================== SILVER USERS (source: bronze `users`) ======================================================
# Fixes applied:
#   1. duplicates  -> 25 exact duplicate rows removed; one row per user_id (latest ingested record wins)
#   2. state       -> 87 spellings standardised to 18 canonical names (see STATE_LOOKUP)
#   3. data types  -> signup_date STRING -> DATE, kyc_tier STRING -> INT
# Notes:
#   - full_name is NOT unique (1,237 names for 5,000 users). Always join/count on user_id, never on full_name.
#   - user_id, city and nulls are already clean; expectations below guard against regressions.
VALID_STATES_SQL = ", ".join("'{}'".format(s) for s in VALID_STATES)


@dp.table(
    name="silver_users",
    comment="Cleaned users: standardised state, deduplicated on user_id, typed signup_date and kyc_tier"
)
@dp.expect_or_fail("user_id_not_null", "user_id IS NOT NULL")
@dp.expect("valid_user_id_format", "user_id RLIKE '^U[0-9]{5}$'")
@dp.expect("valid_state", "state IN ({})".format(VALID_STATES_SQL))
@dp.expect("valid_signup_date", "signup_date IS NOT NULL AND signup_date <= CAST(_ingested_at AS DATE)")
@dp.expect("valid_kyc_tier", "kyc_tier IN (1, 2, 3)")
@dp.expect("valid_account_status", "account_status IN ('ACTIVE', 'DORMANT')")
def silver_users():
    latest_first = Window.partitionBy("user_id").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    return (
        spark.read.table("users")
        # 1. Deduplicate: keep latest record per user_id
        .withColumn("_rn", F.row_number().over(latest_first))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        # 2. Standardise state
        .withColumn("state", standardize_state("state"))
        # 3. Cast to proper types
        .withColumn("signup_date", F.to_date("signup_date", "yyyy-MM-dd"))
        .withColumn("kyc_tier", F.col("kyc_tier").cast("int"))
        .select(
            "user_id", "full_name", "state", "city", "signup_date",
            "kyc_tier", "account_status", "_source_file", "_ingested_at"
        )
    )
