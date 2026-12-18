-- ============================================================================
-- KOBOPAY GOLD LAYER - Lakeflow / DLT pipeline file (SQL)
-- Every object is a MATERIALIZED VIEW. The pipeline works out the run order.
-- Prerequisite: the schema kobopay.gold must already exist.
-- ASSUMPTION: silver created_ts is UTC; business time is Africa/Lagos.
-- ============================================================================


-- ============================ 1. DIMENSIONS ============================

-- Calendar: one row per day, 2022-2028, with a festive-season flag
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.dim_date
COMMENT 'One row per calendar day, 2022-2028'
AS
SELECT d                                   AS full_date,
       year(d)                             AS year,
       month(d)                            AS month,
       date_format(d, 'yyyy-MM')           AS year_month,
       date_format(d, 'EEEE')              AS day_name,
       dayofweek(d) IN (1, 7)              AS is_weekend,
       d BETWEEN DATE'2026-12-01' AND DATE'2026-12-31' AS is_festive_season   -- business to confirm
FROM (SELECT explode(sequence(DATE'2022-01-01', DATE'2028-12-31', INTERVAL 1 DAY)) AS d);

-- Users: current profile of each user (no history kept)
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.dim_user
COMMENT 'Current profile of each user'
AS
SELECT user_id, full_name, state, city, signup_date, kyc_tier, account_status
FROM kobopay.silver.users;

-- Wallets: current wallet details, balance and limit
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.dim_wallet
COMMENT 'Current wallet details, balance and limit'
AS
SELECT wallet_id, user_id, wallet_type, opened_date, wallet_status,
       daily_limit_ngn, current_balance_ngn,
       balance_above_limit,
       balance_above_limit = 'Yes' AS is_balance_above_limit,
       effective_status,
       effective_status    = 'Yes' AS is_effectively_active
FROM kobopay.silver.wallets;

-- Banks: the 18 banks
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.dim_bank
COMMENT 'Bank reference data'
AS
SELECT bank_name, bank_code, bank_type
FROM kobopay.silver.banks;

-- Failure reasons: the 7 reason codes with category and retryable flag
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.dim_failure_reason
COMMENT 'Failure reason reference data'
AS
SELECT reason_code, reason_description, reason_category, is_retryable
FROM kobopay.silver.failed_payment_reasons;


-- ================= 2. FACT_TRANSACTION (one row per transaction) =================

CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.fact_transaction (
  -- Data-quality rules: rows that break a rule are counted in the pipeline's quality metrics, not dropped
  CONSTRAINT transaction_id_present EXPECT (transaction_id IS NOT NULL),
  CONSTRAINT status_is_known        EXPECT (status IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')),
  CONSTRAINT failed_has_reason      EXPECT (NOT is_failed OR failure_reason_category IS NOT NULL)
)
COMMENT 'One row per transaction, in Lagos business time, with money-at-risk, duplicate and risk flags'
AS
WITH t AS (   -- Step 1: add Lagos time and a cleaned amount (NULL if amount is missing, zero or negative)
  SELECT *,
         from_utc_timestamp(created_ts, 'Africa/Lagos') AS ts_lagos,
         CASE WHEN amount IS NULL OR amount <= 0 THEN NULL ELSE amount END AS amount_valid
  FROM kobopay.silver.transaction),

dup AS (      -- Step 2: for each successful, debited charge, find the previous identical charge on the same wallet
  SELECT transaction_id,
         LAG(transaction_id) OVER w AS prev_transaction_id,
         unix_timestamp(created_ts) - unix_timestamp(LAG(created_ts) OVER w) AS seconds_since_prev
  FROM t
  WHERE status = 'SUCCESS' AND wallet_debited = 'Y' AND amount > 0
  WINDOW w AS (PARTITION BY sender_wallet_id, txn_type, bank_name, amount ORDER BY created_ts, transaction_id)),   -- FIX: txn_type

x AS (        -- Step 3: attach sender state, failure reason and the duplicate result
  SELECT t.*, u.state AS u_state, r.reason_category, r.is_retryable,
         d.prev_transaction_id, d.seconds_since_prev,
         COALESCE(d.seconds_since_prev <= 120, false) AS is_dup      -- repeat within 120 seconds = suspected double charge
  FROM t
  LEFT JOIN dup d                                   ON d.transaction_id = t.transaction_id
  LEFT JOIN kobopay.silver.users u                  ON u.user_id = t.sender_user_id
  LEFT JOIN kobopay.silver.failed_payment_reasons r ON r.reason_code = t.failure_reason_code)

SELECT                                    -- Step 4: final columns
  transaction_id,
  -- When (Lagos business time; UTC kept for reference)
  created_ts                      AS created_ts_utc,
  ts_lagos                        AS created_ts_lagos,
  CAST(ts_lagos AS DATE)          AS transaction_date,
  hour(ts_lagos)                  AS transaction_hour,

  -- Who / what / where
  sender_user_id, sender_wallet_id,
  txn_type                        AS transaction_type,
  channel, status,
  bank_name, failure_reason_code,
  reason_category                 AS failure_reason_category,
  is_retryable,
  COALESCE(u_state, 'UNKNOWN')    AS sender_state,                   -- sender's home state
  dest_state,
  CASE WHEN u_state IS NOT NULL AND dest_state <> 'NOT_APPLICABLE'
       THEN concat(u_state, ' ', 'to', ' ', dest_state) END AS corridor,     -- NULL when not a state-to-state transfer

  -- Amounts (valid amount only; 0 when a measure does not apply, so SUM is always safe)
  amount                          AS amount_raw,
  amount_valid,
  CAST(COALESCE(fee, 0) AS DECIMAL(18,2)) AS fee,
  CAST(CASE WHEN status = 'SUCCESS' THEN COALESCE(amount_valid, 0) ELSE 0 END AS DECIMAL(18,2)) AS success_amount,
  CAST(CASE WHEN status = 'SUCCESS' THEN COALESCE(fee, 0)          ELSE 0 END AS DECIMAL(18,2)) AS success_fee,
  CAST(CASE WHEN status = 'FAILED' AND wallet_debited = 'Y'  THEN COALESCE(amount_valid, 0) ELSE 0 END AS DECIMAL(18,2)) AS failed_debited_amount,
  CAST(CASE WHEN status = 'FAILED' AND wallet_debited = 'Y'  THEN COALESCE(fee, 0)          ELSE 0 END AS DECIMAL(18,2)) AS failed_debited_fee,
  CAST(CASE WHEN status = 'PENDING' AND wallet_debited = 'Y' THEN COALESCE(amount_valid, 0) ELSE 0 END AS DECIMAL(18,2)) AS pending_debited_amount,
  CAST(CASE WHEN is_dup THEN COALESCE(amount_valid, 0) ELSE 0 END AS DECIMAL(18,2)) AS duplicate_amount,
  CAST(CASE WHEN is_dup THEN COALESCE(fee, 0)          ELSE 0 END AS DECIMAL(18,2)) AS duplicate_fee,

  -- Status flags
  (status = 'SUCCESS')  AS is_successful,
  (status = 'FAILED')   AS is_failed,
  (status = 'PENDING')  AS is_pending,
  (status = 'REVERSED') AS is_reversed,

  -- Business flags
  (status = 'FAILED'  AND wallet_debited = 'Y') AS is_failed_but_debited,   -- failed but money left the wallet
  (status = 'PENDING' AND wallet_debited = 'Y') AS is_pending_debited,      -- debited, may still settle
  is_dup                                         AS is_suspected_duplicate,  -- the repeat, not the original
  prev_transaction_id,
  seconds_since_prev                             AS seconds_since_prev_same_transaction,
  COALESCE(txn_type = 'TRANSFER' AND status = 'SUCCESS' AND amount_valid >= 278000
           AND hour(ts_lagos) BETWEEN 0 AND 4, false) AS is_large_odd_hour_transfer,

  -- Data quality flags (rows are flagged, never deleted)
  (amount_valid IS NULL)                         AS is_invalid_amount,
  is_orphan_sender,                                                         -- sender not found in users/wallets
  (created_ts > current_timestamp())             AS is_future_dated,        -- computed at each refresh
  NOT ((amount_valid IS NULL) OR is_orphan_sender) AS is_clean_for_value
FROM x;


-- ================ 3. USER_RISK (one row per user, suspicious-account rules) ================

CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.user_risk
COMMENT 'One row per sender with the four suspicious-account rules and rules_hit'
AS
WITH failed_w AS (   -- for every failed transaction: how many failures did this user have in the last hour?
  SELECT sender_user_id,
         COUNT(*) OVER (PARTITION BY sender_user_id ORDER BY unix_timestamp(created_ts_utc)
                        RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW) AS failed_in_1h
  FROM kobopay.gold.fact_transaction
  WHERE is_failed),
burst AS (           -- worst one-hour failure count per user
  SELECT sender_user_id, MAX(failed_in_1h) AS peak_failed_in_1h
  FROM failed_w GROUP BY sender_user_id),
per_user AS (        -- totals per user
  SELECT sender_user_id,
         COUNT(*)                                                          AS transactions,
         SUM(CASE WHEN is_failed THEN 1 ELSE 0 END)                        AS failed_transactions,
         SUM(CASE WHEN failure_reason_code = 'F06' THEN 1 ELSE 0 END)      AS risk_blocks,              -- blocked by risk engine
         SUM(CASE WHEN is_large_odd_hour_transfer THEN 1 ELSE 0 END)       AS large_odd_hour_transfers,
         CAST(SUM(CASE WHEN is_large_odd_hour_transfer THEN amount_valid ELSE 0 END) AS DECIMAL(18,2)) AS large_odd_hour_value
  FROM kobopay.gold.fact_transaction GROUP BY sender_user_id),
r AS (
  SELECT p.*, COALESCE(b.peak_failed_in_1h, 0) AS peak_failed_in_1h
  FROM per_user p LEFT JOIN burst b ON b.sender_user_id = p.sender_user_id),
s AS (               -- apply the four rules
  SELECT r.*,
         (peak_failed_in_1h         >= 5)  AS rule_failure_burst,              -- 5+ failures within an hour
         (failed_transactions       >= 20) AS rule_heavy_failures,             -- 20+ failures overall
         (large_odd_hour_transfers  >= 1)  AS rule_large_odd_hour_transfer,    -- large transfer in the early hours
         (risk_blocks               >= 3)  AS rule_repeated_risk_blocks        -- 3+ risk-engine blocks
  FROM r)
SELECT s.*,
       CAST(rule_failure_burst AS INT) + CAST(rule_heavy_failures AS INT)
       + CAST(rule_large_odd_hour_transfer AS INT) + CAST(rule_repeated_risk_blocks AS INT) AS rules_hit
FROM s;


-- ============================== 4. AGGREGATES ==============================

-- Per bank per day: attempts, failures and failure reasons
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.agg_bank_daily
COMMENT 'Attempts, failures and failure reasons per bank per day'
AS
SELECT transaction_date, bank_name,
       COUNT(*)                                                                            AS attempts,
       SUM(CASE WHEN is_successful THEN 1 ELSE 0 END)                                      AS successes,
       SUM(CASE WHEN is_failed THEN 1 ELSE 0 END)                                          AS failed,
       SUM(CASE WHEN is_pending THEN 1 ELSE 0 END)                                         AS pending,
       SUM(CASE WHEN is_reversed THEN 1 ELSE 0 END)                                        AS reversed,
       SUM(CASE WHEN is_failed AND failure_reason_category = 'CUSTOMER' THEN 1 ELSE 0 END) AS failed_customer,
       SUM(CASE WHEN is_failed AND failure_reason_category = 'BANK'     THEN 1 ELSE 0 END) AS failed_bank,
       SUM(CASE WHEN is_failed AND failure_reason_category = 'NETWORK'  THEN 1 ELSE 0 END) AS failed_network,
       SUM(CASE WHEN is_failed AND failure_reason_category = 'RISK'     THEN 1 ELSE 0 END) AS failed_risk,
       SUM(CASE WHEN is_failed AND failure_reason_code = 'F02'          THEN 1 ELSE 0 END) AS failed_timeout,   -- beneficiary bank timeout
       SUM(success_amount)        AS success_value,
       SUM(failed_debited_amount) AS failed_debited_amount
FROM kobopay.gold.fact_transaction
GROUP BY transaction_date, bank_name;

-- Per sender-state to destination-state corridor per day
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.agg_corridor_daily
COMMENT 'Attempts and value per state-to-state corridor per day'
AS
SELECT transaction_date, sender_state, dest_state, corridor,
       COUNT(*)                                        AS attempts,
       SUM(CASE WHEN is_successful THEN 1 ELSE 0 END)  AS successes,
       SUM(CASE WHEN is_failed THEN 1 ELSE 0 END)      AS failed,
       SUM(success_amount)                             AS success_value
FROM kobopay.gold.fact_transaction
WHERE corridor IS NOT NULL
GROUP BY transaction_date, sender_state, dest_state, corridor;

-- Per day per Lagos hour
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.agg_hourly_activity
COMMENT 'Attempts and value per day per Lagos hour'
AS
SELECT transaction_date, transaction_hour,
       COUNT(*)                                        AS attempts,
       SUM(CASE WHEN is_successful THEN 1 ELSE 0 END)  AS successes,
       SUM(CASE WHEN is_failed THEN 1 ELSE 0 END)      AS failed,
       SUM(success_amount)                             AS success_value
FROM kobopay.gold.fact_transaction
GROUP BY transaction_date, transaction_hour;


-- ============================ 5. BUSINESS VIEWS (materialized) ============================

-- Q1: failure rate by bank and month, plus failure reasons. December is partial: compare rates, not counts.
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.vw_bank_failure_monthly
COMMENT 'Q1: failure rate and reasons by bank and month'
AS
SELECT date_format(transaction_date, 'yyyy-MM') AS year_month, bank_name,
       COUNT(DISTINCT transaction_date) AS days_covered,
       SUM(attempts) AS attempts, SUM(failed) AS failed,
       ROUND(100.0 * SUM(failed) / SUM(attempts), 2) AS failure_rate_pct,
       SUM(failed_timeout) AS timeouts, SUM(failed_customer) AS customer_failures,
       SUM(failed_network) AS network_failures, SUM(failed_risk) AS risk_failures
FROM kobopay.gold.agg_bank_daily
GROUP BY date_format(transaction_date, 'yyyy-MM'), bank_name;

-- Q2: top corridors by month; the daily average makes a partial month comparable
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.vw_corridor_monthly
COMMENT 'Q2: corridor volume by month with daily averages'
AS
SELECT date_format(transaction_date, 'yyyy-MM') AS year_month, corridor, sender_state, dest_state,
       COUNT(DISTINCT transaction_date) AS active_days,
       SUM(attempts) AS attempts,
       ROUND(SUM(attempts) / COUNT(DISTINCT transaction_date), 1) AS avg_daily_attempts,
       SUM(success_value) AS success_value
FROM kobopay.gold.agg_corridor_daily
GROUP BY date_format(transaction_date, 'yyyy-MM'), corridor, sender_state, dest_state;

-- Q3: busiest Lagos hours, split by festive season
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.vw_peak_hours
COMMENT 'Q3: busiest Lagos hours, split by festive season'
AS
SELECT d.is_festive_season, a.transaction_hour,
       SUM(a.attempts) AS attempts,
       COUNT(DISTINCT a.transaction_date) AS days,
       ROUND(SUM(a.attempts) / COUNT(DISTINCT a.transaction_date), 1) AS avg_attempts_per_day
FROM kobopay.gold.agg_hourly_activity a
JOIN kobopay.gold.dim_date d ON d.full_date = a.transaction_date
GROUP BY d.is_festive_season, a.transaction_hour;

-- Q4: suspicious accounts = users who triggered at least one rule
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.vw_suspicious_accounts
COMMENT 'Q4: users who triggered at least one risk rule'
AS
SELECT * FROM kobopay.gold.user_risk WHERE rules_hit >= 1;

-- Bonus 1: double charges per customer (extra charges only, not the originals)
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.vw_double_charges
COMMENT 'Bonus: suspected double charges per customer'
AS
SELECT sender_user_id, COUNT(*) AS extra_charges,
       SUM(duplicate_amount) AS duplicated_amount, SUM(duplicate_fee) AS duplicated_fee
FROM kobopay.gold.fact_transaction
WHERE is_suspected_duplicate
GROUP BY sender_user_id;

-- Bonus 2: money debited from wallets that did not complete
CREATE OR REFRESH MATERIALIZED VIEW kobopay.gold.vw_money_at_risk
COMMENT 'Bonus: failed-but-debited and pending-debited money'
AS
SELECT 'FAILED_BUT_DEBITED' AS bucket, COUNT(*) AS transactions, COUNT(DISTINCT sender_user_id) AS customers,
       SUM(failed_debited_amount) AS amount_ngn, SUM(failed_debited_fee) AS fee_ngn
FROM kobopay.gold.fact_transaction WHERE is_failed_but_debited
UNION ALL
SELECT 'PENDING_DEBITED', COUNT(*), COUNT(DISTINCT sender_user_id), SUM(pending_debited_amount), CAST(0 AS DECIMAL(18,2))
FROM kobopay.gold.fact_transaction WHERE is_pending_debited;