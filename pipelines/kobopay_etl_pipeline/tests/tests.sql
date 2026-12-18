
/* ============================= 6. VALIDATION TESTS ============================= */

-- A. Structural tests: every row should return passed = true after each load
SELECT 'row count matches silver' AS test,
       (SELECT COUNT(*) FROM kobopay.gold.fact_transaction) = (SELECT COUNT(*) FROM kobopay.silver.transaction) AS passed
UNION ALL SELECT 'transaction_id is unique',
       (SELECT COUNT(*) - COUNT(DISTINCT transaction_id) FROM kobopay.gold.fact_transaction) = 0
UNION ALL SELECT 'failed-but-debited matches silver flag',
       (SELECT COUNT(*) FROM kobopay.gold.fact_transaction WHERE is_failed_but_debited)
     = (SELECT COUNT(*) FROM kobopay.silver.transaction WHERE is_failed_but_debited)
UNION ALL SELECT 'invalid-amount count matches silver flag',
       (SELECT COUNT(*) FROM kobopay.gold.fact_transaction WHERE is_invalid_amount)
     = (SELECT COUNT(*) FROM kobopay.silver.transaction WHERE is_invalid_amount)
UNION ALL SELECT 'every failed transaction has a reason category',
       (SELECT COUNT(*) FROM kobopay.gold.fact_transaction WHERE is_failed AND failure_reason_category IS NULL) = 0
UNION ALL SELECT 'success value reconciles to silver (valid amounts only)',
       (SELECT SUM(success_amount) FROM kobopay.gold.fact_transaction)
     = (SELECT SUM(amount) FROM kobopay.silver.transaction WHERE status = 'SUCCESS' AND amount > 0)
UNION ALL SELECT 'agg_bank_daily attempts = fact rows',
       (SELECT SUM(attempts) FROM kobopay.gold.agg_bank_daily) = (SELECT COUNT(*) FROM kobopay.gold.fact_transaction)
UNION ALL SELECT 'agg_hourly_activity attempts = fact rows',
       (SELECT SUM(attempts) FROM kobopay.gold.agg_hourly_activity) = (SELECT COUNT(*) FROM kobopay.gold.fact_transaction)
UNION ALL SELECT 'user_risk covers every sender',
       (SELECT COUNT(*) FROM kobopay.gold.user_risk) = (SELECT COUNT(DISTINCT sender_user_id) FROM kobopay.gold.fact_transaction);

-- B. Regression tests for the silver snapshot used in this analysis (counts change as data grows)
SELECT 'fact rows = 216,087' AS test, (SELECT COUNT(*) FROM kobopay.gold.fact_transaction) = 216087 AS passed
UNION ALL SELECT 'unknown-sender rows = 540', (SELECT COUNT(*) FROM kobopay.gold.fact_transaction WHERE sender_state = 'UNKNOWN') = 540
UNION ALL SELECT 'unknown-bank rows = 648',   (SELECT COUNT(*) FROM kobopay.gold.fact_transaction WHERE bank_name = 'UNKNOWN') = 648
UNION ALL SELECT 'failed-but-debited = 1,788 transactions / 26,947,734.74',
       (SELECT COUNT(*) FROM kobopay.gold.fact_transaction WHERE is_failed_but_debited) = 1788
   AND (SELECT SUM(failed_debited_amount) FROM kobopay.gold.fact_transaction) = 26947734.74
UNION ALL SELECT 'double charges = 1,347 / 988 customers / 24,411,651.56',
       (SELECT SUM(extra_charges) FROM kobopay.gold.vw_double_charges) = 1347
   AND (SELECT COUNT(*) FROM kobopay.gold.vw_double_charges) = 988
   AND (SELECT SUM(duplicated_amount) FROM kobopay.gold.vw_double_charges) = 24411651.56
UNION ALL SELECT 'risk users: burst 12, heavy 40, odd-hour 10, risk-block 23, any rule 55, two or more 18',
       (SELECT SUM(CAST(rule_failure_burst AS INT)) FROM kobopay.gold.user_risk) = 12
   AND (SELECT SUM(CAST(rule_heavy_failures AS INT)) FROM kobopay.gold.user_risk) = 40
   AND (SELECT SUM(CAST(rule_large_odd_hour_transfer AS INT)) FROM kobopay.gold.user_risk) = 10
   AND (SELECT SUM(CAST(rule_repeated_risk_blocks AS INT)) FROM kobopay.gold.user_risk) = 23
   AND (SELECT COUNT(*) FROM kobopay.gold.vw_suspicious_accounts) = 55
   AND (SELECT COUNT(*) FROM kobopay.gold.user_risk WHERE rules_hit >= 2) = 18;