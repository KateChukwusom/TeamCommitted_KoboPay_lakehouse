# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC select * from kobopay.silver.failed_payment_reasons;
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY kobopay.bronze.banks;

# COMMAND ----------

# MAGIC %sql
# MAGIC show grants on schema kobopay.silver;
# MAGIC
# MAGIC grant select, modify on schema kobopay.silver to `account users`

# COMMAND ----------

# MAGIC %sql
# MAGIC DECLARE OR REPLACE VARIABLE StartDate DATE DEFAULT DATE'2020-01-01';
# MAGIC DECLARE OR REPLACE VARIABLE EndDate   DATE DEFAULT DATE'2030-12-31';
# MAGIC
# MAGIC WITH DateSeries AS (
# MAGIC     SELECT explode(sequence(StartDate, EndDate, INTERVAL 1 DAY)) AS `Date`
# MAGIC )
# MAGIC SELECT 
# MAGIC     `Date`,
# MAGIC     YEAR(`Date`)                                AS `Year`,
# MAGIC     concat('Q', CAST(quarter(`Date`) AS STRING)) AS `Quarter`,
# MAGIC     CAST(ceil((dayofyear(`Date`) + dayofweek(trunc(`Date`, 'YEAR')) - 1) / 7) AS INT) AS `Week Number`,
# MAGIC     MONTH(`Date`)                               AS `Month Number`,
# MAGIC     date_format(`Date`, 'MMMM')                 AS `Month`,
# MAGIC     date_format(`Date`, 'EEEE')                 AS `Day of Week`
# MAGIC FROM DateSeries;

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT CREATE MATERIALIZED VIEW ON SCHEMA kobopay.gold TO `account users`
