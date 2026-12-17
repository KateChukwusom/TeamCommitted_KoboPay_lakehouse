# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC select * from kobopay.bronze.wallets
# MAGIC limit 5

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY kobopay.bronze.banks;
