# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC select * from kobopay.bronze.banks

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY kobopay.bronze.banks;
