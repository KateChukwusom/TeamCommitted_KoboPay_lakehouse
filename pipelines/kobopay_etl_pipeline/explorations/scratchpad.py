# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC select * from kobopay.bronze.transaction
# MAGIC limit 1
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY kobopay.bronze.banks;

# COMMAND ----------

# MAGIC %sql
# MAGIC show grants on schema kobopay.silver;
# MAGIC
# MAGIC grant select, modify on schema kobopay.silver to `account users`
