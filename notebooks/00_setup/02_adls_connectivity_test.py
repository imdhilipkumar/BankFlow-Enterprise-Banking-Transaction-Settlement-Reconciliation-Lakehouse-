# Databricks notebook source
# BankFlow - ADLS Gen2 Connectivity Test

storage_account = "dkdatahub2027"
container_name = "bankflow"

base_path = f"abfss://{container_name}@{storage_account}.dfs.core.windows.net"

print("BankFlow Storage Path")
print(base_path)

# COMMAND ----------

# List Raw layer directories

display(dbutils.fs.ls(f"{base_path}/raw/"))

# COMMAND ----------

# Read incremental transaction data

transactions_path = (
    f"{base_path}/raw/sql_incremental/transactions/"
    "ingestion_date=2026-12-23/"
)

df_transactions = spark.read.parquet(transactions_path)

display(df_transactions.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F

display(
    df_transactions.agg(
        F.count("*").alias("total_records"),
        F.count_distinct("transaction_id").alias("unique_transactions")
    )
)

# COMMAND ----------

