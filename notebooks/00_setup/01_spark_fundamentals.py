# Databricks notebook source
from pyspark.sql import functions as F

transactions = [
    ("TXN001", "UPI", 250000, "SUCCESS"),
    ("TXN002", "CARD", 750000, "SUCCESS"),
    ("TXN003", "UPI", 100000, "FAILED"),
    ("TXN004", "NEFT", 1500000, "SUCCESS"),
    ("TXN005", "CARD", 900000, "SUCCESS")
]

columns = [
    "transaction_id",
    "payment_channel",
    "amount_minor",
    "status"
]

df = spark.createDataFrame(transactions, columns)

display(df)

# COMMAND ----------

df_success = (
    df.filter(F.col("status") == "SUCCESS")
      .withColumn(
          "amount_inr",
          F.col("amount_minor") / 100
      )
      .select(
          "transaction_id",
          "payment_channel",
          "amount_inr"
      )
)

# COMMAND ----------

display(df_success)

print("Total transactions:", df.count())
print("Successful transactions:", df_success.count())

# COMMAND ----------

df_summary = (
    df_success
    .groupBy("payment_channel")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_inr").alias("total_amount")
    )
)

display(df_summary)

# COMMAND ----------

df_summary.explain()

# COMMAND ----------

