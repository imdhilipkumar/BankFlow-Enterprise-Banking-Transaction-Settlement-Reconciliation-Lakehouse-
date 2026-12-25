# Databricks notebook source
# BankFlow - Spark Environment Validation

import sys

print("BankFlow Environment Validation")
print("--------------------------------")
print("Python Version:", sys.version)
print("Spark Version:", spark.version)
print("Spark Session:", spark)

# COMMAND ----------

# Test Spark DataFrame execution

df_test = spark.range(1, 11)

display(df_test)

print("Total records:", df_test.count())

# COMMAND ----------

