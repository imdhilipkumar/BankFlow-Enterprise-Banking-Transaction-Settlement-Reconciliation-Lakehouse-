# Databricks notebook source
# BankFlow - Bronze Layer Ingestion

from pyspark.sql import functions as F

# Storage configuration
storage_account = "dkdatahub2027"
container_name = "bankflow"

base_path = (
    f"abfss://{container_name}@{storage_account}"
    ".dfs.core.windows.net"
)

# Data layer paths
raw_path = f"{base_path}/raw"
bronze_path = f"{base_path}/bronze"

# Initial ingestion date
ingestion_date = "2026-12-23"

print("Raw Path:", raw_path)
print("Bronze Path:", bronze_path)
print("Ingestion Date:", ingestion_date)

# COMMAND ----------

# Reusable function to read Parquet datasets

def read_parquet_dataset(source_folder, dataset_name):

    dataset_path = f"{raw_path}/{source_folder}/{dataset_name}"

    partition_path = (
        f"{dataset_path}/ingestion_date={ingestion_date}/"
    )

    df = (
        spark.read
        .option("basePath", dataset_path)
        .parquet(partition_path)
    )

    return df

# COMMAND ----------

# Read SQL incremental datasets

df_customers = read_parquet_dataset(
    "sql_incremental", "customers"
)

df_accounts = read_parquet_dataset(
    "sql_incremental", "accounts"
)

df_transactions = read_parquet_dataset(
    "sql_incremental", "transactions"
)

# Read SQL full-load dataset

df_fee_configurations = read_parquet_dataset(
    "sql", "fee_configurations"
)

# COMMAND ----------

# Validate SQL dataset record counts

print("Customers:", df_customers.count())
print("Accounts:", df_accounts.count())
print("Transactions:", df_transactions.count())
print("Fee Configurations:", df_fee_configurations.count())

# COMMAND ----------

# Inspect transaction schema

df_transactions.printSchema()

# COMMAND ----------

# Verify records received from each ADF pipeline run

display(
    df_transactions
    .groupBy("ingestion_date", "run_id")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# Reusable function to read CSV datasets

def read_csv_dataset(dataset_name):

    dataset_path = f"{raw_path}/csv/{dataset_name}"

    partition_path = (
        f"{dataset_path}/ingestion_date={ingestion_date}/"
    )

    df = (
        spark.read
        .option("basePath", dataset_path)
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .csv(partition_path)
    )

    return df

# COMMAND ----------

# Read settlement datasets

df_settlements = read_csv_dataset(
    "settlements"
)

df_settlement_batches = read_csv_dataset(
    "settlement_batches"
)

# COMMAND ----------

# Validate CSV dataset record counts

print("Settlements:", df_settlements.count())

print("Settlement Batches:", df_settlement_batches.count())

# COMMAND ----------

# Inspect CSV schemas

print("Settlements Schema")
df_settlements.printSchema()

print("Settlement Batches Schema")
df_settlement_batches.printSchema()

# COMMAND ----------

# Preview settlement records

display(df_settlements.limit(5))

# Preview settlement batch records

display(df_settlement_batches.limit(5))

# COMMAND ----------

# Verify settlement file ingestion details

display(
    df_settlements
    .groupBy("ingestion_date", "file_id")
    .count()
)

display(
    df_settlement_batches
    .groupBy("ingestion_date", "file_id")
    .count()
)

# COMMAND ----------

# Inspect JSON file formats

def inspect_json_file(source_folder, dataset_name):

    dataset_path = (
        f"{raw_path}/{source_folder}/{dataset_name}/"
        f"ingestion_date={ingestion_date}/"
    )

    # Identify the first partition folder
    folders = [
        item for item in dbutils.fs.ls(dataset_path)
        if item.isDir()
    ]

    # Identify the first data file
    files = [
        item for item in dbutils.fs.ls(folders[0].path)
        if not item.isDir()
        and not item.name.startswith(("_", "."))
    ]

    # Read a small preview
    preview = dbutils.fs.head(files[0].path, 500)

    print("=" * 60)
    print("Dataset:", dataset_name)
    print("Filename:", files[0].name)
    print("=" * 60)
    print(preview)
    print()

# COMMAND ----------

# Inspect payment events

inspect_json_file(
    "json",
    "payment_events"
)

# Inspect transaction adjustments

inspect_json_file(
    "json",
    "transaction_adjustments"
)

# Inspect payment providers API response

inspect_json_file(
    "api",
    "payment_providers"
)

# COMMAND ----------

# Reusable function to read JSON datasets

def read_json_dataset(source_folder, dataset_name, multiline=True):

    dataset_path = f"{raw_path}/{source_folder}/{dataset_name}"

    partition_path = (
        f"{dataset_path}/ingestion_date={ingestion_date}/"
    )

    df = (
        spark.read
        .option("basePath", dataset_path)
        .option("multiLine", multiline)
        .option("mode", "FAILFAST")
        .json(partition_path)
    )

    return df

# COMMAND ----------

# Read payment events

df_payment_events = read_json_dataset(
    "json",
    "payment_events",
    multiline=True
)

# Read transaction adjustments

df_transaction_adjustments = read_json_dataset(
    "json",
    "transaction_adjustments",
    multiline=True
)

# Read payment providers API data

df_payment_providers = read_json_dataset(
    "api",
    "payment_providers",
    multiline=True
)

# COMMAND ----------

# Validate JSON record counts

print("Payment Events:", df_payment_events.count())

print(
    "Transaction Adjustments:",
    df_transaction_adjustments.count()
)

print(
    "Payment Providers:",
    df_payment_providers.count()
)

# COMMAND ----------

# Inspect JSON schemas

print("Payment Events Schema")
df_payment_events.printSchema()

print("Transaction Adjustments Schema")
df_transaction_adjustments.printSchema()

print("Payment Providers Schema")
df_payment_providers.printSchema()

# COMMAND ----------

# Preview JSON records

display(df_payment_events.limit(5))

display(df_transaction_adjustments.limit(5))

display(df_payment_providers.limit(5))

# COMMAND ----------

# Inspect transaction lifecycle

display(
    df_payment_events
    .filter(F.col("transaction_id") == "TXN00000001")
    .select(
        "transaction_id",
        "event_id",
        "event_type",
        "event_sequence",
        "event_time"
    )
    .orderBy("event_sequence")
)

# COMMAND ----------

# BankFlow - Raw dataset collection

raw_datasets = {
    "customers": df_customers,
    "accounts": df_accounts,
    "transactions": df_transactions,
    "fee_configurations": df_fee_configurations,
    "settlements": df_settlements,
    "settlement_batches": df_settlement_batches,
    "payment_events": df_payment_events,
    "transaction_adjustments": df_transaction_adjustments,
    "payment_providers": df_payment_providers
}

print("Total datasets:", len(raw_datasets))

# COMMAND ----------

# Validate all raw datasets

validation_results = []

for dataset_name, df in raw_datasets.items():

    record_count = df.count()
    column_count = len(df.columns)

    has_ingestion_date = "ingestion_date" in df.columns

    has_lineage = (
        "file_id" in df.columns
        or "run_id" in df.columns
    )

    status = (
        "PASS"
        if record_count > 0
        and has_ingestion_date
        and has_lineage
        else "FAIL"
    )

    validation_results.append((
        dataset_name,
        record_count,
        column_count,
        has_ingestion_date,
        has_lineage,
        status
    ))

df_validation_summary = spark.createDataFrame(
    validation_results,
    [
        "dataset_name",
        "record_count",
        "column_count",
        "has_ingestion_date",
        "has_lineage",
        "validation_status"
    ]
)

display(
    df_validation_summary.orderBy("dataset_name")
)

# COMMAND ----------

# Validate transaction history

transaction_stats = df_transactions.agg(
    F.count("*").alias("total_records"),
    F.count_distinct("transaction_id").alias(
        "unique_transactions"
    )
).first()

total_records = transaction_stats["total_records"]

unique_transactions = transaction_stats["unique_transactions"]

additional_versions = total_records - unique_transactions

print("Total Records:", total_records)
print("Unique Transactions:", unique_transactions)
print("Additional Versions:", additional_versions)

# COMMAND ----------

# Validate before Bronze ingestion

failed_datasets = [
    row[0]
    for row in validation_results
    if row[-1] == "FAIL"
]

if len(raw_datasets) != 9:
    raise ValueError(
        "Dataset validation failed: Expected 9 datasets"
    )

if failed_datasets:
    raise ValueError(
        f"Validation failed for: {failed_datasets}"
    )

print("=" * 50)
print("BANKFLOW RAW DATA VALIDATION")
print("=" * 50)
print("Total datasets validated:", len(raw_datasets))
print("Failed datasets:", len(failed_datasets))
print("Validation status: PASSED")
print("Ready for Bronze ingestion")
print("=" * 50)

# COMMAND ----------

# Generate Bronze ingestion batch information

from datetime import datetime, timezone
from uuid import uuid4
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

bronze_batch_id = str(uuid4())
bronze_processed_at = datetime.now(timezone.utc)

print("Bronze Batch ID:", bronze_batch_id)
print("Bronze Processed At:", bronze_processed_at)
print("Raw Ingestion Date:", ingestion_date)

# COMMAND ----------

# Define source metadata for all nine datasets

source_config = {

    "customers": {
        "source_system": "AZURE_SQL",
        "source_format": "PARQUET"
    },

    "accounts": {
        "source_system": "AZURE_SQL",
        "source_format": "PARQUET"
    },

    "transactions": {
        "source_system": "AZURE_SQL",
        "source_format": "PARQUET"
    },

    "fee_configurations": {
        "source_system": "AZURE_SQL",
        "source_format": "PARQUET"
    },

    "settlements": {
        "source_system": "FILE",
        "source_format": "CSV"
    },

    "settlement_batches": {
        "source_system": "FILE",
        "source_format": "CSV"
    },

    "payment_events": {
        "source_system": "FILE",
        "source_format": "JSON"
    },

    "transaction_adjustments": {
        "source_system": "FILE",
        "source_format": "JSON"
    },

    "payment_providers": {
        "source_system": "REST_API",
        "source_format": "JSON"
    }
}

if set(source_config) != set(raw_datasets):
    raise ValueError("Source configuration does not match raw datasets")

print("Total configured datasets:", len(source_config))

# COMMAND ----------

# Reusable function to add Bronze metadata

def add_bronze_metadata(df, dataset_name):

    config = source_config[dataset_name]

    return (
        df.select(
            "*",
            F.col("_metadata.file_path")
             .alias("_source_file_path"),

            F.lit(config["source_system"])
             .alias("_source_system"),

            F.lit(config["source_format"])
             .alias("_source_format"),

            F.lit(dataset_name)
             .alias("_dataset_name"),

            F.lit(bronze_batch_id)
             .alias("_bronze_batch_id"),

            F.lit(bronze_processed_at)
             .alias("_bronze_processed_at")
        )
    )

# COMMAND ----------

# Apply Bronze metadata to all raw DataFrames

bronze_datasets = {}

for dataset_name, df in raw_datasets.items():

    bronze_datasets[dataset_name] = add_bronze_metadata(
        df,
        dataset_name
    )

    print(f"Metadata added successfully: {dataset_name}")

print("=" * 50)
print("Total Bronze DataFrames:", len(bronze_datasets))

# COMMAND ----------

# Preview Bronze metadata for transactions

display(
    bronze_datasets["transactions"]
    .select(
        "transaction_id",
        "ingestion_date",
        "run_id",
        "_source_system",
        "_source_format",
        "_dataset_name",
        "_source_file_path",
        "_bronze_batch_id",
        "_bronze_processed_at"
    )
    .limit(5)
)

# COMMAND ----------

# Validate source file and ingestion lineage

display(
    bronze_datasets["transactions"]
    .groupBy(
        "ingestion_date",
        "run_id",
        "_source_file_path",
        "_bronze_batch_id"
    )
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# Validate Bronze metadata across all datasets

metadata_columns = [
    "_source_system",
    "_source_format",
    "_dataset_name",
    "_source_file_path",
    "_bronze_batch_id",
    "_bronze_processed_at"
]

raw_counts = {
    row[0]: row[1]
    for row in validation_results
}

bronze_validation_results = []

for dataset_name, df in bronze_datasets.items():

    missing_columns = [
        col_name for col_name in metadata_columns
        if col_name not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{dataset_name} missing columns: {missing_columns}"
        )

    lineage_column = (
        "file_id" if "file_id" in df.columns else "run_id"
    )

    invalid_condition = F.lit(False)

    for col_name in metadata_columns + [
        "ingestion_date", lineage_column
    ]:
        invalid_condition = (
            invalid_condition |
            F.col(col_name).isNull() |
            (F.trim(F.col(col_name).cast("string")) == "")
        )

    invalid_condition = (
        invalid_condition |
        (F.col("_dataset_name") != dataset_name) |
        (F.col("_bronze_batch_id") != bronze_batch_id) |
        (F.col("ingestion_date").cast("string") != ingestion_date)
    )

    stats = df.agg(
        F.count("*").alias("total_records"),
        F.count(
            F.when(invalid_condition, 1)
        ).alias("invalid_metadata_records")
    ).first()

    raw_count = raw_counts[dataset_name]
    bronze_count = stats["total_records"]
    invalid_count = stats["invalid_metadata_records"]

    status = (
        "PASS"
        if raw_count == bronze_count and invalid_count == 0
        else "FAIL"
    )

    bronze_validation_results.append((
        dataset_name,
        raw_count,
        bronze_count,
        invalid_count,
        status
    ))

df_bronze_validation = spark.createDataFrame(
    bronze_validation_results,
    [
        "dataset_name",
        "raw_count",
        "bronze_count",
        "invalid_metadata_records",
        "validation_status"
    ]
)

display(
    df_bronze_validation.orderBy("dataset_name")
)

# COMMAND ----------

# Stop ingestion if Bronze validation fails

failed_bronze_datasets = [
    row[0]
    for row in bronze_validation_results
    if row[-1] == "FAIL"
]

if set(bronze_datasets) != set(raw_datasets):
    raise ValueError("Bronze dataset list mismatch")

if len(bronze_validation_results) != 9:
    raise ValueError("Expected 9 Bronze datasets")

if failed_bronze_datasets:
    raise ValueError(
        f"Bronze validation failed: {failed_bronze_datasets}"
    )

print("=" * 55)
print("BANKFLOW BRONZE METADATA VALIDATION")
print("=" * 55)
print("Total datasets validated:", len(bronze_validation_results))
print("Failed datasets:", len(failed_bronze_datasets))
print("Bronze Batch ID:", bronze_batch_id)
print("Validation status: PASSED")
print("Ready for Delta Lake ingestion")
print("=" * 55)

# COMMAND ----------

# Unity Catalog configuration

catalog_name = "dk_databricks_hub"

bronze_schema = "bankflow_bronze"
silver_schema = "bankflow_silver"
gold_schema = "bankflow_gold"

bronze_namespace = f"{catalog_name}.{bronze_schema}"

print("Catalog:", catalog_name)
print("Bronze Schema:", bronze_schema)
print("Bronze Namespace:", bronze_namespace)
print("Bronze Storage Path:", bronze_path)

# COMMAND ----------

# Create Bronze schema in Unity Catalog

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {bronze_namespace}
    COMMENT 'BankFlow Bronze layer containing source records with ingestion metadata'
""")

print("Bronze schema created or already available.")

# COMMAND ----------

# Verify available schemas in our catalog

display(
    spark.sql(f"""
        SHOW SCHEMAS IN {catalog_name}
    """)
)

# COMMAND ----------

# Check existing Bronze tables

display(
    spark.sql(f"""
        SHOW TABLES IN {bronze_namespace}
    """)
)

# COMMAND ----------

# Define Bronze transactions table and storage path

dataset_name = "transactions"

transactions_table = f"{bronze_namespace}.{dataset_name}"

transactions_path = f"{bronze_path}/{dataset_name}"

print("Delta Table:", transactions_table)
print("Storage Path:", transactions_path)

# COMMAND ----------

# Create external Delta table for transactions

df_bronze_transactions = bronze_datasets["transactions"]

if not spark.catalog.tableExists(transactions_table):

    (
        df_bronze_transactions.write
        .format("delta")
        .mode("error")
        .option("path", transactions_path)
        .saveAsTable(transactions_table)
    )

    print("Bronze transactions Delta table created successfully.")

else:

    print("Transactions table already exists. Skipping initial write.")

# COMMAND ----------

# Verify Delta table details

display(
    spark.sql(f"""
        DESCRIBE DETAIL {transactions_table}
    """).select(
        "format",
        "name",
        "location",
        "numFiles",
        "sizeInBytes",
        "createdAt"
    )
)

# COMMAND ----------

# Read permanently stored Bronze transactions

df_stored_transactions = spark.table(transactions_table)

display(
    df_stored_transactions.agg(
        F.count("*").alias("total_records"),
        F.count_distinct("transaction_id")
         .alias("unique_transactions"),
        F.count_distinct("run_id")
         .alias("adf_runs"),
        F.count_distinct("_bronze_batch_id")
         .alias("bronze_batches")
    )
)

# COMMAND ----------

# View Delta Lake transaction history

display(
    spark.sql(f"""
        DESCRIBE HISTORY {transactions_table}
    """).select(
        "version",
        "timestamp",
        "operation",
        "operationMetrics"
    )
)

# COMMAND ----------

# Identify source files already ingested into Bronze

df_processed_files = (
    spark.table(transactions_table)
    .select("_source_file_path")
    .distinct()
)

display(df_processed_files)

# COMMAND ----------

# Identify records from unprocessed source files

df_new_transactions = (
    bronze_datasets["transactions"]
    .join(
        df_processed_files,
        on="_source_file_path",
        how="left_anti"
    )
)

print(
    "New transaction records to ingest:",
    df_new_transactions.count()
)

# COMMAND ----------

# Validate file-level duplicate prevention

incoming_count = bronze_datasets["transactions"].count()

existing_count = spark.table(transactions_table).count()

new_count = df_new_transactions.count()

print("=" * 55)
print("BANKFLOW IDEMPOTENCY VALIDATION")
print("=" * 55)

print("Incoming records:", incoming_count)
print("Existing Bronze records:", existing_count)
print("New records to ingest:", new_count)
print("Records skipped:", incoming_count - new_count)

if new_count == 0 and existing_count == incoming_count:
    print("Duplicate prevention test: PASSED")
else:
    print("Review incoming and existing records")

print("=" * 55)

# COMMAND ----------

# Reusable file-level idempotent Bronze ingestion function

def ingest_bronze_dataset(dataset_name, df):

    table_name = f"{bronze_namespace}.{dataset_name}"
    table_path = f"{bronze_path}/{dataset_name}"

    incoming_count = df.count()

    # Validate source file paths
    invalid_paths = df.filter(
        F.col("_source_file_path").isNull() |
        (F.trim(F.col("_source_file_path")) == "")
    )

    if not invalid_paths.isEmpty():
        raise ValueError(
            f"Invalid source file path in {dataset_name}"
        )

    # Case 1: Initial ingestion
    if not spark.catalog.tableExists(table_name):

        (
            df.write
            .format("delta")
            .mode("error")
            .option("path", table_path)
            .saveAsTable(table_name)
        )

        inserted_count = incoming_count
        skipped_count = 0
        status = "CREATED"

    # Case 2: Incremental ingestion
    else:

        df_processed_files = (
            spark.table(table_name)
            .select("_source_file_path")
            .distinct()
        )

        df_new_records = df.join(
            df_processed_files,
            on="_source_file_path",
            how="left_anti"
        )

        inserted_count = df_new_records.count()
        skipped_count = incoming_count - inserted_count

        # Write only records from new files
        if inserted_count > 0:

            (
                df_new_records.write
                .format("delta")
                .mode("append")
                .saveAsTable(table_name)
            )

            status = "APPENDED"

        else:

            status = "SKIPPED"

    return (
        dataset_name,
        incoming_count,
        inserted_count,
        skipped_count,
        status
    )


# COMMAND ----------

# Test reusable ingestion function on transactions

transaction_result = ingest_bronze_dataset(
    "transactions",
    bronze_datasets["transactions"]
)

print("=" * 55)
print("BRONZE INGESTION TEST")
print("=" * 55)

print("Dataset:", transaction_result[0])
print("Incoming records:", transaction_result[1])
print("Inserted records:", transaction_result[2])
print("Skipped records:", transaction_result[3])
print("Status:", transaction_result[4])

print("=" * 55)

# COMMAND ----------

# Verify stored records and Delta version

stored_count = spark.table(transactions_table).count()

latest_version = spark.sql(f"""
    DESCRIBE HISTORY {transactions_table}
    LIMIT 1
""").first()["version"]

print("Stored records:", stored_count)
print("Latest Delta version:", latest_version)

if (
    stored_count == 1005
    and latest_version == 0
    and transaction_result[2] == 0
    and transaction_result[4] == "SKIPPED"
):
    print("Idempotent ingestion test: PASSED")

else:
    raise ValueError("Idempotent ingestion test failed")

# COMMAND ----------

# Execute Bronze ingestion for all nine datasets

bronze_ingestion_results = []

for dataset_name, df in bronze_datasets.items():

    print("=" * 60)
    print(f"Processing dataset: {dataset_name}")

    result = ingest_bronze_dataset(
        dataset_name,
        df
    )

    bronze_ingestion_results.append(result)

    print(f"Incoming records: {result[1]}")
    print(f"Inserted records: {result[2]}")
    print(f"Skipped records: {result[3]}")
    print(f"Status: {result[4]}")

print("=" * 60)
print("Bronze ingestion execution completed.")

# COMMAND ----------

# Create Bronze ingestion execution summary

df_bronze_ingestion_summary = spark.createDataFrame(
    bronze_ingestion_results,
    [
        "dataset_name",
        "incoming_records",
        "inserted_records",
        "skipped_records",
        "ingestion_status"
    ]
)

display(
    df_bronze_ingestion_summary.orderBy("dataset_name")
)

# COMMAND ----------

# Verify registered Bronze Delta tables

df_bronze_tables = spark.sql(f"""
    SHOW TABLES IN {bronze_namespace}
""").filter(
    F.col("isTemporary") == False
)

display(
    df_bronze_tables.orderBy("tableName")
)

registered_tables = {
    row["tableName"]
    for row in df_bronze_tables.collect()
}

missing_tables = set(bronze_datasets) - registered_tables

if missing_tables:
    raise ValueError(f"Missing Bronze tables: {missing_tables}")

print("All nine Bronze tables are registered successfully.")

# COMMAND ----------

# Bronze ingestion execution statistics

total_incoming = sum(
    row[1] for row in bronze_ingestion_results
)

total_inserted = sum(
    row[2] for row in bronze_ingestion_results
)

total_skipped = sum(
    row[3] for row in bronze_ingestion_results
)

tables_created = sum(
    row[4] == "CREATED"
    for row in bronze_ingestion_results
)

tables_appended = sum(
    row[4] == "APPENDED"
    for row in bronze_ingestion_results
)

tables_skipped = sum(
    row[4] == "SKIPPED"
    for row in bronze_ingestion_results
)

if len(bronze_ingestion_results) != 9:
    raise ValueError("Incomplete Bronze ingestion")

if total_incoming != total_inserted + total_skipped:
    raise ValueError("Ingestion record count mismatch")

print("=" * 60)
print("BANKFLOW BRONZE INGESTION SUMMARY")
print("=" * 60)

print("Bronze Batch ID:", bronze_batch_id)
print("Ingestion Date:", ingestion_date)

print("-" * 60)

print("Total datasets:", len(bronze_ingestion_results))
print("Tables created:", tables_created)
print("Tables appended:", tables_appended)
print("Tables skipped:", tables_skipped)

print("-" * 60)

print("Total incoming records:", total_incoming)
print("Total inserted records:", total_inserted)
print("Total skipped records:", total_skipped)

print("=" * 60)
print("BRONZE INGESTION EXECUTION COMPLETED")
print("=" * 60)

# COMMAND ----------

# Reconcile Raw records against persisted Bronze Delta tables

bronze_reconciliation_results = []

for dataset_name in bronze_datasets:

    table_name = f"{bronze_namespace}.{dataset_name}"

    raw_count = raw_counts[dataset_name]

    stored_count = (
        spark.table(table_name)
        .filter(F.col("ingestion_date") == ingestion_date)
        .count()
    )

    difference = raw_count - stored_count

    status = "PASS" if difference == 0 else "FAIL"

    bronze_reconciliation_results.append((
        dataset_name,
        raw_count,
        stored_count,
        difference,
        status
    ))

df_bronze_reconciliation = spark.createDataFrame(
    bronze_reconciliation_results,
    [
        "dataset_name",
        "raw_records",
        "stored_bronze_records",
        "difference",
        "validation_status"
    ]
)

display(
    df_bronze_reconciliation.orderBy("dataset_name")
)

# COMMAND ----------

# Validate physical Delta table properties

delta_validation_results = []

bronze_versions_before = {}

for dataset_name in bronze_datasets:

    table_name = f"{bronze_namespace}.{dataset_name}"

    expected_path = f"{bronze_path}/{dataset_name}"

    details = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()

    history = spark.sql(
        f"DESCRIBE HISTORY {table_name} LIMIT 1"
    ).first()

    table_format = details["format"]
    actual_path = details["location"]
    number_of_files = details["numFiles"]
    size_bytes = details["sizeInBytes"]
    current_version = history["version"]

    bronze_versions_before[dataset_name] = current_version

    stored_columns = spark.table(table_name).columns

    metadata_present = all(
        column in stored_columns
        for column in metadata_columns
    )

    location_valid = (
        actual_path.rstrip("/") == expected_path.rstrip("/")
    )

    status = (
        "PASS"
        if table_format == "delta"
        and number_of_files > 0
        and metadata_present
        and location_valid
        else "FAIL"
    )

    delta_validation_results.append((
        dataset_name,
        table_format,
        number_of_files,
        size_bytes,
        current_version,
        metadata_present,
        location_valid,
        status
    ))

df_delta_validation = spark.createDataFrame(
    delta_validation_results,
    [
        "dataset_name",
        "format",
        "num_files",
        "size_bytes",
        "delta_version",
        "metadata_present",
        "location_valid",
        "validation_status"
    ]
)

display(
    df_delta_validation.orderBy("dataset_name")
)

# COMMAND ----------

# Final Bronze storage validation gate

failed_reconciliation = [
    row[0]
    for row in bronze_reconciliation_results
    if row[-1] == "FAIL"
]

failed_delta_tables = [
    row[0]
    for row in delta_validation_results
    if row[-1] == "FAIL"
]

total_raw_records = sum(
    row[1] for row in bronze_reconciliation_results
)

total_stored_records = sum(
    row[2] for row in bronze_reconciliation_results
)

if (
    len(bronze_reconciliation_results) != 9
    or len(delta_validation_results) != 9
):
    raise ValueError("Expected nine Bronze tables")

if failed_reconciliation:
    raise ValueError(
        f"Record count mismatch: {failed_reconciliation}"
    )

if failed_delta_tables:
    raise ValueError(
        f"Delta table validation failed: {failed_delta_tables}"
    )

print("=" * 60)
print("BANKFLOW BRONZE STORAGE VALIDATION")
print("=" * 60)

print("Total datasets validated:", len(delta_validation_results))
print("Total Raw records:", total_raw_records)
print("Total stored Bronze records:", total_stored_records)
print("Record difference:", total_raw_records - total_stored_records)

print("-" * 60)

print("Record count reconciliation: PASSED")
print("Delta format validation: PASSED")
print("Metadata column validation: PASSED")
print("Storage location validation: PASSED")

print("=" * 60)
print("READY FOR FULL IDEMPOTENCY TEST")
print("=" * 60)

# COMMAND ----------

