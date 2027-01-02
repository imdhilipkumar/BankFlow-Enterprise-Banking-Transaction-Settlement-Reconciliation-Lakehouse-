# Databricks notebook source
# MAGIC %md
# MAGIC # BankFlow 11.7.1 · Gold transaction impact
# MAGIC Read-only inspection for INCREMENTAL_001 before the first Gold update. Run cells in order. This checks the direct transaction impact of new transactions, events, settlements and adjustments. It does not recalculate statuses or publish Gold tables.

# COMMAND ----------

from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")
silver = "dk_databricks_hub.bankflow_silver"
gold = "dk_databricks_hub.bankflow_gold"
batch_id = "bankflow-2026-12-30-INCREMENTAL_001"
silver_attempt = "a3921065-1217-455c-8b0a-57d0fa37944a"
ingestion_date = "2026-12-30"
reconciliation_as_of = "2026-12-30T00:00:00Z"
gold_scope_passed = False

def verify(ok, label):
    if not ok:
        raise RuntimeError(label)
    print("PASS", label)

audit = spark.table("dk_databricks_hub.bankflow_audit.pipeline_execution_log").filter(
    (F.col("batch_id") == batch_id) & (F.col("attempt_id") == silver_attempt) &
    (F.upper("layer_name") == "SILVER"))
names = {"customers","accounts","transactions","payment_events","settlements",
         "settlement_batches","transaction_adjustments","customer_history"}
logs = audit.select("dataset_name","execution_status").collect()
verify(len(logs)==8 and {r.dataset_name for r in logs if r.execution_status=="SUCCESS"}==names,
       "Eight successful Silver audits including customer history")

def delivery(name):
    return spark.table(f"{silver}.{name}").filter(
        (F.col("_silver_batch_id")==silver_attempt) &
        (F.col("ingestion_date")==F.lit(ingestion_date).cast("date")))

transactions = delivery("transactions")
events = delivery("payment_events")
settlements = delivery("settlements")
adjustments = delivery("transaction_adjustments")
gold_fact = spark.table(f"{gold}.fact_transaction_reconciliation")
print(batch_id, " | Cutoff", reconciliation_as_of)

# COMMAND ----------

gold_scope_passed = False
expected_new = {f"TXN{i:08d}" for i in range(1001,1011)}
tx = transactions.select("transaction_id","amount_minor","currency").collect()
verify(len(tx)==10 and {r.transaction_id for r in tx}==expected_new and
       all(r.currency=="INR" and r.amount_minor and r.amount_minor>0 for r in tx) and
       sum(r.amount_minor for r in tx)==1700000, "10 new transactions totalling INR 17,000.00")
event_counts = events.groupBy("transaction_id").count().collect()
verify({r.transaction_id:r["count"] for r in event_counts}=={k:3 for k in expected_new},
       "Three events per new transaction")
verify([tuple(r) for r in settlements.select("settlement_id","resolved_transaction_id","status","net_minor").collect()]
       ==[("STL0000000897","TXN00000406","CONFIRMED",520841)], "Historical settlement reference")
verify([tuple(r) for r in adjustments.select("adjustment_id","original_transaction_id","status","amount_minor").collect()]
       ==[("ADJ0000000044","TXN00000249","COMPLETED",33569)], "Historical refund reference")

def impact(df, field, reason):
    return df.select(F.col(field).alias("transaction_id"),F.lit(reason).alias("reason"))

affected_transactions = (impact(transactions,"transaction_id","New transaction")
    .unionByName(impact(events,"transaction_id","Payment events"))
    .unionByName(impact(settlements,"resolved_transaction_id","Confirmed settlement"))
    .unionByName(impact(adjustments,"original_transaction_id","Completed refund"))
    .groupBy("transaction_id").agg(F.sort_array(F.collect_set("reason")).alias("reasons")))

# COMMAND ----------

gold_scope_passed = False
baseline = gold_fact.selectExpr("count(*) AS n","count(distinct transaction_id) AS ids",
                                "sum(amount_minor) AS amount").first()
verify(tuple(baseline)==(1000,1000,5091908750), "Gold baseline of 1,000 transactions and INR 50,919,087.50")
gold_scope = affected_transactions.join(
    gold_fact.select("transaction_id", F.col("reconciliation_status").alias("prior_status"),
                     "expected_net_minor","actual_net_minor","pending_adjustment_minor",
                     F.lit(True).alias("in_gold")), "transaction_id", "left"
).withColumn("planned_action", F.when(F.col("in_gold"),"RECALCULATE").otherwise("INSERT"))
display(gold_scope.drop("in_gold").orderBy("transaction_id"))
rows = gold_scope.collect()
new_ids = {r.transaction_id for r in rows if not r.in_gold}
prior = {r.transaction_id:r for r in rows if r.in_gold}
verify(len(rows)==12 and new_ids==expected_new and set(prior)=={"TXN00000406","TXN00000249"},
       "Exact scope of 10 new and 2 historical transactions")
s, a = prior["TXN00000406"], prior["TXN00000249"]
verify(s.prior_status=="MISSING_SETTLEMENT" and s.expected_net_minor==520841 and s.actual_net_minor==0,
       "Gold still shows the missing settlement")
verify(a.prior_status=="MATCHED" and a.pending_adjustment_minor==33569,
       "Gold still shows the pending refund")
gold_scope_passed = True
print("GOLD TRANSACTION SCOPE VERIFIED | 10 inserts | 2 recalculations | No table writes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11.7.2 — Gold Incremental Dimension Change Preparation
# MAGIC
# MAGIC ### Objectives
# MAGIC
# MAGIC - Prepare customer dimension changes from Silver SCD Type 2 history.
# MAGIC - Prepare account dimension changes from Silver accounts.
# MAGIC - Preserve existing surrogate key generation rules.
# MAGIC - Identify new and changed dimension records.
# MAGIC - Verify preservation of existing dimension keys.
# MAGIC - Inspect historical customer version dependencies.
# MAGIC - Identify additional transactions affected by settlement deadlines.
# MAGIC - Prepare dimension change plans before controlled Delta MERGE.
# MAGIC
# MAGIC ### Expected Dimension Changes
# MAGIC
# MAGIC - Customer dimension inserts: 3
# MAGIC - Customer dimension updates: 1
# MAGIC - Account dimension inserts: 3
# MAGIC - Projected customer dimension records: 103
# MAGIC - Projected account dimension records: 153
# MAGIC
# MAGIC Execution mode: READ ONLY

# COMMAND ----------

# Cell 6 | Read-only. Run after the successful scope check in Cell 4.
from pyspark.sql import functions as F

gold_dimension_preview_passed = False
if not globals().get("gold_scope_passed"):
    raise RuntimeError("Run Cells 2–4 in this session first.")
verify(spark.conf.get("spark.sql.session.timeZone") == "UTC", "UTC session")

# Same dimension projections as the original Gold notebook, Cells 50 and 51.
customer_candidate = spark.table(f"{silver}.customer_history").select(
    "customer_sk", "customer_id", F.col("name").alias("customer_name"), "city",
    "kyc_status", "customer_status", "valid_from", "valid_to", "is_current")
account_candidate = spark.table(f"{silver}.accounts").select(
    F.when(F.trim("account_id") != "",
           F.sha2(F.concat_ws("|", F.lit("ACCOUNT"), F.col("account_id")), 256)).alias("account_sk"),
    "account_id", "customer_id", "account_type", "currency", "account_status",
    (F.col("account_status") == "ACTIVE").alias("is_active_account"), "opened_at",
    F.to_date(F.from_utc_timestamp("opened_at", "Asia/Kolkata")).alias("account_open_date"),
    "updated_at")

def dimension_diff(table, candidate, key, business_key, expected_rows, expected_actions):
    saved = spark.table(f"{gold}.{table}")
    verify(dict(saved.dtypes) == dict(candidate.dtypes), f"{table} column names and types")
    def counts(frame):
        return tuple(frame.selectExpr("count(*)", f"count(distinct {key})").first())
    before, after = expected_rows
    verify(counts(saved)==(before,before) and counts(candidate)==(after,after),
           f"{table} row counts and unique non-null keys")
    verify(not saved.join(candidate, key, "left_anti").take(1), f"{table} retains all prior keys")
    changed = candidate.exceptAll(saved.select(*candidate.columns))
    plan = changed.join(saved.select(key).withColumn("_exists",F.lit(True)),key,"left").withColumn(
        "_action", F.when(F.col("_exists"), "UPDATE").otherwise("INSERT")).drop("_exists")
    display(plan.select(business_key, "_action", key, *(
        ["city","valid_from","valid_to","is_current"] if table == "dim_customer"
        else ["customer_id","account_open_date"])).orderBy(business_key,"_action"))
    actual = sorted(tuple(r) for r in plan.select(business_key,"_action").collect())
    verify(actual == sorted(expected_actions), f"{table} exact change set {before} to {after}")
    return plan

customer_plan = dimension_diff("dim_customer",customer_candidate,"customer_sk","customer_id",
    (100,103),[("CUST00004","UPDATE"),("CUST00004","INSERT"),
               ("CUST00101","INSERT"),("CUST00102","INSERT")])
account_plan = dimension_diff("dim_account",account_candidate,"account_sk","account_id",
    (150,153),[(x,"INSERT") for x in ("ACC00151","ACC00152","ACC00153")])

# Deadline equality is still within SLA. Identify older rows outside the direct delivery.
cutoff = F.to_timestamp(F.lit(reconciliation_as_of))
extra_deadlines = (gold_fact.filter(
    F.col("is_settlement_eligible") & (F.col("confirmed_settlement_count")==0) &
    (F.col("settlement_deadline_utc") >= F.col("reconciliation_as_of_utc")) &
    (F.col("settlement_deadline_utc") < cutoff))
    .join(affected_transactions.select("transaction_id"),"transaction_id","left_anti")
    .select("transaction_id","reconciliation_status","settlement_deadline_utc"))
display(extra_deadlines)
verify(not extra_deadlines.take(1), "No additional transactions crossed their settlement deadline")

# Compare the old fact key with the version applicable at transaction initiation.
changed_ids = customer_plan.select(F.col("customer_id").alias("source_customer_id")).distinct()
prior_tx = gold_fact.join(changed_ids,"source_customer_id","inner").alias("t")
hist = customer_candidate.alias("h")
lookup = prior_tx.join(hist,
    (F.col("t.source_customer_id")==F.col("h.customer_id")) &
    (F.col("t.initiated_at")>=F.col("h.valid_from")) &
    (F.col("h.valid_to").isNull() | (F.col("t.initiated_at")<F.col("h.valid_to"))),"inner")
rekeys = lookup.filter(~F.col("t.customer_sk").eqNullSafe(F.col("h.customer_sk"))).select(
    "t.transaction_id","t.source_customer_id","t.initiated_at").join(
    affected_transactions.select("transaction_id"),"transaction_id","left_anti")
display(rekeys)
verify(not rekeys.take(1), "No additional existing facts require a different matched customer version")
gold_dimension_preview_passed = True
print("GOLD DIMENSION PREVIEW PASSED | 3 customer inserts, 1 expiry | 3 account inserts | NO WRITES")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 11.7.3 — Controlled Gold Dimension Delta MERGE
# MAGIC
# MAGIC ### Objectives
# MAGIC
# MAGIC - Persist approved Gold customer dimension changes.
# MAGIC - Synchronize Silver SCD Type 2 customer history.
# MAGIC - Insert newly created account dimension records.
# MAGIC - Preserve existing surrogate keys.
# MAGIC - Prevent duplicate dimension ingestion.
# MAGIC - Integrate reusable audit logging functions.
# MAGIC - Verify Delta MERGE operation metrics.
# MAGIC - Reconcile persisted dimension records against Silver.
# MAGIC
# MAGIC ### Expected Operations
# MAGIC
# MAGIC Customer Dimension:
# MAGIC - Existing records: 100
# MAGIC - Inserts: 3
# MAGIC - Updates: 1
# MAGIC - Expected final records: 103
# MAGIC
# MAGIC Account Dimension:
# MAGIC - Existing records: 150
# MAGIC - Inserts: 3
# MAGIC - Updates: 0
# MAGIC - Expected final records: 153
# MAGIC
# MAGIC Execution mode: APPLY

# COMMAND ----------

# MAGIC %run ../05_utilities/03_audit_functions

# COMMAND ----------

# Cell 9 | APPLY once after Cells 2–6 and the audit utility in Cell 8.
# Each dimension commits separately. Keep other writers stopped during this run.
from uuid import uuid4
from pyspark.sql import functions as F

gold_dimensions_passed = False
verify(globals().get("gold_dimension_preview_passed") is True and gold_scope_passed,
       "Cell 6 preview passed")
verify((gold, silver, batch_id, ingestion_date, audit_table_fqn) == (
    "dk_databricks_hub.bankflow_gold", "dk_databricks_hub.bankflow_silver",
    "bankflow-2026-12-30-INCREMENTAL_001", "2026-12-30",
    "dk_databricks_hub.bankflow_audit.pipeline_execution_log"), "Batch and targets")
verify(callable(start_audit_log) and callable(finish_audit_log), "Audit functions loaded")
verify(spark.conf.get("spark.sql.session.timeZone") == "UTC", "UTC session")
gold_pipeline = "bankflow_gold_incremental_reconciliation"
gold_attempt = str(uuid4())
print("Batch", batch_id, "| Gold attempt", gold_attempt, flush=True)

def gd_version(table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]

def gd_audits():
    return spark.table(audit_table_fqn).filter(
        (F.col("batch_id") == batch_id) & (F.upper("layer_name") == "GOLD") &
        F.col("dataset_name").isin("dim_customer","dim_account"))

def gd_equal(left, right):
    other = right.select(*left.columns)
    return not left.exceptAll(other).take(1) and not other.exceptAll(left).take(1)

def gd_baseline(name):
    if gd_version(f"{gold}.{name}") != 0:
        raise RuntimeError(f"{name} has changed since baseline. Inspect before retry.")
    if gd_version(f"{silver}.customer_history") != 3 or gd_version(f"{silver}.accounts") != 2:
        raise RuntimeError("Silver changed since the accepted preview.")

verify(not gd_audits().take(1), "No existing dimension audits for this batch")
gd_specs = [
    ("dim_customer", customer_candidate, customer_plan, "customer_sk", 103, 3, 1),
    ("dim_account", account_candidate, account_plan, "account_sk", 153, 3, 0)]
gd_stages = {}
# Freeze only the seven approved changes. Never use a live target-dependent
# difference as the source of a MERGE. Recheck its contents before any writes.
for name, candidate, plan, sk, total, ins, upd in gd_specs:
    gd_baseline(name)
    records = plan.limit(ins + upd + 1).collect()
    verify(len(records) == ins + upd and len({r[sk] for r in records if r[sk]}) == len(records),
           f"{name} staged count and keys")
    stage = spark.createDataFrame(records, schema=plan.schema)
    saved = spark.table(f"{gold}.{name}").select(*candidate.columns)
    verify(gd_equal(stage.select(*candidate.columns), candidate.exceptAll(saved)),
           f"{name} staged values match Silver changes")
    if name == "dim_customer":
        expected = sorted([("CUST00004","Chennai","UPDATE",False),
                           ("CUST00004","Bengaluru","INSERT",True),
                           ("CUST00101","Chennai","INSERT",True),
                           ("CUST00102","Hyderabad","INSERT",True)])
        verify(sorted((r.customer_id,r.city,r["_action"],r.is_current) for r in records)==expected,
               "Exact customer actions")
        prior = saved.filter("customer_id='CUST00004' AND city='Chennai' AND is_current AND valid_to IS NULL")
        expiry = stage.filter("_action='UPDATE'")
        preserved = [c for c in candidate.columns if c not in ("valid_to","is_current")]
        verify(gd_equal(prior.select(*preserved),expiry.select(*preserved)) and
               expiry.filter("valid_to = TIMESTAMP '2026-12-29 03:30:00'").count()==1,
               "Only the prior Chennai version closes")
    else:
        verify(sorted((r.account_id,r.customer_id,r["_action"]) for r in records)==[
            ("ACC00151","CUST00101","INSERT"),("ACC00152","CUST00101","INSERT"),
            ("ACC00153","CUST00102","INSERT")], "Exact account actions")
    verify(not stage.filter("_action='INSERT'").join(saved,sk,"inner").take(1),
           f"{name} new keys absent")
    view = f"bf_stage_{name}"
    stage.createOrReplaceTempView(view)
    gd_stages[name] = view

gold_dimension_preview_passed = False
for name, candidate, plan, sk, total, ins, upd in gd_specs:
    gd_baseline(name)
    table = f"{gold}.{name}"
    columns = ", ".join(f"`{c}`" for c in candidate.columns)
    values = ", ".join(f"s.`{c}`" for c in candidate.columns)
    matched = """
        WHEN MATCHED AND s._action='UPDATE' AND t.is_current AND t.valid_to IS NULL
          AND t.customer_id = 'CUST00004' AND t.valid_from < s.valid_to
        THEN UPDATE SET valid_to=s.valid_to, is_current=false
    """ if name == "dim_customer" else ""
    audit_key = start_audit_log(batch_id, gold_attempt, gold_pipeline, "GOLD", name, ingestion_date)
    try:
        gd_baseline(name)
        result = spark.sql(f"""
            MERGE INTO {table} AS t USING {gd_stages[name]} AS s
            ON t.{sk}=s.{sk}
            {matched}
            WHEN NOT MATCHED AND s._action='INSERT'
            THEN INSERT ({columns}) VALUES ({values})
        """).first()
        actual = (int(result["num_inserted_rows"]), int(result["num_updated_rows"]))
        verify(actual == (ins,upd), f"{name} MERGE metrics")
        persisted = spark.table(table)
        verify(gd_version(table)==1 and persisted.count()==total and gd_equal(candidate,persisted),
               f"{name} persisted rows match the complete candidate")
    except Exception:
        finish_audit_log(audit_key, "FAILED", error_message=(
            "Dimension MERGE or verification failed. Inspect Delta history before retry."))
        raise
    finish_audit_log(audit_key, "SUCCESS", source_count=ins+upd, inserted_count=actual[0],
                     updated_count=actual[1], rejected_count=0)
    print(name, "| inserted", actual[0], "| updated", actual[1], "| total", total)
audit_result = gd_audits().select("dataset_name","attempt_id","pipeline_name","execution_status",
                                  "source_count","inserted_count","updated_count","rejected_count")
display(audit_result)
verify(sorted(tuple(r) for r in audit_result.collect())==sorted(
    (n,gold_attempt,gold_pipeline,"SUCCESS",i+u,i,u,0) for n,_,_,_,_,i,u in gd_specs),
    "Both Gold dimension audit records reconciled")
gold_dimensions_passed = True
print("GOLD DIMENSIONS VERIFIED | 6 inserts | 1 expiry | 2 successful audits")
print("Gold attempt",gold_attempt,"| Ready for transaction recalculation")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 11.7.4 — Incremental Transaction Reconciliation
# MAGIC
# MAGIC ### Objectives
# MAGIC
# MAGIC - Recalculate the twelve affected transactions.
# MAGIC - Retrieve complete Silver transaction and payment event history.
# MAGIC - Determine terminal payment status and settlement eligibility.
# MAGIC - Apply historical fee configuration rules.
# MAGIC - Calculate expected gross, fee and net settlement amounts.
# MAGIC - Calculate provider-specific settlement deadlines.
# MAGIC - Reconcile confirmed settlement records.
# MAGIC - Evaluate historical refund adjustments.
# MAGIC - Calculate financial variances.
# MAGIC - Classify reconciliation and settlement SLA statuses.
# MAGIC - Generate exception indicators.
# MAGIC - Preserve existing financial reconciliation rule version 1.0.
# MAGIC
# MAGIC ### Processing Scope
# MAGIC
# MAGIC - New transactions: 10
# MAGIC - Historical transactions: 2
# MAGIC - Total affected transactions: 12
# MAGIC - Incremental transaction amount: INR 17,000.00
# MAGIC - Reconciliation cutoff: 2026-12-30T00:00:00Z
# MAGIC
# MAGIC Execution mode: READ ONLY

# COMMAND ----------

# Cell 11 | Read-only transaction preview. Adapted from the original BankFlow Gold notebook.
from pyspark.sql import functions as F
from pyspark.sql.window import Window

gold_recalculation_ready = False
if not globals().get("gold_dimensions_passed"):
    raise RuntimeError("Use the session with successful dimension audits. Do not repeat the MERGE.")
verify(reconciliation_as_of == "2026-12-30T00:00:00Z" and spark.conf.get("spark.sql.session.timeZone")=="UTC", "Cutoff and timezone")
scope_ids = affected_transactions.select("transaction_id").distinct()
wanted_ids = {"TXN00000249","TXN00000406"} | {f"TXN{i:08d}" for i in range(1001,1011)}
verify({r.transaction_id for r in scope_ids.collect()}==wanted_ids, "Exact 12 transaction IDs")
def scoped_silver(name, key):
    return spark.table(f"{silver}.{name}").join(scope_ids.withColumnRenamed("transaction_id",key), key,"left_semi")
gold_sources = {
    "transactions": scoped_silver("transactions","transaction_id"),
    "payment_events": scoped_silver("payment_events","transaction_id"),
    "settlements": scoped_silver("settlements","resolved_transaction_id"),
    "transaction_adjustments": scoped_silver("transaction_adjustments","original_transaction_id"),
    "fee_configurations": spark.table(f"{silver}.fee_configurations"),
    "payment_providers": spark.table(f"{silver}.payment_providers")
}

# Day 8 | Step 8.2
def eligibility_count(condition):
    return F.count(F.when(condition, 1))

# Day 8 | Step 8.2
df_gold_transactions = gold_sources["transactions"]
df_gold_payment_events = gold_sources["payment_events"]

# Cell 5 - Build one payment lifecycle per transaction
df_payment_lifecycle = (
    df_gold_payment_events

    .groupBy("transaction_id")

    .agg(
        F.count("*").alias("event_count"),

        F.countDistinct("event_sequence")
        .alias("unique_event_sequences"),

        F.max(
            F.when(
                (F.col("event_sequence") == 1)
                & (F.col("event_type") == "INITIATED"),
                F.col("event_time")
            )
        ).alias("payment_initiated_at"),

        F.max(
            F.when(
                (F.col("event_sequence") == 2)
                & (F.col("event_type") == "PROCESSING"),
                F.col("event_time")
            )
        ).alias("payment_processing_at"),

        F.max(
            F.when(
                (F.col("event_sequence") == 3)
                & F.col("event_type").isin("SUCCESS", "FAILED"),
                F.col("event_time")
            )
        ).alias("payment_completed_at"),

        F.max(
            F.when(
                F.col("event_sequence") == 3,
                F.col("event_type")
            )
        ).alias("payment_status"),

        F.count(
            F.when(
                F.col("event_type") == "SUCCESS", 1
            )
        ).alias("success_event_count"),

        F.count(
            F.when(
                F.col("event_type") == "FAILED", 1
            )
        ).alias("failed_event_count")
    )

    .withColumn(
        "is_valid_lifecycle",

        F.coalesce(
            (F.col("event_count") == 3)
            & (F.col("unique_event_sequences") == 3)

            & (
                F.col("success_event_count")
                + F.col("failed_event_count") == 1
            )

            & F.col("payment_status").isin("SUCCESS", "FAILED")

            & (
                F.col("payment_initiated_at")
                < F.col("payment_processing_at")
            )

            & (
                F.col("payment_processing_at")
                < F.col("payment_completed_at")
            ),

            F.lit(False)
        )
    )
)

# Cell 6 - Determine transaction settlement eligibility
df_transaction_eligibility = (
    df_gold_transactions

    .select(
        "transaction_id",
        "source_account_id",
        "destination_account_id",
        "provider_id",
        "provider_payment_ref",
        "amount_minor",
        "currency",
        "payment_channel",
        "initiated_at",
        "source_system",
        "updated_at",
        "requires_business_review",
        "business_review_reason"
    )

    .join(
        df_payment_lifecycle,
        on="transaction_id",
        how="left"
    )

    .withColumn(
        "eligibility_reason",

        F.when(
            F.col("event_count").isNull(),
            "MISSING_PAYMENT_EVENTS"
        )

        .when(
            ~F.col("is_valid_lifecycle"),
            "INVALID_PAYMENT_LIFECYCLE"
        )

        .when(
            F.col("requires_business_review").isNull(),
            "MISSING_REVIEW_FLAG"
        )

        .when(
            F.col("requires_business_review"),
            "TRANSACTION_BUSINESS_REVIEW"
        )

        .when(
            F.col("payment_status") == "SUCCESS",
            "SUCCESSFUL_PAYMENT"
        )

        .when(
            F.col("payment_status") == "FAILED",
            "FAILED_PAYMENT"
        )

        .otherwise("UNKNOWN_PAYMENT_STATUS")
    )

    .withColumn(
        "settlement_eligibility",

        F.when(
            F.col("eligibility_reason") == "SUCCESSFUL_PAYMENT",
            "ELIGIBLE"
        )

        .when(
            F.col("eligibility_reason") == "FAILED_PAYMENT",
            "NOT_ELIGIBLE"
        )

        .otherwise("REVIEW_REQUIRED")
    )

    .withColumn(
        "is_settlement_eligible",
        F.col("settlement_eligibility") == "ELIGIBLE"
    )
)

# Day 8 | Step 8.3
df_gold_fee_rules = (
    gold_sources["fee_configurations"]
    .select(
        "fee_config_id",
        "provider_id",
        "channel",
        "currency",
        "fee_type",
        "rate_bps",
        "fixed_fee_minor",
        "min_fee_minor",
        "max_fee_minor",
        "effective_from",
        "effective_to"
    )
)

# Cell 9 - Historical fee rule temporal join
txn = df_transaction_eligibility.alias("t")
fee = F.broadcast(df_gold_fee_rules).alias("f")
fee_join_condition = (
    F.col("t.is_settlement_eligible")

    & (F.col("t.provider_id") == F.col("f.provider_id"))

    & (F.col("t.payment_channel") == F.col("f.channel"))

    & (F.col("t.currency") == F.col("f.currency"))

    & (
        F.col("t.payment_completed_at")
        >= F.col("f.effective_from")
    )

    & (
        F.col("f.effective_to").isNull()

        | (
            F.col("t.payment_completed_at")
            < F.col("f.effective_to")
        )
    )
)
df_fee_candidates = (
    txn.join(
        fee,
        on=fee_join_condition,
        how="left"
    )
    .select(
        "t.*",
        F.col("f.fee_config_id"),
        F.col("f.fee_type"),
        F.col("f.rate_bps"),
        F.col("f.fixed_fee_minor"),
        F.col("f.min_fee_minor"),
        F.col("f.max_fee_minor"),
        F.col("f.effective_from"),
        F.col("f.effective_to")
    )
)

# Cell 10 - Classify historical fee rule matches
fee_window = Window.partitionBy("transaction_id")
fee_selection_window = fee_window.orderBy(
    F.col("fee_config_id").asc_nulls_last()
)
df_fee_match_analysis = (
    df_fee_candidates

    .withColumn(
        "fee_match_count",
        F.count("fee_config_id").over(fee_window)
    )

    .withColumn(
        "fee_match_status",

        F.when(
            F.col("settlement_eligibility") == "REVIEW_REQUIRED",
            "REVIEW_REQUIRED"
        )

        .when(
            ~F.col("is_settlement_eligible"),
            "NOT_APPLICABLE"
        )

        .when(
            F.col("fee_match_count") == 0,
            "MISSING_FEE_RULE"
        )

        .when(
            F.col("fee_match_count") > 1,
            "MULTIPLE_FEE_RULES"
        )

        .otherwise("MATCHED")
    )

    .withColumn(
        "_fee_row_number",
        F.row_number().over(fee_selection_window)
    )
)
df_fee_exceptions = (
    df_fee_match_analysis
    .filter(
        F.col("fee_match_status").isin(
            "MISSING_FEE_RULE",
            "MULTIPLE_FEE_RULES",
            "REVIEW_REQUIRED"
        )
    )
    .drop("_fee_row_number")
)
fee_attributes = [
    "fee_config_id",
    "fee_type",
    "rate_bps",
    "fixed_fee_minor",
    "min_fee_minor",
    "max_fee_minor",
    "effective_from",
    "effective_to"
]
df_transaction_fee_rules = (
    df_fee_match_analysis

    .filter(F.col("_fee_row_number") == 1)

    .drop("_fee_row_number")

    .withColumns({
        column: F.when(
            F.col("fee_match_status") == "MATCHED",
            F.col(column)
        )
        for column in fee_attributes
    })
)

# Day 8 | Step 8.4
from pyspark.sql import Column
def calculate_processing_fee(
    amount_minor: Column,
    fee_type: Column,
    rate_bps: Column,
    fixed_fee_minor: Column,
    min_fee_minor: Column,
    max_fee_minor: Column
) -> Column:

    amount_value = amount_minor.cast("decimal(19,0)")
    rate_value = rate_bps.cast("decimal(10,0)")
    fixed_value = fixed_fee_minor.cast("decimal(19,0)")

    minimum = min_fee_minor.cast("decimal(19,0)")
    maximum = max_fee_minor.cast("decimal(19,0)")

    # Calculate the percentage component
    percentage_fee = (
        amount_value
        * rate_value
        * F.lit("0.0001").cast("decimal(5,4)")
    )

    # Apply the configured fee method
    base_fee = (
        F.when(
            fee_type == "PERCENTAGE",
            percentage_fee
        )
        .when(
            fee_type == "FIXED",
            fixed_value
        )
        .when(
            fee_type == "COMBINED",
            percentage_fee + fixed_value
        )
    )

    # Apply minimum fee protection
    fee_after_minimum = (
        F.when(
            minimum.isNotNull() & (base_fee < minimum),
            minimum
        )
        .otherwise(base_fee)
    )

    # Apply maximum fee protection
    fee_after_maximum = (
        F.when(
            maximum.isNotNull() & (fee_after_minimum > maximum),
            maximum
        )
        .otherwise(fee_after_minimum)
    )

    # Round to the nearest minor currency unit
    return F.round(fee_after_maximum, 0).cast("long")

# Cell 14 - Calculate expected financial settlement amounts
matched_payment = F.col("fee_match_status") == "MATCHED"
excluded_payment = (
    F.col("fee_match_status") == "NOT_APPLICABLE"
)
zero_amount = F.lit(0).cast("long")
calculated_fee = calculate_processing_fee(
    F.col("amount_minor"),
    F.col("fee_type"),
    F.col("rate_bps"),
    F.col("fixed_fee_minor"),
    F.col("min_fee_minor"),
    F.col("max_fee_minor")
)
df_expected_settlements = (
    df_transaction_fee_rules

    .withColumn(
        "expected_gross_minor",
        F.when(
            matched_payment,
            F.col("amount_minor")
        )
        .when(
            excluded_payment,
            zero_amount
        )
    )

    .withColumn(
        "expected_fee_minor",
        F.when(
            matched_payment,
            calculated_fee
        )
        .when(
            excluded_payment,
            zero_amount
        )
    )

    .withColumn(
        "expected_net_minor",
        F.col("expected_gross_minor")
        - F.col("expected_fee_minor")
    )

    .withColumn(
        "expected_amount_status",

        F.when(
            excluded_payment,
            "NOT_APPLICABLE"
        )

        .when(
            ~matched_payment,
            "REVIEW_REQUIRED"
        )

        .when(
            F.col("expected_gross_minor").isNull()
            | F.col("expected_fee_minor").isNull()
            | F.col("expected_net_minor").isNull(),
            "CALCULATION_ERROR"
        )

        .when(
            (F.col("expected_gross_minor") <= 0)
            | (F.col("expected_fee_minor") < 0)
            | (F.col("expected_net_minor") < 0),
            "INVALID_AMOUNT"
        )

        .otherwise("CALCULATED")
    )
)

# Day 8 | Step 8.5
df_gold_provider_rules = (
    gold_sources["payment_providers"]

    .select(
        "provider_id",
        "provider_name",
        "currency",
        "settlement_cycle",
        "cutoff_time",
        "timezone"
    )

    .withColumn(
        "settlement_cycle_days",
        F.regexp_extract(
            F.col("settlement_cycle"),
            r"^T\+([0-9]+)$",
            1
        ).try_cast("int")
    )
)

# Cell 17 - Reusable settlement deadline calculation
def calculate_settlement_deadlines(df):

    eligible = F.col("is_settlement_eligible")

    return (
        df

        # Convert payment completion into provider local time
        .withColumn(
            "payment_completed_local",
            F.when(
                eligible,
                F.from_utc_timestamp(
                    F.col("payment_completed_at"),
                    F.col("timezone")
                )
            )
        )

        # Construct the cutoff timestamp for the payment date
        .withColumn(
            "payment_cutoff_local",
            F.when(
                eligible,
                F.to_timestamp(
                    F.concat_ws(
                        " ",
                        F.date_format(
                            F.col("payment_completed_local"),
                            "yyyy-MM-dd"
                        ),
                        F.col("cutoff_time").cast("string")
                    ),
                    "yyyy-MM-dd HH:mm:ss"
                )
            )
        )

        # Determine whether payment crossed the cutoff
        .withColumn(
            "is_after_cutoff",
            F.when(
                eligible,
                F.col("payment_completed_local")
                > F.col("payment_cutoff_local")
            )
        )

        # Determine the provider processing date
        .withColumn(
            "settlement_processing_date",
            F.when(
                eligible,
                F.date_add(
                    F.to_date("payment_completed_local"),
                    F.col("is_after_cutoff").cast("int")
                )
            )
        )

        # Apply the settlement cycle
        .withColumn(
            "expected_settlement_date",
            F.when(
                eligible,
                F.date_add(
                    F.col("settlement_processing_date"),
                    F.col("settlement_cycle_days")
                )
            )
        )

        # Construct the deadline in provider local time
        .withColumn(
            "settlement_deadline_local",
            F.when(
                eligible,
                F.to_timestamp(
                    F.concat_ws(
                        " ",
                        F.date_format(
                            F.col("expected_settlement_date"),
                            "yyyy-MM-dd"
                        ),
                        F.col("cutoff_time").cast("string")
                    ),
                    "yyyy-MM-dd HH:mm:ss"
                )
            )
        )

        # Convert the deadline back into UTC
        .withColumn(
            "settlement_deadline_utc",
            F.when(
                eligible,
                F.to_utc_timestamp(
                    F.col("settlement_deadline_local"),
                    F.col("timezone")
                )
            )
        )
    )

# Cell 19 - Apply provider settlement deadlines
df_transaction_providers = (
    df_expected_settlements

    .join(
        F.broadcast(df_gold_provider_rules),
        on=["provider_id", "currency"],
        how="left"
    )
)
df_settlement_deadlines = (
    calculate_settlement_deadlines(
        df_transaction_providers
    )

    .withColumn(
        "deadline_status",

        F.when(
            ~F.col("is_settlement_eligible"),
            "NOT_APPLICABLE"
        )

        .when(
            F.col("provider_name").isNull(),
            "MISSING_PROVIDER"
        )

        .when(
            F.col("settlement_deadline_utc").isNull(),
            "MISSING_DEADLINE"
        )

        .when(
            F.col("settlement_deadline_utc")
            <= F.col("payment_completed_at"),
            "INVALID_DEADLINE"
        )

        .otherwise("CALCULATED")
    )
)

# Day 8 | Step 8.6
df_gold_settlements = (
    gold_sources["settlements"]

    .select(
        "provider_id",
        "settlement_id",
        "batch_id",
        "transaction_id",
        "provider_payment_ref",
        "resolved_transaction_id",
        "transaction_match_method",
        "currency",
        "gross_minor",
        "fee_minor",
        "net_minor",
        "settlement_date",
        "settled_at",
        "status",
        "is_duplicate_settlement",
        "duplicate_record_count",
        "requires_business_review",
        "business_review_reason"
    )
)

# Cell 22 - Match settlements with Gold transactions
settlement_transactions = (
    df_settlement_deadlines

    .select(
        F.col("transaction_id").alias("matched_transaction_id"),

        F.col("provider_id").alias("transaction_provider_id"),

        F.col("currency").alias("transaction_currency"),

        F.col("provider_payment_ref")
        .alias("transaction_payment_ref"),

        "payment_status",
        "payment_completed_at",
        "settlement_eligibility",
        "is_settlement_eligible",
        "settlement_deadline_utc"
    )
)
df_settlement_candidates = (
    df_gold_settlements.alias("s")

    .join(
        settlement_transactions.alias("t"),

        F.col("s.resolved_transaction_id")
        == F.col("t.matched_transaction_id"),

        "left"
    )

    .select(
        "s.*",
        "t.*"
    )

    .withColumn(
        "transaction_found",
        F.col("matched_transaction_id").isNotNull()
    )

    .withColumn(
        "provider_matches",

        F.col("transaction_found")
        & F.col("provider_id").eqNullSafe(
            F.col("transaction_provider_id")
        )
    )

    .withColumn(
        "currency_matches",

        F.col("transaction_found")
        & F.col("currency").eqNullSafe(
            F.col("transaction_currency")
        )
    )
)

# Cell 23 - Settlement matching and financial classification
df_settlement_matches = (
    df_settlement_candidates

    .withColumn(
        "settlement_match_status",

        F.when(
            ~F.col("transaction_found"),
            "UNRESOLVED_TRANSACTION"
        )

        .when(
            ~F.col("provider_matches"),
            "PROVIDER_MISMATCH"
        )

        .when(
            ~F.col("currency_matches"),
            "CURRENCY_MISMATCH"
        )

        .when(
            F.col("settlement_eligibility") == "NOT_ELIGIBLE",
            "UNEXPECTED_SETTLEMENT"
        )

        .when(
            ~F.col("settlement_eligibility").eqNullSafe("ELIGIBLE")
            | ~F.col("requires_business_review").eqNullSafe(False),
            "REVIEW_REQUIRED"
        )

        .when(
            ~F.col("status").eqNullSafe("CONFIRMED"),
            "UNCONFIRMED_SETTLEMENT"
        )

        .otherwise("CONFIRMED_SETTLEMENT")
    )

    .withColumn(
        "include_in_actual_settlement",

        F.col("settlement_match_status")
        == "CONFIRMED_SETTLEMENT"
    )

    .withColumn(
        "has_duplicate_evidence",

        F.col("is_duplicate_settlement")
    )
)

# Day 8 | Step 8.7
confirmed = F.col("include_in_actual_settlement")
unexpected = (
    F.col("settlement_match_status") == "UNEXPECTED_SETTLEMENT"
)
duplicate_evidence = F.col("has_duplicate_evidence")
def conditional_amount(condition, column_name):
    return F.sum(
        F.when(
            condition,
            F.col(column_name)
        ).otherwise(0)
    )
df_actual_settlements = (
    df_settlement_matches

    .filter(
        F.col("transaction_found")
        & F.col("provider_matches")
        & F.col("currency_matches")
    )

    .groupBy(
        F.col("resolved_transaction_id").alias("transaction_id"),
        "provider_id",
        "currency"
    )

    .agg(
        F.count("*").alias("reported_settlement_count"),

        eligibility_count(
            confirmed
        ).alias("confirmed_settlement_count"),

        eligibility_count(
            unexpected
        ).alias("unexpected_settlement_count"),

        eligibility_count(
            duplicate_evidence
        ).alias("duplicate_settlement_count"),

        F.sum("duplicate_record_count")
        .alias("additional_source_copies"),

        conditional_amount(
            confirmed, "gross_minor"
        ).alias("actual_gross_minor"),

        conditional_amount(
            confirmed, "fee_minor"
        ).alias("actual_fee_minor"),

        conditional_amount(
            confirmed, "net_minor"
        ).alias("actual_net_minor"),

        conditional_amount(
            unexpected, "gross_minor"
        ).alias("unexpected_gross_minor"),

        conditional_amount(
            unexpected, "fee_minor"
        ).alias("unexpected_fee_minor"),

        conditional_amount(
            unexpected, "net_minor"
        ).alias("unexpected_net_minor"),

        F.min(
            F.when(confirmed, F.col("settled_at"))
        ).alias("first_settled_at"),

        F.max(
            F.when(confirmed, F.col("settled_at"))
        ).alias("last_settled_at")
    )
)

# Cell 27 - Build transaction-level settlement reconciliation base
settlement_join_keys = [
    "transaction_id",
    "provider_id",
    "currency"
]
settlement_zero_columns = [
    "reported_settlement_count",
    "confirmed_settlement_count",
    "unexpected_settlement_count",
    "duplicate_settlement_count",
    "additional_source_copies",
    "actual_gross_minor",
    "actual_fee_minor",
    "actual_net_minor",
    "unexpected_gross_minor",
    "unexpected_fee_minor",
    "unexpected_net_minor"
]
df_transaction_settlement_base = (
    df_settlement_deadlines

    .join(
        df_actual_settlements,
        on=settlement_join_keys,
        how="left"
    )

    # Transactions without reported settlements
    .fillna(
        0,
        subset=settlement_zero_columns
    )

    # Settlement evidence indicators
    .withColumn(
        "has_confirmed_settlement",
        F.col("confirmed_settlement_count") > 0
    )

    .withColumn(
        "has_unexpected_settlement",
        F.col("unexpected_settlement_count") > 0
    )

    .withColumn(
        "has_duplicate_settlement",
        F.col("duplicate_settlement_count") > 0
    )

    .withColumn(
        "has_multiple_settlements",
        F.col("confirmed_settlement_count") > 1
    )

    # Original financial differences before adjustments
    .withColumn(
        "gross_variance_minor",
        F.col("expected_gross_minor")
        - F.col("actual_gross_minor")
    )

    .withColumn(
        "fee_variance_minor",
        F.col("expected_fee_minor")
        - F.col("actual_fee_minor")
    )

    .withColumn(
        "net_variance_minor",
        F.col("expected_net_minor")
        - F.col("actual_net_minor")
    )
)

# Day 8 | Step 8.8
df_adjustment_currency_lookup = (
    df_gold_transactions

    .select(
        F.col("transaction_id")
        .alias("original_transaction_id"),

        "currency"
    )
)
df_gold_adjustments = (
    gold_sources["transaction_adjustments"]

    .select(
        "adjustment_id",
        "original_transaction_id",
        "type",
        "amount_minor",
        "adjustment_time",
        "status",
        "provider_ref",
        "requires_business_review",
        "business_review_reason"
    )

    .join(
        df_adjustment_currency_lookup,
        on="original_transaction_id",
        how="left"
    )
)
valid_adjustment_types = [
    "REFUND",
    "REVERSAL",
    "CHARGEBACK"
]
valid_adjustment_statuses = [
    "PENDING",
    "COMPLETED",
    "FAILED"
]
df_adjustment_treatment = (
    df_gold_adjustments

    .withColumn(
        "adjustment_treatment",

        F.when(
            F.col("adjustment_id").isNull()
            | F.col("original_transaction_id").isNull()
            | F.col("currency").isNull()
            | F.col("amount_minor").isNull()
            | (F.col("amount_minor") <= 0)
            | F.col("type").isNull()
            | ~F.col("type").isin(*valid_adjustment_types)
            | F.col("status").isNull()
            | ~F.col("status").isin(*valid_adjustment_statuses)
            | F.col("requires_business_review").isNull(),

            "INVALID_ADJUSTMENT"
        )

        .when(
            F.col("requires_business_review"),
            "BUSINESS_REVIEW"
        )

        .when(
            F.col("status") == "PENDING",
            "PENDING_MONITORING"
        )

        .when(
            F.col("status") == "FAILED",
            "FAILED_NO_IMPACT"
        )

        .when(
            F.col("status") == "COMPLETED",
            "COMPLETED_REVIEW_REQUIRED"
        )

        .otherwise("INVALID_ADJUSTMENT")
    )

    .withColumn(
        "settlement_adjustment_minor",

        F.when(
            F.col("status").isin("PENDING", "FAILED")

            & (
                F.col("adjustment_treatment")
                != "INVALID_ADJUSTMENT"
            ),

            F.lit(0).cast("long")
        )

        .otherwise(
            F.lit(None).cast("long")
        )
    )
)

# Cell 30 - Integrate transaction-level adjustments
pending_adjustment = F.col("status") == "PENDING"
completed_adjustment = F.col("status") == "COMPLETED"
failed_adjustment = F.col("status") == "FAILED"
adjustment_review = F.col("requires_business_review")
unsupported_adjustment = (
    F.col("settlement_adjustment_minor").isNull()
)
df_adjustment_summary = (
    df_adjustment_treatment

    .groupBy(
        F.col("original_transaction_id").alias("transaction_id"),
        "currency"
    )

    .agg(
        F.count("*").alias("adjustment_count"),

        eligibility_count(
            pending_adjustment
        ).alias("pending_adjustment_count"),

        eligibility_count(
            completed_adjustment
        ).alias("completed_adjustment_count"),

        eligibility_count(
            failed_adjustment
        ).alias("failed_adjustment_count"),

        eligibility_count(
            adjustment_review
        ).alias("adjustment_review_count"),

        eligibility_count(
            unsupported_adjustment
        ).alias("unsupported_adjustment_count"),

        eligibility_count(
            F.col("type") == "REFUND"
        ).alias("refund_count"),

        eligibility_count(
            F.col("type") == "REVERSAL"
        ).alias("reversal_count"),

        eligibility_count(
            F.col("type") == "CHARGEBACK"
        ).alias("chargeback_count"),

        F.sum("amount_minor")
        .alias("total_adjustment_minor"),

        conditional_amount(
            pending_adjustment,
            "amount_minor"
        ).alias("pending_adjustment_minor"),

        conditional_amount(
            F.col("type") == "REFUND",
            "amount_minor"
        ).alias("refund_amount_minor"),

        conditional_amount(
            F.col("type") == "REVERSAL",
            "amount_minor"
        ).alias("reversal_amount_minor"),

        conditional_amount(
            F.col("type") == "CHARGEBACK",
            "amount_minor"
        ).alias("chargeback_amount_minor"),

        F.sum("settlement_adjustment_minor")
        .alias("applied_adjustment_minor"),

        F.max("adjustment_time")
        .alias("latest_adjustment_at"),

        F.sort_array(
            F.collect_set("business_review_reason")
        ).alias("adjustment_review_reasons")
    )
)
adjustment_zero_columns = [
    "adjustment_count",
    "pending_adjustment_count",
    "completed_adjustment_count",
    "failed_adjustment_count",
    "adjustment_review_count",
    "unsupported_adjustment_count",
    "refund_count",
    "reversal_count",
    "chargeback_count",
    "total_adjustment_minor",
    "pending_adjustment_minor",
    "refund_amount_minor",
    "reversal_amount_minor",
    "chargeback_amount_minor"
]
df_reconciliation_base = (
    df_transaction_settlement_base

    .join(
        df_adjustment_summary,
        on=["transaction_id", "currency"],
        how="left"
    )

    .fillna(
        0,
        subset=adjustment_zero_columns
    )

    .withColumn(
        "applied_adjustment_minor",

        F.when(
            F.col("unsupported_adjustment_count") > 0,
            F.lit(None).cast("long")
        )

        .when(
            F.col("adjustment_count") == 0,
            F.lit(0).cast("long")
        )

        .otherwise(F.col("applied_adjustment_minor"))
    )

    .withColumn(
        "has_adjustment",
        F.col("adjustment_count") > 0
    )

    .withColumn(
        "has_pending_adjustment",
        F.col("pending_adjustment_count") > 0
    )

    .withColumn(
        "has_adjustment_review",
        F.col("adjustment_review_count") > 0
    )

    .withColumn(
        "adjusted_expected_net_minor",

        F.col("expected_net_minor")
        + F.col("applied_adjustment_minor")
    )

    .withColumn(
        "adjusted_net_variance_minor",

        F.col("adjusted_expected_net_minor")
        - F.col("actual_net_minor")
    )
)

# Day 8 | Step 8.9
financial_tolerance_minor = 0
reconciliation_timestamp = F.to_timestamp(
    F.lit(reconciliation_as_of)
)
snapshot_check_row = (
    df_reconciliation_base.agg(

        F.max("payment_completed_at")
        .alias("latest_payment"),

        F.max("last_settled_at")
        .alias("latest_confirmed_settlement"),

        F.max("latest_adjustment_at")
        .alias("latest_adjustment"),

        eligibility_count(
            F.col("payment_completed_at")
            > reconciliation_timestamp
        ).alias("future_payments"),

        eligibility_count(
            F.col("last_settled_at")
            > reconciliation_timestamp
        ).alias("future_confirmed_settlements"),

        eligibility_count(
            F.col("latest_adjustment_at")
            > reconciliation_timestamp
        ).alias("future_adjustments")
    )
    .first()
)
if snapshot_check_row is None:
    raise ValueError(
        "Reconciliation timestamp validation returned no result"
    )
snapshot_metrics = snapshot_check_row.asDict()
future_reported_settlements = (
    df_gold_settlements

    .filter(
        F.col("settled_at") > reconciliation_timestamp
    )

    .count()
)
if (
    snapshot_metrics["future_payments"] > 0
    or snapshot_metrics["future_confirmed_settlements"] > 0
    or snapshot_metrics["future_adjustments"] > 0
    or future_reported_settlements > 0
):
    raise ValueError(
        "Financial activity exists after the reporting timestamp"
    )

# Cell 33 - Financial reconciliation classification engine
def classify_reconciliation(
    df,
    as_of_timestamp,
    tolerance_minor=0
):

    if tolerance_minor < 0:
        raise ValueError(
            "Financial tolerance cannot be negative"
        )

    eligible = F.col("is_settlement_eligible")

    confirmed = F.col("has_confirmed_settlement")

    unexpected = F.col("has_unexpected_settlement")

    deadline = F.col("settlement_deadline_utc")

    variance = F.col("adjusted_net_variance_minor")

    actual_net = F.col("actual_net_minor")

    overdue = as_of_timestamp > deadline

    gross_matches = (
        F.abs(F.col("gross_variance_minor"))
        <= tolerance_minor
    )

    fee_matches = (
        F.abs(F.col("fee_variance_minor"))
        <= tolerance_minor
    )

    net_matches = (
        F.abs(variance) <= tolerance_minor
    )

    invalid_input = (
        eligible.isNull()
        | confirmed.isNull()
        | unexpected.isNull()
        | (F.col("settlement_eligibility") == "REVIEW_REQUIRED")
        | (F.col("unsupported_adjustment_count") > 0)
        | F.col("adjusted_expected_net_minor").isNull()
        | actual_net.isNull()
        | variance.isNull()
        | (actual_net < 0)
        | (eligible & deadline.isNull())
        | (eligible & unexpected)
        | (~eligible & confirmed)
        | (confirmed & F.col("last_settled_at").isNull())
        | (eligible & ~confirmed & (actual_net != 0))
    )

    return (
        df

        .withColumn(
            "reconciliation_as_of_utc",
            as_of_timestamp
        )

        .withColumn(
            "is_deadline_passed",
            F.when(eligible, overdue)
        )

        .withColumn(
            "reconciliation_status",

            F.when(
                invalid_input,
                "REVIEW_REQUIRED"
            )

            .when(
                ~eligible & unexpected,
                "UNEXPECTED_SETTLEMENT"
            )

            .when(
                ~eligible,
                "NOT_APPLICABLE"
            )

            .when(
                ~confirmed & overdue,
                "MISSING_SETTLEMENT"
            )

            .when(
                ~confirmed & ~overdue,
                "PENDING_WITHIN_SLA"
            )

            .when(
                confirmed
                & net_matches
                & gross_matches
                & fee_matches,
                "MATCHED"
            )

            .when(
                confirmed
                & (variance < -tolerance_minor),
                "OVER_SETTLED"
            )

            .when(
                confirmed
                & (actual_net > 0)
                & (variance > tolerance_minor)
                & overdue,
                "UNDER_SETTLED"
            )

            .when(
                confirmed
                & (actual_net > 0)
                & (variance > tolerance_minor)
                & ~overdue,
                "PARTIALLY_SETTLED"
            )

            .otherwise("REVIEW_REQUIRED")
        )
    )
df_financial_classification = classify_reconciliation(
    df_reconciliation_base,
    reconciliation_timestamp,
    financial_tolerance_minor
)

# Cell 34 - Settlement SLA classification
def classify_settlement_sla(df):

    eligible = F.col("is_settlement_eligible")

    confirmed = F.col("has_confirmed_settlement")

    deadline = F.col("settlement_deadline_utc")

    settled_at = F.col("last_settled_at")

    as_of = F.col("reconciliation_as_of_utc")

    return (
        df

        .withColumn(
            "settlement_sla_status",

            F.when(
                eligible.isNull()
                | confirmed.isNull()
                | (F.col("settlement_eligibility") == "REVIEW_REQUIRED"),
                "REVIEW_REQUIRED"
            )

            .when(
                ~eligible,
                "NOT_APPLICABLE"
            )

            .when(
                deadline.isNull()
                | (confirmed & settled_at.isNull()),
                "REVIEW_REQUIRED"
            )

            .when(
                confirmed & (settled_at <= deadline),
                "ON_TIME"
            )

            .when(
                confirmed & (settled_at > deadline),
                "LATE"
            )

            .when(
                ~confirmed & (as_of > deadline),
                "OVERDUE"
            )

            .when(
                ~confirmed & (as_of <= deadline),
                "WITHIN_SLA"
            )

            .otherwise("REVIEW_REQUIRED")
        )

        .withColumn(
            "settlement_delay_minutes",

            F.when(
                eligible & confirmed & settled_at.isNotNull(),

                F.greatest(
                    F.lit(0.0),

                    F.round(
                        (
                            settled_at.cast("double")
                            - deadline.cast("double")
                        ) / 60,
                        2
                    )
                )
            )
        )

        .withColumn(
            "is_late_settlement",
            F.col("settlement_sla_status") == "LATE"
        )
    )
df_sla_classification = classify_settlement_sla(
    df_financial_classification
)

# Cell 35 - Generate financial exception indicators
def generate_reconciliation_flags(
    df,
    tolerance_minor=0
):

    eligible = F.col("is_settlement_eligible")

    confirmed = F.col("has_confirmed_settlement")

    comparable = eligible & confirmed

    result = (
        df

        .withColumn(
            "has_fee_mismatch",

            F.coalesce(
                comparable
                & (
                    F.abs(F.col("fee_variance_minor"))
                    > tolerance_minor
                ),
                F.lit(False)
            )
        )

        .withColumn(
            "has_amount_mismatch",

            F.coalesce(
                comparable
                & (
                    F.abs(F.col("gross_variance_minor"))
                    > tolerance_minor
                ),
                F.lit(False)
            )
        )

        .withColumn(
            "has_business_review",

            F.coalesce(
                F.col("requires_business_review"),
                F.lit(False)
            )

            | F.col("has_adjustment_review")
        )

        .withColumn(
            "requires_investigation",

            F.col("reconciliation_status").isin(
                "UNDER_SETTLED",
                "OVER_SETTLED",
                "MISSING_SETTLEMENT",
                "UNEXPECTED_SETTLEMENT",
                "REVIEW_REQUIRED"
            )

            | F.col("has_fee_mismatch")
            | F.col("has_amount_mismatch")
            | F.col("has_duplicate_settlement")
            | F.col("has_business_review")
            | F.col("is_late_settlement")
        )
    )


    exception_conditions = {
        "FEE_MISMATCH": F.col("has_fee_mismatch"),

        "AMOUNT_MISMATCH": F.col("has_amount_mismatch"),

        "DUPLICATE_SETTLEMENT":
            F.col("has_duplicate_settlement"),

        "UNEXPECTED_SETTLEMENT":
            F.col("has_unexpected_settlement"),

        "LATE_SETTLEMENT":
            F.col("is_late_settlement"),

        "BUSINESS_REVIEW":
            F.col("has_business_review"),

        "REQUIRES_INVESTIGATION":
            F.col("requires_investigation")
    }


    return (
        result

        .withColumn(
            "exception_flags",

            F.array_compact(
                F.array(*[
                    F.when(condition, F.lit(flag))

                    for flag, condition
                    in exception_conditions.items()
                ])
            )
        )

        .withColumn(
            "exception_count",
            F.size("exception_flags")
        )

        .withColumn(
            "has_exception",
            F.col("exception_count") > 0
        )
    )
df_transaction_reconciliation = generate_reconciliation_flags(
    df_sla_classification,
    financial_tolerance_minor
)

# Cell 39 - Financial discrepancy analysis
df_financial_discrepancies = (
    df_transaction_reconciliation

    .withColumn(
        "financial_difference_category",

        F.when(
            F.col("reconciliation_status")
            == "UNEXPECTED_SETTLEMENT",
            "UNEXPECTED_PAYMENT"
        )

        .when(
            F.col("reconciliation_status")
            == "MISSING_SETTLEMENT",
            "NO_CONFIRMED_SETTLEMENT"
        )

        .when(
            F.col("reconciliation_status").isin(
                "PENDING_WITHIN_SLA",
                "PARTIALLY_SETTLED"
            ),
            "OPEN_SETTLEMENT"
        )

        .when(
            F.col("has_fee_mismatch")
            & F.col("has_amount_mismatch"),
            "GROSS_AND_FEE_DIFFERENCE"
        )

        .when(
            F.col("has_fee_mismatch"),
            "FEE_DIFFERENCE_ONLY"
        )

        .when(
            F.col("gross_variance_minor") > 0,
            "GROSS_SHORTFALL"
        )

        .when(
            F.col("gross_variance_minor") < 0,
            "GROSS_EXCESS"
        )

        .when(
            F.col("reconciliation_status")
            == "REVIEW_REQUIRED",
            "FINANCIAL_REVIEW"
        )

        .when(
            F.col("reconciliation_status")
            == "NOT_APPLICABLE",
            "NOT_APPLICABLE"
        )

        .otherwise("NO_FINANCIAL_DIFFERENCE")
    )
)

# Cell 41 - Final BankFlow Day 8 acceptance
df_gold_transaction_reconciliation = (
    df_financial_discrepancies

    .withColumn(
        "reconciliation_date",
        F.to_date("reconciliation_as_of_utc")
    )

    .withColumn(
        "reconciliation_rule_version",
        F.lit("1.0")
    )
)

# Show actual outputs, including any unresolved treatment. No persistence.
preview_fields = ["transaction_id","payment_status","amount_minor","expected_net_minor",
    "actual_net_minor","pending_adjustment_minor","applied_adjustment_minor",
    "adjusted_net_variance_minor","reconciliation_status","settlement_sla_status",
    "requires_investigation"]
gold_tx_preview = df_gold_transaction_reconciliation.select(*preview_fields)
preview_rows = gold_tx_preview.orderBy("transaction_id").limit(13).collect()
by_id = {r.transaction_id:r for r in preview_rows}
verify(len(preview_rows)==12 and set(by_id)==wanted_ids, "One recalculation per affected transaction")
display(spark.createDataFrame(preview_rows, gold_tx_preview.schema).orderBy("transaction_id"))
new_rows = [by_id[k] for k in expected_new]
verify(len(new_rows)==10 and sum(r.amount_minor for r in new_rows)==1700000,
       "Ten new transactions totalling INR 17,000.00")
verify(sum(r.payment_status=="SUCCESS" for r in new_rows)==8 and
       sum(r.payment_status=="FAILED" for r in new_rows)==2, "8 successful and 2 failed payments")
paid = by_id["TXN00000406"]
verify(paid.expected_net_minor==paid.actual_net_minor==520841 and
       paid.adjusted_net_variance_minor==0 and paid.reconciliation_status=="MATCHED",
       "Historical settlement matched at INR 5,208.41")
print("Historical settlement SLA",paid.settlement_sla_status,"| Investigation",paid.requires_investigation)
refund = by_id["TXN00000249"]
adjustment_preview = df_adjustment_treatment.filter(F.col("adjustment_id")=="ADJ0000000044").select(
    "adjustment_id","original_transaction_id","status","amount_minor",
    "adjustment_treatment","settlement_adjustment_minor")
display(adjustment_preview)
verify([tuple(x) for x in adjustment_preview.collect()]==[
    ("ADJ0000000044","TXN00000249","COMPLETED",33569,"COMPLETED_REVIEW_REQUIRED",None)],
    "Rule 1.0 leaves completed refund impact unresolved")
verify(refund.pending_adjustment_minor==0 and refund.applied_adjustment_minor is None
       and refund.adjusted_net_variance_minor is None and refund.requires_investigation
       and refund.reconciliation_status=="REVIEW_REQUIRED", "Refund flagged for review")
print("Review IDs", [r.transaction_id for r in preview_rows if r.reconciliation_status=="REVIEW_REQUIRED"])
gold_recalculation_ready = True
print("RECALCULATION PREVIEW COMPLETE | 12 rows | Refund review open | NO TABLE WRITES")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 11.7.5 — Incremental Settlement Batch and Adjustment Preparation
# MAGIC
# MAGIC ### Objectives
# MAGIC
# MAGIC - Retrieve the incremental settlement batch header.
# MAGIC - Retrieve all settlement details associated with the batch.
# MAGIC - Reconcile declared and calculated settlement counts.
# MAGIC - Reconcile gross, fee and net settlement amounts.
# MAGIC - Verify settlement batch financial consistency.
# MAGIC - Prepare the incremental settlement batch fact.
# MAGIC - Prepare the historical refund adjustment fact.
# MAGIC - Preserve unresolved financial adjustment treatment.
# MAGIC - Verify existing Gold target schemas.
# MAGIC - Identify required INSERT and UPDATE operations.
# MAGIC
# MAGIC ### Expected Operations
# MAGIC
# MAGIC Settlement Batch Fact:
# MAGIC - Existing records: 648
# MAGIC - Inserts: 1
# MAGIC - Updates: 0
# MAGIC - Projected records: 649
# MAGIC
# MAGIC Transaction Adjustment Fact:
# MAGIC - Existing records: 50
# MAGIC - Inserts: 0
# MAGIC - Updates: 1
# MAGIC - Projected records: 50
# MAGIC
# MAGIC Execution mode: READ ONLY

# COMMAND ----------

# Cell 13 | Step 11.7.5 | Preview only. Continue in the Cell 11 session.
from pyspark.sql import functions as F
gold_batch_adjustment_ready = False
if not globals().get("gold_recalculation_ready"):
    raise RuntimeError("Cell 11 preview is required. Do not repeat the dimension MERGE.")
silver_namespace = silver
business_timezone = "Asia/Kolkata"
exception_as_of_utc = reconciliation_as_of
df_dim_account = spark.table(f"{gold}.dim_account")
df_dim_customer = spark.table(f"{gold}.dim_customer")
df_dim_payment_provider = spark.table(f"{gold}.dim_payment_provider")
df_dim_payment_channel = spark.table(f"{gold}.dim_payment_channel")

# Adapted from Gold notebook cell 42
batch_key_columns = [
    "provider_id",
    "batch_id",
    "currency"
]
df_gold_batch_headers = (
    spark.table(
        f"{silver_namespace}.settlement_batches"
    )
    .select(
        "provider_id",
        "batch_id",
        "currency",
        "settlement_date",
        "declared_count",
        "declared_gross_minor",
        "declared_fee_minor",
        "declared_net_minor",
        "received_at",
        "source_file_id",
        F.col("status").alias("batch_status")
    )
)
df_gold_batch_details = (
    spark.table(
        f"{silver_namespace}.settlements"
    )
    .select(
        "provider_id",
        "batch_id",
        "currency",
        "settlement_id",
        "resolved_transaction_id",
        "gross_minor",
        "fee_minor",
        "net_minor",
        "settlement_date",
        "settled_at",
        "is_duplicate_settlement",
        "duplicate_record_count",
        F.col("status").alias("settlement_status")
    )
)
def batch_count(condition):
    return F.count(F.when(condition, 1))

# Use the batch key to include all detail rows, even those from earlier deliveries.
scope_batch = delivery("settlement_batches").select(*batch_key_columns)
verify([tuple(r) for r in scope_batch.collect()]==[("PRV001","BATCH-PRV001-20261229-INR","INR")],
       "One incremental batch header")
df_gold_batch_headers = df_gold_batch_headers.join(scope_batch,batch_key_columns,"left_semi")
df_gold_batch_details = df_gold_batch_details.join(scope_batch,batch_key_columns,"left_semi")
verify([tuple(r) for r in df_gold_batch_details.select("settlement_id","resolved_transaction_id",
       "settlement_status").collect()]==[("STL0000000897","TXN00000406","CONFIRMED")],
       "One confirmed settlement in the complete batch")

# Adapted from Gold notebook cell 43
df_gold_batch_calculated = (
    df_gold_batch_details

    .groupBy(*batch_key_columns)

    .agg(
        F.count("*")
        .alias("calculated_count"),

        F.sum("gross_minor")
        .alias("calculated_gross_minor"),

        F.sum("fee_minor")
        .alias("calculated_fee_minor"),

        F.sum("net_minor")
        .alias("calculated_net_minor"),

        batch_count(
            F.col("is_duplicate_settlement")
        ).alias("duplicate_settlement_count"),

        F.sum(
            F.coalesce(
                F.col("duplicate_record_count"),
                F.lit(0)
            )
        ).alias("additional_source_copies"),

        F.min("settled_at")
        .alias("first_settled_at"),

        F.max("settled_at")
        .alias("last_settled_at")
    )
)

# Adapted from Gold notebook cell 44
df_gold_batch_reconciliation = (
    df_gold_batch_headers
    .withColumn(
        "_header_present",
        F.lit(True)
    )

    .join(
        df_gold_batch_calculated
        .withColumn(
            "_details_present",
            F.lit(True)
        ),
        on=batch_key_columns,
        how="full_outer"
    )

    .withColumn(
        "has_batch_header",
        F.coalesce(
            F.col("_header_present"),
            F.lit(False)
        )
    )

    .withColumn(
        "has_settlement_details",
        F.coalesce(
            F.col("_details_present"),
            F.lit(False)
        )
    )

    .withColumn(
        "count_difference",
        F.col("calculated_count")
        - F.col("declared_count")
    )

    .withColumn(
        "gross_difference_minor",
        F.col("calculated_gross_minor")
        - F.col("declared_gross_minor")
    )

    .withColumn(
        "fee_difference_minor",
        F.col("calculated_fee_minor")
        - F.col("declared_fee_minor")
    )

    .withColumn(
        "net_difference_minor",
        F.col("calculated_net_minor")
        - F.col("declared_net_minor")
    )

    .withColumn(
        "has_count_mismatch",
        F.coalesce(
            F.col("count_difference") != 0,
            F.lit(False)
        )
    )

    .withColumn(
        "has_gross_mismatch",
        F.coalesce(
            F.col("gross_difference_minor") != 0,
            F.lit(False)
        )
    )

    .withColumn(
        "has_fee_mismatch",
        F.coalesce(
            F.col("fee_difference_minor") != 0,
            F.lit(False)
        )
    )

    .withColumn(
        "has_net_mismatch",
        F.coalesce(
            F.col("net_difference_minor") != 0,
            F.lit(False)
        )
    )

    .withColumn(
        "batch_reconciliation_status",

        F.when(
            ~F.col("has_batch_header"),
            F.lit("MISSING_BATCH_HEADER")
        )

        .when(
            ~F.col("has_settlement_details"),
            F.lit("MISSING_SETTLEMENT_DETAILS")
        )

        .when(
            F.col("has_count_mismatch"),
            F.lit("BATCH_COUNT_MISMATCH")
        )

        .when(
            F.col("has_gross_mismatch")
            | F.col("has_fee_mismatch")
            | F.col("has_net_mismatch"),
            F.lit("BATCH_TOTAL_MISMATCH")
        )

        .otherwise(
            F.lit("MATCHED")
        )
    )

    .withColumn(
        "requires_investigation",
        F.col("batch_reconciliation_status")
        != "MATCHED"
    )

    .withColumn(
        "has_duplicate_evidence",
        F.coalesce(
            F.col("duplicate_settlement_count") > 0,
            F.lit(False)
        )
    )

    .withColumn(
        "reconciliation_rule_version",
        F.lit("1.0")
    )

    .drop(
        "_header_present",
        "_details_present"
    )
)
df_gold_batch_exceptions = (
    df_gold_batch_reconciliation
    .filter(
        F.col("requires_investigation")
    )
)

def local_business_date(column_name):

    return F.to_date(
        F.from_utc_timestamp(
            F.col(column_name),
            business_timezone
        )
    )

# Adapted from Gold notebook cell 55
def gold_date_key(date_column):

    return F.date_format(
        date_column,
        "yyyyMMdd"
    ).cast("int")
def gold_timestamp_date_key(timestamp_column):

    return gold_date_key(
        local_business_date(timestamp_column)
    )
df_provider_key_lookup = (
    df_dim_payment_provider

    .select(
        "provider_id",
        "provider_sk"
    )
)

# Adapted from Gold notebook cell 56
df_fact_settlement_batch_reconciliation = (
    df_gold_batch_reconciliation

    .join(
        F.broadcast(df_provider_key_lookup),
        on="provider_id",
        how="left"
    )

    .withColumn(
        "settlement_date_sk",

        gold_date_key(
            F.to_date("settlement_date")
        )
    )

    .withColumn(
        "received_date_sk",
        gold_timestamp_date_key("received_at")
    )

    .withColumn(
        "reconciliation_as_of_utc",

        F.lit(exception_as_of_utc)
        .cast("timestamp")
    )

    .withColumn(
        "reconciliation_date_sk",
        gold_timestamp_date_key(
            "reconciliation_as_of_utc"
        )
    )

    .select(
        "provider_id",
        "batch_id",
        "currency",
        "provider_sk",

        "settlement_date_sk",
        "received_date_sk",
        "reconciliation_date_sk",

        "settlement_date",
        "received_at",
        "first_settled_at",
        "last_settled_at",

        "batch_status",
        "source_file_id",

        "declared_count",
        "calculated_count",
        "count_difference",

        "declared_gross_minor",
        "calculated_gross_minor",
        "gross_difference_minor",

        "declared_fee_minor",
        "calculated_fee_minor",
        "fee_difference_minor",

        "declared_net_minor",
        "calculated_net_minor",
        "net_difference_minor",

        "duplicate_settlement_count",
        "additional_source_copies",
        "has_duplicate_evidence",

        "has_batch_header",
        "has_settlement_details",

        "has_count_mismatch",
        "has_gross_mismatch",
        "has_fee_mismatch",
        "has_net_mismatch",

        "batch_reconciliation_status",
        "requires_investigation",

        "reconciliation_as_of_utc",
        "reconciliation_rule_version"
    )
)

batch_candidate = df_fact_settlement_batch_reconciliation
display(batch_candidate.select(*batch_key_columns,"declared_count","calculated_count",
    "calculated_gross_minor","calculated_fee_minor","calculated_net_minor",
    "batch_reconciliation_status","requires_investigation"))
b_rows = batch_candidate.collect()
verify(len(b_rows)==1,"One batch fact candidate")
b=b_rows[0]
verify((b.calculated_count,b.calculated_gross_minor,b.calculated_fee_minor,b.calculated_net_minor)
       ==(1,531470,10629,520841) and b.calculated_net_minor==paid.actual_net_minor
       and (b.count_difference,b.gross_difference_minor,b.fee_difference_minor,b.net_difference_minor)==(0,0,0,0)
       and b.batch_reconciliation_status=="MATCHED" and b.requires_investigation is False
       and b.has_duplicate_evidence is False and b.provider_sk is not None, "Batch totals and provider reconciled")
batch_target = spark.table(f"{gold}.fact_settlement_batch_reconciliation")
verify(not batch_target.join(scope_batch, batch_key_columns,"inner").take(1), "New batch INSERT")
# The adjustment belongs to an existing transaction. Cell 6 established that its
# historical customer key is unchanged. Use only the persisted identity attributes.
prior_refund_parent = spark.table(f"{gold}.fact_transaction_reconciliation").filter(
    F.col("transaction_id")=="TXN00000249")

# Adapted from Gold notebook cell 58
required_adjustment_columns = [
    "adjustment_id",
    "original_transaction_id",
    "type",
    "amount_minor",
    "adjustment_time",
    "status",
    "currency",
    "adjustment_treatment",
    "settlement_adjustment_minor",
    "requires_business_review",
    "business_review_reason"
]
missing_adjustment_fact_columns = sorted(
    set(required_adjustment_columns)
    - set(df_adjustment_treatment.columns)
)
if missing_adjustment_fact_columns:

    raise ValueError(
        f"Missing adjustment treatment columns: "
        f"{missing_adjustment_fact_columns}"
    )
df_adjustment_transaction_lookup = (
    prior_refund_parent

    .select(
        F.col("transaction_id")
        .alias("original_transaction_id"),

        "customer_sk",
        "customer_lookup_status",
        "source_account_sk",
        "destination_account_sk",
        "provider_sk",
        "provider_id",
        "payment_channel_sk",
        "transaction_date_sk",

        F.col("currency")
        .alias("original_transaction_currency"),

        F.col("payment_status")
        .alias("original_payment_status")
    )
)
df_fact_transaction_adjustment = (
    df_adjustment_treatment

    .select(*required_adjustment_columns)

    .join(
        df_adjustment_transaction_lookup,
        on="original_transaction_id",
        how="left"
    )

    .withColumn(
        "adjustment_date_sk",

        gold_timestamp_date_key(
            "adjustment_time"
        )
    )

    .withColumn(
        "adjustment_type",
        F.col("type")
    )

    .withColumn(
        "adjustment_status",
        F.col("status")
    )

    .withColumn(
        "adjustment_amount_minor",
        F.col("amount_minor")
    )

    .withColumn(
        "financial_impact_minor",
        F.col("settlement_adjustment_minor")
    )

    .withColumn(
        "reconciliation_as_of_utc",

        F.lit(exception_as_of_utc)
        .cast("timestamp")
    )

    .withColumn(
        "reconciliation_date_sk",

        gold_timestamp_date_key(
            "reconciliation_as_of_utc"
        )
    )

    .select(
        "adjustment_id",
        "original_transaction_id",

        "customer_sk",
        "customer_lookup_status",

        "source_account_sk",
        "destination_account_sk",
        "provider_sk",
        "provider_id",
        "payment_channel_sk",

        "transaction_date_sk",
        "adjustment_date_sk",
        "reconciliation_date_sk",

        "adjustment_type",
        "adjustment_status",
        "adjustment_time",

        "currency",
        "original_transaction_currency",
        "original_payment_status",

        "adjustment_amount_minor",
        "financial_impact_minor",

        "adjustment_treatment",

        "requires_business_review",
        "business_review_reason",

        "reconciliation_as_of_utc"
    )
)

adjustment_candidate = df_fact_transaction_adjustment
adjustment_target = spark.table(f"{gold}.fact_transaction_adjustment")
old_refund = adjustment_target.filter("adjustment_id = 'ADJ0000000044'")
verify([tuple(r) for r in old_refund.select("original_transaction_id","adjustment_status",
        "adjustment_amount_minor","financial_impact_minor").collect()]==[("TXN00000249","PENDING",33569,0)],
        "Existing refund UPDATE")
display(adjustment_candidate.select("adjustment_id","original_transaction_id","adjustment_type",
        "adjustment_status","adjustment_amount_minor","adjustment_treatment","financial_impact_minor"))
ar = adjustment_candidate.collect()
verify(len(ar)==1, "One adjustment candidate")
a=ar[0]
verify((a.adjustment_id,a.original_transaction_id,a.adjustment_type,a.adjustment_status,
        a.adjustment_amount_minor,a.adjustment_treatment,a.financial_impact_minor)==
       ("ADJ0000000044","TXN00000249","REFUND","COMPLETED",33569,"COMPLETED_REVIEW_REQUIRED",None)
       and a.original_transaction_currency==a.currency=="INR" and a.original_payment_status=="SUCCESS"
       and a.provider_sk is not None and refund.reconciliation_status=="REVIEW_REQUIRED",
       "Refund remains under review with unknown settlement impact")
for label,candidate,target in [("Batch",batch_candidate,batch_target),
                               ("Adjustment",adjustment_candidate,adjustment_target)]:
    verify(dict(candidate.dtypes)==dict(target.dtypes),label+" schema matches Gold")
verify(next(f.nullable for f in adjustment_target.schema.fields if f.name=="financial_impact_minor"),
       "Target allows null financial impact")
gold_batch_adjustment_ready=True
print("PREVIEW PASSED | 1 batch insert | 1 adjustment update | Refund review open | NO WRITES")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Incremental Financial Exception Processing
# MAGIC
# MAGIC ### Objective
# MAGIC
# MAGIC Prepare incremental financial exception records using the
# MAGIC existing Gold reconciliation rule version 1.0.
# MAGIC
# MAGIC ### Processing Scope
# MAGIC
# MAGIC - Identify affected transactions requiring investigation.
# MAGIC - Reclassify the historical missing settlement as a late settlement.
# MAGIC - Register the completed refund for business review.
# MAGIC - Preserve existing exception identifiers.
# MAGIC - Validate settlement batch exception eligibility.
# MAGIC - Verify compatibility with the existing Gold exception fact.
# MAGIC - Determine incremental insert and update operations.
# MAGIC
# MAGIC ### Execution Mode
# MAGIC
# MAGIC Read-only exception preparation and validation.
# MAGIC
# MAGIC No Delta table writes or deletions are performed.

# COMMAND ----------

# Cell 15 | Step 11.7.6 | Gold exception preview only
from pyspark.sql import functions as F
gold_exception_ready = False
if not globals().get("gold_batch_adjustment_ready"):
    raise RuntimeError("Use the session with the successful Cell 13 preview.")
verify(reconciliation_as_of == "2026-12-30T00:00:00Z" and
       spark.conf.get("spark.sql.session.timeZone") == "UTC", "Reporting cutoff and UTC")
exception_as_of_utc = reconciliation_as_of

# Adapted from Gold notebook cell 46
transaction_exception_columns = [
    "transaction_id",
    "provider_id",
    "currency",
    "reconciliation_status",
    "settlement_sla_status",
    "exception_flags",
    "requires_investigation",
    "adjusted_expected_net_minor",
    "actual_net_minor",
    "adjusted_net_variance_minor",
    "unexpected_net_minor",
    "reconciliation_as_of_utc"
]
missing_exception_columns = sorted(
    set(transaction_exception_columns)
    - set(df_gold_transaction_reconciliation.columns)
)
if missing_exception_columns:
    raise ValueError(
        f"Missing transaction exception columns: "
        f"{missing_exception_columns}"
    )
def has_exception_flag(flag_name):
    return F.coalesce(
        F.array_contains(
            F.col("exception_flags"),
            flag_name
        ),
        F.lit(False)
    )

# Bound the recalculation plan and preserve nulls and types.
ex_input = df_gold_transaction_reconciliation.select(*transaction_exception_columns)
ex_rows = ex_input.limit(13).collect()
verify(len(ex_rows)==12 and {r.transaction_id for r in ex_rows}==wanted_ids,
       "Exact transaction scope")
ex_snapshot = spark.createDataFrame(ex_rows, ex_input.schema)
verify(ex_snapshot.where(F.col("reconciliation_as_of_utc")==F.lit(exception_as_of_utc).cast("timestamp")).count()==12,
       "All 12 rows use the approved cutoff")
verify({r.transaction_id for r in ex_rows if r.requires_investigation}==
       {"TXN00000249","TXN00000406"} and not df_gold_batch_exceptions.take(1),
       "Two transaction investigations and no batch investigation")

# Adapted from Gold notebook cell 46
df_gold_transaction_exceptions = (
    ex_snapshot

    .filter(
        F.col("requires_investigation") == True
    )

    .withColumn(
        "exception_scope",
        F.lit("TRANSACTION")
    )

    .withColumn(
        "exception_type",

        F.when(
            F.col("reconciliation_status")
            == "UNEXPECTED_SETTLEMENT",
            "UNEXPECTED_SETTLEMENT"
        )

        .when(
            F.col("reconciliation_status")
            == "MISSING_SETTLEMENT",
            "MISSING_SETTLEMENT"
        )

        .when(
            F.col("reconciliation_status")
            == "PARTIALLY_SETTLED",
            "PARTIALLY_SETTLED"
        )

        .when(
            (F.col("reconciliation_status") == "UNDER_SETTLED")
            & has_exception_flag("FEE_MISMATCH")
            & ~has_exception_flag("AMOUNT_MISMATCH"),
            "FEE_MISMATCH"
        )

        .when(
            F.col("reconciliation_status")
            == "UNDER_SETTLED",
            "UNDER_SETTLED"
        )

        .when(
            F.col("reconciliation_status")
            == "OVER_SETTLED",
            "OVER_SETTLED"
        )

        .when(
            has_exception_flag("BUSINESS_REVIEW"),
            "BUSINESS_REVIEW"
        )

        .when(
            has_exception_flag("DUPLICATE_SETTLEMENT"),
            "DUPLICATE_SETTLEMENT"
        )

        .when(
            has_exception_flag("FEE_MISMATCH"),
            "FEE_MISMATCH"
        )

        .when(
            has_exception_flag("AMOUNT_MISMATCH"),
            "AMOUNT_MISMATCH"
        )

        .when(
            F.col("settlement_sla_status") == "LATE",
            "LATE_SETTLEMENT"
        )

        .otherwise("REVIEW_REQUIRED")
    )

    .withColumn(
        "severity",

        F.when(
            F.col("exception_type").isin(
                "MISSING_SETTLEMENT",
                "UNEXPECTED_SETTLEMENT",
                "BUSINESS_REVIEW",
                "REVIEW_REQUIRED"
            )
            | has_exception_flag("BUSINESS_REVIEW"),
            "HIGH"
        )

        .when(
            F.col("exception_type").isin(
                "UNDER_SETTLED",
                "OVER_SETTLED",
                "PARTIALLY_SETTLED",
                "FEE_MISMATCH",
                "AMOUNT_MISMATCH",
                "DUPLICATE_SETTLEMENT"
            ),
            "MEDIUM"
        )

        .otherwise("LOW")
    )

    .withColumn(
        "recommended_action",

        F.when(
            F.col("exception_type")
            == "MISSING_SETTLEMENT",
            "Investigate missing provider settlement"
        )

        .when(
            F.col("exception_type")
            == "UNEXPECTED_SETTLEMENT",
            "Investigate settlement against failed payment"
        )

        .when(
            F.col("exception_type")
            == "UNDER_SETTLED",
            "Verify settlement shortfall with provider"
        )

        .when(
            F.col("exception_type")
            == "OVER_SETTLED",
            "Verify excess settlement with provider"
        )

        .when(
            F.col("exception_type")
            == "PARTIALLY_SETTLED",
            "Verify outstanding settlement balance"
        )

        .when(
            F.col("exception_type")
            == "FEE_MISMATCH",
            "Verify provider fee against historical contract"
        )

        .when(
            F.col("exception_type")
            == "AMOUNT_MISMATCH",
            "Verify settlement amount against payment"
        )

        .when(
            F.col("exception_type")
            == "DUPLICATE_SETTLEMENT",
            "Review duplicate settlement evidence"
        )

        .when(
            F.col("exception_type")
            == "LATE_SETTLEMENT",
            "Review payment provider SLA breach"
        )

        .when(
            F.col("exception_type")
            == "BUSINESS_REVIEW",
            "Review transaction and adjustment evidence"
        )

        .otherwise(
            "Perform manual reconciliation review"
        )
    )

    .withColumn(
        "recommended_action",

        F.when(
            has_exception_flag("BUSINESS_REVIEW")
            & (F.col("exception_type") != "BUSINESS_REVIEW"),

            F.concat(
                F.col("recommended_action"),
                F.lit(" and review adjustment evidence")
            )
        )

        .otherwise(
            F.col("recommended_action")
        )
    )
)

# Adapted from Gold notebook cell 47
df_transaction_exception_records = (
    df_gold_transaction_exceptions

    .select(
        "exception_scope",

        "transaction_id",

        F.lit(None)
        .cast("string")
        .alias("batch_id"),

        "provider_id",
        "currency",
        "exception_type",
        "exception_flags",
        "severity",

        F.col("reconciliation_status")
        .alias("source_status"),

        "settlement_sla_status",

        F.col("adjusted_expected_net_minor")
        .cast("long")
        .alias("expected_net_minor"),

        F.col("actual_net_minor")
        .cast("long")
        .alias("actual_net_minor"),

        F.col("adjusted_net_variance_minor")
        .cast("long")
        .alias("net_variance_minor"),

        F.col("unexpected_net_minor")
        .cast("long")
        .alias("unexpected_net_minor"),

        F.lit(None)
        .cast("long")
        .alias("declared_batch_net_minor"),

        F.lit(None)
        .cast("long")
        .alias("calculated_batch_net_minor"),

        F.lit(None)
        .cast("long")
        .alias("batch_difference_minor"),

        "recommended_action",

        F.col("reconciliation_as_of_utc")
        .cast("timestamp")
        .alias("reconciliation_as_of_utc")
    )
)
df_batch_exception_records = (
    df_gold_batch_exceptions

    .withColumn(
        "exception_scope",
        F.lit("SETTLEMENT_BATCH")
    )

    .withColumn(
        "exception_type",
        F.col("batch_reconciliation_status")
    )

    .withColumn(
        "exception_flags",

        F.array_distinct(
            F.array_compact(
                F.array(
                    F.col("batch_reconciliation_status"),

                    F.when(
                        F.col("has_count_mismatch"),
                        "BATCH_COUNT_MISMATCH"
                    ),

                    F.when(
                        F.col("has_gross_mismatch"),
                        "BATCH_GROSS_MISMATCH"
                    ),

                    F.when(
                        F.col("has_fee_mismatch"),
                        "BATCH_FEE_MISMATCH"
                    ),

                    F.when(
                        F.col("has_net_mismatch"),
                        "BATCH_NET_MISMATCH"
                    ),

                    F.when(
                        F.col("has_duplicate_evidence"),
                        "DUPLICATE_SETTLEMENT"
                    )
                )
            )
        )
    )

    .withColumn(
        "severity",

        F.when(
            F.col("batch_reconciliation_status").isin(
                "MISSING_BATCH_HEADER",
                "MISSING_SETTLEMENT_DETAILS"
            ),
            "HIGH"
        )

        .otherwise("MEDIUM")
    )

    .withColumn(
        "recommended_action",

        F.when(
            F.col("batch_reconciliation_status")
            == "MISSING_BATCH_HEADER",
            "Request missing batch header from provider"
        )

        .when(
            F.col("batch_reconciliation_status")
            == "MISSING_SETTLEMENT_DETAILS",
            "Request missing settlement details"
        )

        .when(
            F.col("batch_reconciliation_status")
            == "BATCH_COUNT_MISMATCH",
            "Verify declared settlement count"
        )

        .otherwise(
            "Reconcile provider batch totals with settlement details"
        )
    )

    .select(
        "exception_scope",

        F.lit(None)
        .cast("string")
        .alias("transaction_id"),

        "batch_id",
        "provider_id",
        "currency",
        "exception_type",
        "exception_flags",
        "severity",

        F.col("batch_reconciliation_status")
        .alias("source_status"),

        F.lit(None)
        .cast("string")
        .alias("settlement_sla_status"),

        F.lit(None)
        .cast("long")
        .alias("expected_net_minor"),

        F.lit(None)
        .cast("long")
        .alias("actual_net_minor"),

        F.lit(None)
        .cast("long")
        .alias("net_variance_minor"),

        F.lit(None)
        .cast("long")
        .alias("unexpected_net_minor"),

        F.col("declared_net_minor")
        .cast("long")
        .alias("declared_batch_net_minor"),

        F.col("calculated_net_minor")
        .cast("long")
        .alias("calculated_batch_net_minor"),

        F.col("net_difference_minor")
        .cast("long")
        .alias("batch_difference_minor"),

        "recommended_action",

        F.lit(exception_as_of_utc)
        .cast("timestamp")
        .alias("reconciliation_as_of_utc")
    )
)
transaction_exception_schema = (
    df_transaction_exception_records.dtypes
)
batch_exception_schema = (
    df_batch_exception_records.dtypes
)
if transaction_exception_schema != batch_exception_schema:
    raise ValueError(
        "Transaction and batch exception schemas do not match"
    )

# Adapted from Gold notebook cell 48
df_gold_reconciliation_exceptions = (
    df_transaction_exception_records

    .unionByName(
        df_batch_exception_records
    )

    .withColumn(
        "exception_business_key",

        F.when(
            F.col("exception_scope") == "TRANSACTION",

            F.to_json(
                F.struct(
                    F.col("exception_scope"),
                    F.col("transaction_id")
                )
            )
        )

        .otherwise(
            F.to_json(
                F.struct(
                    F.col("exception_scope"),
                    F.col("provider_id"),
                    F.col("batch_id"),
                    F.col("currency")
                )
            )
        )
    )

    .withColumn(
        "exception_id",

        F.sha2(
            F.col("exception_business_key"),
            256
        )
    )

    .withColumn(
        "severity_rank",

        F.when(
            F.col("severity") == "HIGH",
            1
        )

        .when(
            F.col("severity") == "MEDIUM",
            2
        )

        .when(
            F.col("severity") == "LOW",
            3
        )

        .otherwise(99)
    )

    .withColumn(
        "reconciliation_date",

        F.to_date(
            F.from_utc_timestamp(
                F.col("reconciliation_as_of_utc"),
                "Asia/Kolkata"
            )
        )
    )

    .withColumn(
        "reconciliation_rule_version",
        F.lit("1.0")
    )

    .select(
        "exception_id",
        "exception_business_key",
        "exception_scope",
        "transaction_id",
        "batch_id",
        "provider_id",
        "currency",
        "exception_type",
        "exception_flags",
        "severity",
        "severity_rank",
        "source_status",
        "settlement_sla_status",
        "expected_net_minor",
        "actual_net_minor",
        "net_variance_minor",
        "unexpected_net_minor",
        "declared_batch_net_minor",
        "calculated_batch_net_minor",
        "batch_difference_minor",
        "recommended_action",
        "reconciliation_date",
        "reconciliation_as_of_utc",
        "reconciliation_rule_version"
    )
)

# Adapted from Gold notebook cell 57
df_fact_reconciliation_exception = (
    df_gold_reconciliation_exceptions

    .join(
        F.broadcast(df_provider_key_lookup),
        on="provider_id",
        how="left"
    )

    .withColumn(
        "reconciliation_date_sk",

        gold_date_key(
            F.col("reconciliation_date")
        )
    )

    .select(
        "exception_id",
        "exception_business_key",
        "exception_scope",

        "transaction_id",
        "batch_id",

        "provider_sk",
        "provider_id",

        "reconciliation_date_sk",
        "currency",

        "exception_type",
        "exception_flags",
        "severity",
        "severity_rank",

        "source_status",
        "settlement_sla_status",

        "expected_net_minor",
        "actual_net_minor",
        "net_variance_minor",
        "unexpected_net_minor",

        "declared_batch_net_minor",
        "calculated_batch_net_minor",
        "batch_difference_minor",

        "recommended_action",

        "reconciliation_date",
        "reconciliation_as_of_utc",
        "reconciliation_rule_version"
    )
)

exception_target = spark.table(f"{gold}.fact_reconciliation_exception")
verify(dict(df_fact_reconciliation_exception.dtypes)==dict(exception_target.dtypes),
       "Exception schema matches Gold")
ex_plan = df_fact_reconciliation_exception.select(*exception_target.columns)
ex_result = ex_plan.limit(3).collect()
verify(len(ex_result)==2 and len({r.exception_id for r in ex_result})==2 and
       all(r.exception_id and r.provider_sk and r.exception_scope=="TRANSACTION"
           and r.provider_id=="PRV001" and r.currency=="INR" for r in ex_result),
       "Two distinct transaction exceptions with provider keys")
verify(all(r[f.name] is not None for r in ex_result for f in exception_target.schema if not f.nullable),
       "Required target fields populated")
ex_map = {r.transaction_id:r for r in ex_result}
verify(set(ex_map)=={"TXN00000249","TXN00000406"}, "Exact historical exception coverage")
ex_refund, ex_late = ex_map["TXN00000249"], ex_map["TXN00000406"]
verify(
    ex_refund.exception_type == "REVIEW_REQUIRED"
    and ex_refund.source_status == "REVIEW_REQUIRED"
    and ex_refund.severity == "HIGH"
    and "REQUIRES_INVESTIGATION" in (ex_refund.exception_flags or [])
    and ex_refund.expected_net_minor is None
    and ex_refund.net_variance_minor is None
    and ex_refund.actual_net_minor == 451052,
    "Completed refund requires investigation with unresolved financial impact"
)
verify(ex_late.exception_type=="LATE_SETTLEMENT" and ex_late.source_status=="MATCHED"
       and ex_late.settlement_sla_status=="LATE" and ex_late.actual_net_minor==520841
       and ex_late.net_variance_minor==0, "Matched late settlement has zero variance")
exception_candidate = spark.createDataFrame(ex_result,ex_plan.schema)
ex_existing = exception_target.select("transaction_id","batch_id","provider_id","currency",
    "exception_id","exception_business_key","exception_type","exception_scope").limit(131).collect()
verify(len(ex_existing)==130 and len({r.exception_id for r in ex_existing if r.exception_id})==130,
       "Baseline of 130 unique Gold exceptions")
ex_prior = [r for r in ex_existing if r.transaction_id in wanted_ids or
            (r.provider_id,r.batch_id,r.currency)==("PRV001","BATCH-PRV001-20261229-INR","INR")
            or r.exception_id in {ex_late.exception_id,ex_refund.exception_id}]
verify(len(ex_prior)==1 and ex_prior[0].transaction_id=="TXN00000406"
       and ex_prior[0].exception_type=="MISSING_SETTLEMENT"
       and ex_prior[0].exception_id==ex_late.exception_id
       and ex_prior[0].exception_business_key==ex_late.exception_business_key,
       "One existing missing settlement keeps its exception ID. No retirements.")
exception_preview = exception_candidate.withColumn("_action",
    F.when(F.col("exception_id")==ex_prior[0].exception_id,"UPDATE").otherwise("INSERT"))
display(exception_preview.select("transaction_id","_action","source_status","exception_type",
    "severity","settlement_sla_status","net_variance_minor","recommended_action").orderBy("transaction_id"))
gold_exception_ready = True
print("EXCEPTION PREVIEW PASSED | 1 insert | 1 update | 130 to 131 projected | NO WRITES")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Controlled Gold Fact Incremental MERGE
# MAGIC
# MAGIC ### Objective
# MAGIC
# MAGIC Prepare and execute incremental Delta MERGE operations across
# MAGIC the four Gold financial fact tables.
# MAGIC
# MAGIC ### Processing Scope
# MAGIC
# MAGIC - Transaction reconciliation facts
# MAGIC - Settlement batch reconciliation facts
# MAGIC - Transaction adjustment facts
# MAGIC - Reconciliation exception facts
# MAGIC
# MAGIC ### Execution Controls
# MAGIC
# MAGIC - Historical customer dimension lookup
# MAGIC - Surrogate key resolution
# MAGIC - Target schema compatibility
# MAGIC - Existing Delta version verification
# MAGIC - Business key uniqueness
# MAGIC - Approved insert and update classification
# MAGIC - Financial control reconciliation
# MAGIC - Dataset-level audit logging
# MAGIC
# MAGIC ### Expected Processing Metrics
# MAGIC
# MAGIC | Metric | Expected |
# MAGIC |--------|---------:|
# MAGIC | Gold fact tables | 4 |
# MAGIC | Existing fact records | 1828 |
# MAGIC | Insert records | 12 |
# MAGIC | Update records | 4 |
# MAGIC | Affected records | 16 |
# MAGIC | Projected fact records | 1840 |
# MAGIC
# MAGIC The execution plan is validated in read-only mode before
# MAGIC performing controlled Delta MERGE operations.

# COMMAND ----------

# Cell 17 | Step 11.7.7 | Read-only Gold fact MERGE preparation
from pyspark.sql import functions as F

gold_fact_plan_ready = False
if not globals().get("gold_exception_ready"):
    raise RuntimeError("Complete the Cell 15 preview in this session first.")
fact_batch = "bankflow-2026-12-30-INCREMENTAL_001"
fact_pipeline = "bankflow_gold_incremental_reconciliation"
fact_audit = "dk_databricks_hub.bankflow_audit.pipeline_execution_log"
verify(gold=="dk_databricks_hub.bankflow_gold" and batch_id==fact_batch
       and reconciliation_as_of=="2026-12-30T00:00:00Z"
       and spark.conf.get("spark.sql.session.timeZone")=="UTC", "Gold batch, cutoff and UTC")
verify(callable(start_audit_log) and callable(finish_audit_log), "Audit functions available")
fact_audits = (spark.table(fact_audit)
    .where((F.col("batch_id")==fact_batch) & (F.col("layer_name")=="GOLD"))
    .select("dataset_name","attempt_id","pipeline_name","execution_status").limit(3).collect())
verify(len(fact_audits)==2 and {r.dataset_name for r in fact_audits}=={"dim_customer","dim_account"}
       and all(r.execution_status=="SUCCESS" and r.pipeline_name==fact_pipeline for r in fact_audits)
       and len({r.attempt_id for r in fact_audits})==1,
       "Only the two successful dimension audits exist for this Gold batch")
fact_attempt = fact_audits[0].attempt_id
print("Gold attempt",fact_attempt)

# Original Gold transaction projection including time-effective customer lookup.
df_source_account_lookup = (
    df_dim_account

    .select(
        F.col("account_id")
        .alias("source_account_id"),

        F.col("account_sk")
        .alias("source_account_sk"),

        F.col("customer_id")
        .alias("source_customer_id")
    )
)

df_destination_account_lookup = (
    df_dim_account

    .select(
        F.col("account_id")
        .alias("destination_account_id"),

        F.col("account_sk")
        .alias("destination_account_sk"),

        F.col("customer_id")
        .alias("destination_customer_id")
    )
)

df_provider_key_lookup = (
    df_dim_payment_provider

    .select(
        "provider_id",
        "provider_sk"
    )
)

df_channel_key_lookup = (
    df_dim_payment_channel

    .select(
        "payment_channel",
        "payment_channel_sk"
    )
)

df_customer_history_start = (
    df_dim_customer

    .groupBy("customer_id")

    .agg(
        F.min("valid_from")
        .alias("first_customer_valid_from")
    )

    .withColumnRenamed(
        "customer_id",
        "source_customer_id"
    )
)

df_transaction_dimension_base = (
    df_gold_transaction_reconciliation

    .join(
        F.broadcast(df_source_account_lookup),
        on="source_account_id",
        how="left"
    )

    .join(
        F.broadcast(df_destination_account_lookup),
        on="destination_account_id",
        how="left"
    )

    .join(
        F.broadcast(df_provider_key_lookup),
        on="provider_id",
        how="left"
    )

    .join(
        F.broadcast(df_channel_key_lookup),
        on="payment_channel",
        how="left"
    )

    .join(
        F.broadcast(df_customer_history_start),
        on="source_customer_id",
        how="left"
    )
)

tx = df_transaction_dimension_base.alias("tx")

hist = (
    df_dim_customer

    .select(
        "customer_id",
        "customer_sk",
        "valid_from",
        "valid_to"
    )

    .alias("hist")
)

customer_history_condition = (
    (
        F.col("tx.source_customer_id")
        == F.col("hist.customer_id")
    )

    & (
        F.col("tx.initiated_at")
        >= F.col("hist.valid_from")
    )

    & (
        F.col("hist.valid_to").isNull()
        | (
            F.col("tx.initiated_at")
            < F.col("hist.valid_to")
        )
    )
)

df_transaction_historical_lookup = (
    tx

    .join(
        F.broadcast(hist),
        customer_history_condition,
        "left"
    )

    .select(
        "tx.*",

        F.col("hist.customer_sk")
        .alias("customer_sk"),

        F.col("hist.valid_from")
        .alias("customer_valid_from"),

        F.col("hist.valid_to")
        .alias("customer_valid_to")
    )

    .withColumn(
        "customer_lookup_status",

        F.when(
            F.col("source_account_sk").isNull(),
            "MISSING_SOURCE_ACCOUNT"
        )

        .when(
            F.col("first_customer_valid_from").isNull(),
            "MISSING_CUSTOMER"
        )

        .when(
            F.col("customer_sk").isNotNull(),
            "HISTORICAL_MATCH"
        )

        .when(
            F.col("initiated_at")
            < F.col("first_customer_valid_from"),
            "BEFORE_AVAILABLE_HISTORY"
        )

        .otherwise("HISTORY_GAP")
    )
)

df_fact_transaction_reconciliation = (
    df_transaction_historical_lookup

    .withColumn(
        "transaction_date_sk",
        gold_timestamp_date_key("initiated_at")
    )

    .withColumn(
        "payment_completion_date_sk",
        gold_timestamp_date_key("payment_completed_at")
    )

    .withColumn(
        "settlement_deadline_date_sk",
        gold_timestamp_date_key("settlement_deadline_utc")
    )

    .withColumn(
        "actual_settlement_date_sk",
        gold_timestamp_date_key("last_settled_at")
    )

    .withColumn(
        "reconciliation_date_sk",
        gold_timestamp_date_key("reconciliation_as_of_utc")
    )

    .select(
        "transaction_id",

        "customer_sk",
        "source_customer_id",
        "source_account_sk",
        "destination_account_sk",
        "provider_sk",
        "payment_channel_sk",

        "transaction_date_sk",
        "payment_completion_date_sk",
        "settlement_deadline_date_sk",
        "actual_settlement_date_sk",
        "reconciliation_date_sk",

        "source_account_id",
        "destination_account_id",
        "provider_id",
        "payment_channel",
        "currency",

        "initiated_at",
        "payment_completed_at",
        "settlement_deadline_utc",
        "last_settled_at",

        "payment_status",
        "is_settlement_eligible",

        "amount_minor",
        "expected_gross_minor",
        "expected_fee_minor",
        "expected_net_minor",

        "actual_gross_minor",
        "actual_fee_minor",
        "actual_net_minor",

        "gross_variance_minor",
        "fee_variance_minor",
        "net_variance_minor",

        "adjustment_count",
        "pending_adjustment_minor",
        "applied_adjustment_minor",

        "adjusted_expected_net_minor",
        "adjusted_net_variance_minor",
        "unexpected_net_minor",

        "confirmed_settlement_count",
        "has_duplicate_settlement",
        "has_unexpected_settlement",

        "reconciliation_status",
        "settlement_sla_status",
        "financial_difference_category",

        "exception_flags",
        "requires_investigation",
        "customer_lookup_status",

        "reconciliation_as_of_utc",
        "reconciliation_rule_version"
    )
)
# Snapshot only the bounded candidate rows. Keep source types including nullable amounts.
tx_fact = "fact_transaction_reconciliation"
batch_fact = "fact_settlement_batch_reconciliation"
adj_fact = "fact_transaction_adjustment"
exc_fact = "fact_reconciliation_exception"
# candidate, match columns, baseline count, inserts, updates
fact_specs = {
    tx_fact: (df_fact_transaction_reconciliation, ["transaction_id"],1000,10,2),
    batch_fact: (batch_candidate, ["provider_id","batch_id","currency"],648,1,0),
    adj_fact: (adjustment_candidate, ["adjustment_id"],50,0,1),
    exc_fact: (exception_candidate, ["exception_id"],130,1,1)
}
fact_sources, fact_versions, fact_rows, fact_old = {}, {}, {}, {}
fact_summary = []
for name,(candidate,keys,base,ins,upd) in fact_specs.items():
    table = f"{gold}.{name}"
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    verify(version==0, f"{name} unchanged since baseline")
    target = spark.read.option("versionAsOf",version).table(table)
    verify(len(candidate.columns)==len(target.columns) and dict(candidate.dtypes)==dict(target.dtypes),
           f"{name} target columns and types")
    ordered = candidate.select(*target.columns)
    rows = ordered.limit(ins+upd+1).collect()
    incoming = {tuple(r[k] for k in keys) for r in rows}
    verify(len(rows)==len(incoming)==ins+upd and all(all(v is not None and str(v).strip()
           for v in key) for key in incoming), f"{name} source count and unique keys")
    verify(all(r[f.name] is not None for f in target.schema if not f.nullable for r in rows),
           f"{name} mandatory fields")
    stage = spark.createDataFrame(rows,ordered.schema)
    verify(stage.where(F.col("reconciliation_as_of_utc")==F.lit(reconciliation_as_of).cast("timestamp")).count()
           ==len(rows), f"{name} cutoff")
    counts = target.agg(F.count("*").alias("n"),F.countDistinct(*keys).alias("u")).first()
    verify(counts.n==counts.u==base, f"{name} baseline and distinct keys")
    matched = target.join(F.broadcast(stage.select(*keys)),keys,"left_semi").limit(upd+1).collect()
    verify(len(matched)==upd and len(rows)-len(matched)==ins, f"{name} insert/update split")
    fact_sources[name],fact_versions[name] = stage,version
    fact_rows[name],fact_old[name] = rows,matched
    fact_summary.append((name,base,len(rows),ins,upd,base+ins))

planned_tx = {r.transaction_id:r for r in fact_rows[tx_fact]}
old_tx = {r.transaction_id:r for r in fact_old[tx_fact]}
new_ids = {f"TXN{i:08d}" for i in range(1001,1011)}
verify(set(old_tx)=={"TXN00000249","TXN00000406"} and set(planned_tx)==new_ids|set(old_tx)
       and sum(planned_tx[k].amount_minor for k in new_ids)==1700000
       and all(planned_tx[k].amount_minor==r.amount_minor for k,r in old_tx.items()),
       "Exact transaction keys and INR 17,000.00 increase")
verify(all(r.source_account_sk and r.provider_sk and r.payment_channel_sk
           and (r.destination_account_id is None or r.destination_account_sk)
           and ((r.customer_lookup_status=="HISTORICAL_MATCH" and r.customer_sk)
                or (r.customer_lookup_status=="BEFORE_AVAILABLE_HISTORY" and r.customer_sk is None))
           for r in planned_tx.values()), "Transaction dimension lookups under original history rules")
verify(all(all(r[f]==by_id[k][f] for f in preview_fields) for k,r in planned_tx.items()),
       "Transaction values agree with Cell 11")
b = fact_rows[batch_fact][0]
verify((b.provider_id,b.batch_id,b.currency,b.batch_reconciliation_status,b.calculated_net_minor,
        b.requires_investigation)==("PRV001","BATCH-PRV001-20261229-INR","INR","MATCHED",520841,False),
       "Matched settlement batch insert")
a = fact_rows[adj_fact][0]
p = fact_old[adj_fact][0]
verify(p.adjustment_status=="PENDING" and p.adjustment_amount_minor==a.adjustment_amount_minor==33569
       and p.original_transaction_id==a.original_transaction_id=="TXN00000249"
       and a.adjustment_id=="ADJ0000000044" and a.adjustment_status=="COMPLETED"
       and a.adjustment_treatment=="COMPLETED_REVIEW_REQUIRED" and a.financial_impact_minor is None,
       "Refund update preserves unknown impact")
prior_exception = fact_old[exc_fact][0]
verify(prior_exception.transaction_id=="TXN00000406" and prior_exception.exception_type=="MISSING_SETTLEMENT"
       and prior_exception.exception_id==ex_late.exception_id
       and {r.transaction_id for r in fact_rows[exc_fact]}==set(old_tx)
       and all(r.source_status==planned_tx[r.transaction_id].reconciliation_status
               and r.net_variance_minor==planned_tx[r.transaction_id].adjusted_net_variance_minor
               for r in fact_rows[exc_fact]), "Both exceptions agree with transaction facts")
display(spark.createDataFrame(fact_summary,
    ["dataset","baseline","source_rows","inserts","updates","projected_total"]).orderBy("dataset"))
gold_fact_plan_ready = True
print("GOLD FACT PLAN READY | 4 tables | 12 inserts | 4 updates | 1,840 projected fact rows | NO WRITES")
