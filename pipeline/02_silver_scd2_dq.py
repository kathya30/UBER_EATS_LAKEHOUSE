# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — SCD Type 2 Dimensions + Data Quality
# MAGIC Builds conformed SCD2 dimensions (merchant, courier, customer) tracking
# MAGIC full history of changes, SCD1 reference dimensions, and applies native
# MAGIC data quality checks on transactional data — bad records get routed to
# MAGIC quarantine tables instead of silently breaking downstream gold tables.

# COMMAND ----------

dbutils.widgets.text("catalog", "uber_eats_lakehouse")
catalog = dbutils.widgets.get("catalog")
spark.sql(f"USE CATALOG {catalog}")

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 dimensions (idempotent Delta MERGE)
# MAGIC The logic lives in `src/scd2.py` so it is unit-tested in CI:
# MAGIC 1. `build_versions` collapses daily snapshots into one row per *version* (null-safe change detection).
# MAGIC 2. `sync_scd2_table` MERGEs those versions into the dimension: new versions are inserted and the
# MAGIC    previous current row is **closed** (`effective_end_date` set, `is_current = false`).
# MAGIC 3. `scd2_health_check` proves the table is sane: one current row per key, no gaps or overlaps.
# MAGIC
# MAGIC Re-running this notebook with no new snapshots changes nothing.

# COMMAND ----------

import sys, os
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.append("/Workspace" + os.path.dirname(os.path.dirname(_nb)))  # repo root, so `import src.*` works

from src.scd2 import build_versions, sync_scd2_table, scd2_health_check

SCD2_DIMS = [
    # (bronze table, silver table, business key, tracked columns)
    ("raw_merchants", "dim_merchant", "merchant_id", ["status", "rating", "location_id"]),
    ("raw_couriers",  "dim_courier",  "courier_id",  ["status", "vehicle_type"]),
    ("raw_customers", "dim_customer", "customer_id", ["tier", "city", "state"]),
]

# COMMAND ----------

results = []
for bronze, silver, key, tracked in SCD2_DIMS:
    versions = build_versions(spark.table(f"{catalog}.bronze.{bronze}"), key, tracked)
    full = f"{catalog}.silver.{silver}"
    stats = sync_scd2_table(spark, versions, full, key)
    health = scd2_health_check(spark, full, key)
    results.append({"table": silver, **stats, **health})
    print(silver, stats, health)

display(spark.createDataFrame(results))
bad = [r for r in results if r["keys_with_multiple_current"] or r["keys_with_no_current"] or r["gaps_or_overlaps"]]
assert not bad, f"SCD2 invariants violated: {bad}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 1 reference dimensions (simple overwrite, no history)

# COMMAND ----------

spark.table(f"{catalog}.bronze.raw_locations").write.format("delta").mode(
    "overwrite"
).option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.dim_location")

spark.table(f"{catalog}.bronze.raw_cuisine_categories").write.format("delta").mode(
    "overwrite"
).option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.dim_cuisine_category")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality checks + quarantine
# MAGIC Native DQ checks on transactional data before it reaches gold. Records
# MAGIC failing checks go to a quarantine table instead of the clean silver
# MAGIC table — this is what supports "failed-record investigation" analytics.

# COMMAND ----------

def apply_dq_checks(df, checks: dict):
    """
    checks: dict of {check_name: boolean_column_expression}
    Adds a `_dq_failures` array column listing which checks failed per row.
    """
    fail_exprs = [
        F.when(~expr, F.lit(name)) for name, expr in checks.items()
    ]
    df_with_flags = df.withColumn(
        "_dq_failures",
        F.array_except(F.array(*fail_exprs), F.array(F.lit(None).cast("string"))),
    )
    clean_df = df_with_flags.filter(F.size("_dq_failures") == 0).drop("_dq_failures")
    quarantine_df = df_with_flags.filter(F.size("_dq_failures") > 0)
    return clean_df, quarantine_df

# COMMAND ----------

orders_src = spark.table(f"{catalog}.bronze.raw_orders")

order_checks = {
    "valid_order_amount": F.col("order_amount") > 0,
    "non_null_customer_id": F.col("customer_id").isNotNull(),
    "non_null_merchant_id": F.col("merchant_id").isNotNull(),
    "valid_status": F.col("status").isin(
        ["Delivered", "Cancelled", "In Progress", "Failed"]
    ),
}

clean_orders, quarantined_orders = apply_dq_checks(orders_src, order_checks)

clean_orders.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{catalog}.silver.orders_clean")

quarantined_orders.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{catalog}.silver.orders_quarantine")

print(f"Clean orders: {clean_orders.count()}, Quarantined orders: {quarantined_orders.count()}")

# COMMAND ----------

payments_src = spark.table(f"{catalog}.bronze.raw_payments")

payment_checks = {
    "valid_amount": F.col("amount") > 0,
    "non_null_order_id": F.col("order_id").isNotNull(),
    "valid_payment_status": F.col("payment_status").isin(["Success", "Failed"]),
}

clean_payments, quarantined_payments = apply_dq_checks(payments_src, payment_checks)

clean_payments.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{catalog}.silver.payments_clean")

quarantined_payments.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(f"{catalog}.silver.payments_quarantine")

print(f"Clean payments: {clean_payments.count()}, Quarantined payments: {quarantined_payments.count()}")

# COMMAND ----------

# Refunds, delivery events, support tickets pass through as-is (already
# referentially generated) but get a light non-null check for safety.
for entity, key_col, target in [
    ("raw_refunds", "order_id", "refunds_clean"),
    ("raw_delivery_events", "order_id", "delivery_events_clean"),
    ("raw_support_tickets", "order_id", "support_tickets_clean"),
]:
    df = spark.table(f"{catalog}.bronze.{entity}").filter(F.col(key_col).isNotNull())
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(f"{catalog}.silver.{target}")
    print(f"{target}: {df.count()} rows")
