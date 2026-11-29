"""
SCD Type 2 helpers.

Two pieces:

* ``build_versions``  - pure PySpark. Turns daily snapshots into one row per *version*
  (a new row only when a tracked column really changes). Unit-tested locally.
* ``sync_scd2_table`` - Delta MERGE. Makes the target table match those versions:
  inserts versions it has never seen and *closes* the previous current row.
  Safe to re-run any number of times (idempotent).

Why a full recompute + MERGE instead of "append what's newer"?
The old approach appended versions newer than max(effective_start_date) and never
closed the previous current row, so a second run left two ``is_current = true`` rows
for the same key. Recomputing versions from the (small) bronze snapshots and syncing
them with MERGE is simpler to reason about, handles late-arriving snapshots, and a
re-run with no new data changes nothing.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def build_versions(
    snapshots: DataFrame,
    business_key: str,
    tracked_columns: list,
    effective_date_col: str = "snapshot_date",
    order_tiebreak_col: str = "_ingested_at",
) -> DataFrame:
    """
    One row per version of each business key.

    * Duplicate snapshots (same key + date, e.g. a file ingested twice) collapse to one row.
    * A row is kept when it is the first for its key, or any tracked column differs from
      the previous snapshot. The comparison is null-safe: NULL -> 'x', 'x' -> NULL and
      'x' -> 'y' are changes, NULL -> NULL is not.
    * ``effective_end_date`` = start date of the next version (NULL for the latest),
      ``is_current`` = end date is NULL.
    """
    df = snapshots.filter(F.col(business_key).isNotNull() & F.col(effective_date_col).isNotNull())

    # 1) one row per (key, snapshot date)
    dedup_order = (
        [F.col(order_tiebreak_col).desc()] if order_tiebreak_col in df.columns else []
    )
    w_dedup = Window.partitionBy(business_key, effective_date_col).orderBy(*dedup_order) \
        if dedup_order else Window.partitionBy(business_key, effective_date_col).orderBy(F.lit(1))
    df = (
        df.withColumn("_dup_rank", F.row_number().over(w_dedup))
        .filter(F.col("_dup_rank") == 1)
        .drop("_dup_rank")
    )

    # 2) keep first row + rows where a tracked column changed
    w = Window.partitionBy(business_key).orderBy(effective_date_col)
    changed = F.lit(False)
    for c in tracked_columns:
        changed = changed | (~F.col(c).eqNullSafe(F.lag(c).over(w)))
    df = (
        df.withColumn("_row_num", F.row_number().over(w))
        .withColumn("_changed", changed)  # window functions can't sit inside filter()
        .filter((F.col("_row_num") == 1) | F.col("_changed"))
        .drop("_row_num", "_changed")
    )

    # 3) close each version at the start of the next one
    return (
        df.withColumn("effective_end_date", F.lead(effective_date_col).over(w))
        .withColumn("is_current", F.col("effective_end_date").isNull())
        .withColumnRenamed(effective_date_col, "effective_start_date")
    )


def sync_scd2_table(spark, versions: DataFrame, full_table_name: str, business_key: str) -> dict:
    """
    Make ``full_table_name`` match ``versions``. Returns simple row counts for logging.

    * missing table  -> create it from versions
    * existing table -> MERGE on (business key, effective_start_date):
        - version already present: only update effective_end_date / is_current if they
          differ (this is what closes the old current row when a new version arrives)
        - version not present: insert
    """
    if not spark.catalog.tableExists(full_table_name):
        versions.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        n = spark.table(full_table_name).count()
        return {"created": True, "rows": n, "inserted": n, "closed_or_updated": 0}

    from delta.tables import DeltaTable

    target = DeltaTable.forName(spark, full_table_name)
    (
        target.alias("t")
        .merge(
            versions.alias("v"),
            f"t.{business_key} = v.{business_key} AND t.effective_start_date = v.effective_start_date",
        )
        .whenMatchedUpdate(
            condition="t.is_current <> v.is_current OR NOT (t.effective_end_date <=> v.effective_end_date)",
            set={"effective_end_date": "v.effective_end_date", "is_current": "v.is_current"},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    m = target.history(1).select("operationMetrics").collect()[0][0]
    return {
        "created": False,
        "rows": spark.table(full_table_name).count(),
        "inserted": int(m.get("numTargetRowsInserted", 0)),
        "closed_or_updated": int(m.get("numTargetRowsUpdated", 0)),
    }


def scd2_health_check(spark, full_table_name: str, business_key: str) -> dict:
    """Invariants every SCD2 table must satisfy. All counts should be 0."""
    t = spark.table(full_table_name)
    w = Window.partitionBy(business_key).orderBy("effective_start_date")
    multi_current = (
        t.filter("is_current").groupBy(business_key).count().filter("count > 1").count()
    )
    no_current = (
        t.groupBy(business_key).agg(F.sum(F.col("is_current").cast("int")).alias("n"))
        .filter("n = 0").count()
    )
    overlaps = (
        t.withColumn("_next_start", F.lead("effective_start_date").over(w))
        .filter(
            F.col("_next_start").isNotNull()
            & (F.col("effective_end_date").isNull() | (F.col("effective_end_date") != F.col("_next_start")))
        )
        .count()
    )
    return {"keys_with_multiple_current": multi_current, "keys_with_no_current": no_current, "gaps_or_overlaps": overlaps}
