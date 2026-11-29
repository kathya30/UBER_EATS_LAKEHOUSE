"""Unit tests for SCD2 version building (pure PySpark; the Delta MERGE runs on Databricks)."""
import datetime as dt

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from src.scd2 import build_versions

SCHEMA = StructType(
    [
        StructField("merchant_id", StringType()),
        StructField("status", StringType()),
        StructField("rating", DoubleType()),
        StructField("snapshot_date", DateType()),
    ]
)


def d(day):
    return dt.date(2026, 8, day)


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("pytest-scd2").getOrCreate()
    yield s


def versions(spark, rows, tracked=("status", "rating")):
    out = build_versions(spark.createDataFrame(rows, SCHEMA), "merchant_id", list(tracked))
    return sorted(
        [(r.merchant_id, r.status, r.rating, r.effective_start_date, r.effective_end_date, r.is_current)
         for r in out.collect()],
        key=lambda r: (r[0], r[3]),
    )


def test_unchanged_snapshots_collapse_to_one_open_row(spark):
    rows = [("M1", "Active", 4.0, d(1)), ("M1", "Active", 4.0, d(2)), ("M1", "Active", 4.0, d(3))]
    assert versions(spark, rows) == [("M1", "Active", 4.0, d(1), None, True)]


def test_change_closes_previous_version(spark):
    rows = [("M1", "Active", 4.0, d(1)), ("M1", "Active", 4.0, d(2)), ("M1", "Suspended", 4.0, d(3))]
    assert versions(spark, rows) == [
        ("M1", "Active", 4.0, d(1), d(3), False),
        ("M1", "Suspended", 4.0, d(3), None, True),
    ]


def test_exactly_one_current_row_per_key(spark):
    rows = [
        ("M1", "Active", 4.0, d(1)), ("M1", "Suspended", 4.0, d(2)), ("M1", "Active", 4.0, d(3)),
        ("M2", "Active", 3.0, d(1)), ("M2", "Active", 3.5, d(2)),
    ]
    out = versions(spark, rows)
    for key in ("M1", "M2"):
        assert sum(1 for r in out if r[0] == key and r[5]) == 1


def test_null_to_value_and_value_to_null_are_changes(spark):
    rows = [("M1", None, 4.0, d(1)), ("M1", "Active", 4.0, d(2)), ("M1", None, 4.0, d(3)), ("M1", None, 4.0, d(4))]
    out = versions(spark, rows, tracked=("status",))
    assert [(r[1], r[3]) for r in out] == [(None, d(1)), ("Active", d(2)), (None, d(3))]


def test_untracked_column_change_does_not_create_version(spark):
    rows = [("M1", "Active", 4.0, d(1)), ("M1", "Active", 4.5, d(2))]
    assert len(versions(spark, rows, tracked=("status",))) == 1


def test_duplicate_snapshot_rows_are_ignored(spark):
    rows = [("M1", "Active", 4.0, d(1)), ("M1", "Active", 4.0, d(1)), ("M1", "Closed", 4.0, d(2))]
    out = versions(spark, rows)
    assert [(r[1], r[3], r[4]) for r in out] == [("Active", d(1), d(2)), ("Closed", d(2), None)]


def test_input_order_does_not_matter(spark):
    a = [("M1", "Active", 4.0, d(1)), ("M1", "Closed", 4.0, d(3)), ("M1", "Closed", 4.0, d(2))]
    assert versions(spark, a) == versions(spark, list(reversed(a)))


def test_rebuilding_from_more_snapshots_only_extends_history(spark):
    """Idempotence property the MERGE relies on: old versions keep their start dates; only
    the last open row's end date / is_current changes when new data arrives."""
    day1_2 = [("M1", "Active", 4.0, d(1)), ("M1", "Active", 4.0, d(2))]
    day1_3 = day1_2 + [("M1", "Suspended", 4.0, d(3))]
    before, after = versions(spark, day1_2), versions(spark, day1_3)
    assert before == [("M1", "Active", 4.0, d(1), None, True)]
    assert after[0][:4] == before[0][:4]          # same version key (id + start date)
    assert after[0][4:] == (d(3), False)          # ... now closed
    assert after[1] == ("M1", "Suspended", 4.0, d(3), None, True)
    assert versions(spark, day1_3) == after       # re-running changes nothing


def test_null_keys_are_dropped(spark):
    assert versions(spark, [(None, "Active", 4.0, d(1))]) == []


def test_demo_snapshot_generator_changes_only_requested_rows():
    import datetime
    from data_generator.generate_extra_snapshot import make_next_snapshot

    rows = [{"merchant_id": f"M{i}", "status": "Active", "rating": "4.00", "snapshot_date": "2026-08-14"} for i in range(5)]
    changers = {"status": lambda v, i: "Suspended"}
    new, changed = make_next_snapshot(rows, "merchant_id", changers, 2, datetime.date(2026, 8, 15))
    assert [r["status"] for r in new] == ["Suspended", "Suspended", "Active", "Active", "Active"]
    assert {r["snapshot_date"] for r in new} == {"2026-08-15"}
    assert len(changed) == 2 and rows[0]["status"] == "Active"  # input not mutated
