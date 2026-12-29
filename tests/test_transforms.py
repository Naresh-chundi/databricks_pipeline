import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))
from transforms import daily_exposure, latest_per_key, stage_scd2, validate_transactions

NOW = datetime(2026, 1, 1)
DIM = ("customer_id string, customer_name string, segment string, risk_rating string, "
       "credit_limit decimal(18,2), effective_from date, effective_to date, is_current boolean")
END = date(9999, 12, 31)


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2).getOrCreate()


def test_bad_rows_are_rejected_with_a_reason(spark):
    df = spark.createDataFrame([
        ("T1", "C1", "DRAW", "10.5", "2026-01-01 10:00:00", NOW),
        ("T2", None, "DRAW", "10", "2026-01-01 10:00:00", NOW),
        ("T3", "C1", "OTHER", "10", "2026-01-01 10:00:00", NOW),
        ("T4", "C1", "DRAW", "abc", "2026-01-01 10:00:00", NOW),
        ("T5", "C1", "DRAW", "10", "not a date", NOW),
    ], "txn_id string, customer_id string, txn_type string, amount string, txn_ts string, _ingested_at timestamp")
    valid, rejected = validate_transactions(df)
    assert [r.txn_id for r in valid.collect()] == ["T1"]
    assert {r.txn_id: r.reject_reason for r in rejected.collect()} == {
        "T2": "missing customer_id", "T3": "invalid txn_type", "T4": "invalid amount", "T5": "invalid txn_ts"}


def test_latest_per_key_keeps_newest(spark):
    df = spark.createDataFrame([("A", 1, NOW), ("A", 2, datetime(2026, 1, 2))], "k string, v int, _ingested_at timestamp")
    assert [r.v for r in latest_per_key(df, "k").collect()] == [2]


def test_scd2_adds_a_second_row_only_for_changed_customers(spark):
    dim = spark.createDataFrame([
        ("C1", "A", "SME", "LOW", Decimal(100), date(2026, 1, 1), END, True),
        ("C2", "B", "SME", "LOW", Decimal(100), date(2026, 1, 1), END, True)], DIM)
    snap = spark.createDataFrame([
        ("C1", "A", "SME", "LOW", Decimal(100), date(2026, 1, 2)),
        ("C2", "B", "SME", "HIGH", Decimal(80), date(2026, 1, 2)),
        ("C3", "C", "SME", "LOW", Decimal(50), date(2026, 1, 2))],
        "customer_id string, customer_name string, segment string, risk_rating string, credit_limit decimal(18,2), snapshot_date date")
    staged = [(r.customer_id, r.merge_key) for r in stage_scd2(snap, dim).collect()]
    assert sorted(staged, key=str) == sorted([("C1", "C1"), ("C2", "C2"), ("C3", "C3"), ("C2", None)], key=str)


def test_exposure_uses_the_limit_of_that_day(spark):
    dim = spark.createDataFrame([
        ("C1", "A", "SME", "LOW", Decimal(100), date(2026, 1, 1), date(2026, 1, 3), False),
        ("C1", "A", "SME", "HIGH", Decimal(80), date(2026, 1, 3), END, True)], DIM)
    txns = spark.createDataFrame([("C1", "DRAW", Decimal(76), date(2026, 1, 1))],
                                 "customer_id string, txn_type string, amount decimal(18,2), txn_date date")
    rows = daily_exposure(txns, dim, "2026-01-03").orderBy("business_date").collect()
    assert [(r.utilisation_pct, r.status) for r in rows] == [(76.0, "AMBER"), (76.0, "AMBER"), (95.0, "RED")]
