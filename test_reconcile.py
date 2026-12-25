from datetime import datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from reconcile import SCHEMA, reconcile

CUTOFF = "2026-01-05 18:00:00"
BEFORE = datetime(2026, 1, 5, 9)
AFTER = datetime(2026, 1, 5, 19)


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2).getOrCreate()


def run(spark, source, target):
    def frame(rows):
        return spark.createDataFrame([(i, Decimal(a), t) for i, a, t in rows], SCHEMA)

    return {r.payment_id: r.status for r in reconcile(frame(source), frame(target), CUTOFF).collect()}


def test_equal_row_counts_can_hide_two_problems(spark):
    source = [("P1", "10.00", BEFORE), ("P2", "20.00", BEFORE)]
    target = [("P1", "10.00", BEFORE), ("P1", "10.00", BEFORE)]
    assert run(spark, source, target) == {"P1": "DUPLICATE", "P2": "MISSING"}


def test_late_is_not_missing(spark):
    assert run(spark, [("P1", "10.00", AFTER)], []) == {"P1": "LATE"}


def test_amount_mismatch_and_unexpected(spark):
    source = [("P1", "10.00", BEFORE)]
    target = [("P1", "10.01", BEFORE), ("P9", "5.00", BEFORE)]
    assert run(spark, source, target) == {"P1": "AMOUNT_MISMATCH", "P9": "UNEXPECTED"}


def test_clean_feed_reports_nothing(spark):
    rows = [("P1", "10.00", BEFORE), ("P2", "20.00", BEFORE)]
    assert run(spark, rows, rows) == {}
