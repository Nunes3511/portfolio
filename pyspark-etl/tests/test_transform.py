"""Unit tests for the DataFrame transforms.

Needs a local Spark session; if PySpark isn't installed the whole module
skips cleanly instead of failing.
"""

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

from src.transform import clean_sales, monthly_revenue, quality_report


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("etl-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_clean_sales_drops_invalid_rows(spark):
    raw = spark.createDataFrame(
        [
            Row(order_id=1, customer_id=10, order_date="2026-01-05",
                product="Keyboard", category="electronics", quantity=2,
                unit_price=49.9),
            Row(order_id=2, customer_id=11, order_date="2026-01-06",
                product="Mouse", category="electronics", quantity=0,
                unit_price=25.0),  # invalid: quantity 0
            Row(order_id=3, customer_id=10, order_date="not-a-date",
                product="Monitor", category="electronics", quantity=1,
                unit_price=199.0),  # invalid: bad date
            Row(order_id=None, customer_id=12, order_date="2026-01-07",
                product="Chair", category="furniture", quantity=1,
                unit_price=89.9),  # invalid: no order_id
        ]
    )
    cleaned = clean_sales(raw)
    assert cleaned.count() == 1
    row = cleaned.collect()[0]
    assert row["total"] == pytest.approx(99.8)
    assert row["year"] == 2026 and row["month"] == 1


def test_monthly_revenue_aggregates(spark):
    raw = spark.createDataFrame(
        [
            Row(order_id=1, customer_id=10, order_date="2026-01-05",
                product="Keyboard", category="electronics", quantity=2,
                unit_price=50.0),
            Row(order_id=2, customer_id=11, order_date="2026-01-20",
                product="Mouse", category="electronics", quantity=1,
                unit_price=25.0),
            Row(order_id=3, customer_id=10, order_date="2026-02-02",
                product="Chair", category="furniture", quantity=1,
                unit_price=100.0),
        ]
    )
    cleaned = clean_sales(raw).withColumn("region", F.lit("south"))
    agg = monthly_revenue(cleaned).collect()
    assert len(agg) == 2
    jan = [r for r in agg if r["month"] == 1][0]
    assert jan["revenue"] == pytest.approx(125.0)
    assert jan["orders"] == 2
    assert jan["avg_ticket"] == pytest.approx(62.5)


def test_quality_report_math():
    report = quality_report(rows_in=100, rows_out=90)
    assert report == {
        "rows_in": 100,
        "rows_out": 90,
        "rows_rejected": 10,
        "rejection_rate": 0.1,
    }
