"""Pure DataFrame transforms for the sales ETL pipeline.

These functions take a DataFrame in and return a DataFrame out, which keeps
them easy to unit-test without touching disk.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def standardize_columns(df: DataFrame) -> DataFrame:
    """Lower-case column names and replace spaces with underscores."""
    for col in df.columns:
        clean = col.strip().lower().replace(" ", "_")
        if clean != col:
            df = df.withColumnRenamed(col, clean)
    return df


def clean_sales(df: DataFrame) -> DataFrame:
    """Validate and enrich raw sales rows.

    - Parses ``order_date`` to a date and drops rows with an unparseable date.
    - Drops rows missing ``order_id`` or ``customer_id``.
    - Drops rows with non-positive ``quantity`` or negative ``unit_price``.
    - Adds ``total`` (quantity * unit_price), ``year`` and ``month``.
    """
    df = standardize_columns(df)
    df = df.withColumn("order_date", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    df = df.withColumn("quantity", F.col("quantity").cast("int"))
    df = df.withColumn("unit_price", F.col("unit_price").cast("double"))
    df = df.filter(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("order_date").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("unit_price") >= 0)
    )
    df = df.withColumn("total", F.col("quantity") * F.col("unit_price"))
    df = df.withColumn("year", F.year("order_date"))
    df = df.withColumn("month", F.month("order_date"))
    return df


def monthly_revenue(df: DataFrame) -> DataFrame:
    """Aggregate cleaned sales into monthly revenue by category and region."""
    return (
        df.groupBy("year", "month", "category", "region")
        .agg(
            F.round(F.sum("total"), 2).alias("revenue"),
            F.count("order_id").alias("orders"),
            F.round(F.avg("total"), 2).alias("avg_ticket"),
        )
        .orderBy("year", "month", "category", "region")
    )


def quality_report(rows_in: int, rows_out: int) -> dict:
    """Summarize the cleaning step for logging/monitoring."""
    rejected = rows_in - rows_out
    return {
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_rejected": rejected,
        "rejection_rate": round(rejected / rows_in, 4) if rows_in else 0.0,
    }
