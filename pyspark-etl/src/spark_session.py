"""Spark session factory for the sales ETL pipeline."""

from pyspark.sql import SparkSession


def build_spark(app_name="sales-etl"):
    """Create a local Spark session with sane defaults for a batch ETL job."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
