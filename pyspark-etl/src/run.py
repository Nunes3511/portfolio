"""CLI entry point: run the sales ETL end to end.

Usage:
    python -m src.run --input data/raw --output data/processed
"""

import argparse
import json
import os

from src.spark_session import build_spark
from src.transform import clean_sales, monthly_revenue, quality_report


def main() -> None:
    parser = argparse.ArgumentParser(description="Sales ETL pipeline (PySpark).")
    parser.add_argument("--input", required=True, help="Directory with raw CSVs.")
    parser.add_argument("--output", required=True, help="Directory for Parquet output.")
    args = parser.parse_args()

    spark = build_spark()

    sales = spark.read.csv(
        os.path.join(args.input, "sales_*.csv"), header=True, inferSchema=True
    )
    customers = spark.read.csv(
        os.path.join(args.input, "customers.csv"), header=True, inferSchema=True
    )

    rows_in = sales.count()
    cleaned = clean_sales(sales)
    rows_out = cleaned.count()

    enriched = cleaned.join(
        customers.select("customer_id", "region"), on="customer_id", how="left"
    ).fillna({"region": "unknown"})

    monthly = monthly_revenue(enriched)
    monthly.write.mode("overwrite").partitionBy("year", "month").parquet(
        os.path.join(args.output, "sales_monthly")
    )

    report = quality_report(rows_in, rows_out)
    report["output"] = os.path.join(args.output, "sales_monthly")
    print(json.dumps(report, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()
