# pyspark-etl-pipeline

A small, production-style PySpark ETL pipeline: raw sales CSVs in, cleaned and aggregated Parquet out.

## What it does

1. **Extract** — reads `data/raw/sales_*.csv` and `data/raw/customers.csv`.
2. **Transform** — standardizes column names, parses dates, drops invalid rows
   (missing keys, non-positive quantity, negative price), computes line totals,
   joins the customer region, and aggregates monthly revenue by category and region.
3. **Load** — writes partitioned Parquet (`year=.../month=...`) and prints a
   data-quality report (rows in/out, rejected rows).

The sample data includes a few deliberately invalid rows so the cleaning step
has something to catch.

## Project layout

```text
portfolio/pyspark-etl/
├── data/
│   └── raw/                  # sample input (fictional sales data)
├── src/
│   ├── run.py                # CLI entry point
│   ├── spark_session.py      # Spark session factory
│   └── transform.py          # pure DataFrame transforms (unit-tested)
├── tests/
│   └── test_transform.py
├── requirements.txt
└── README.md
```

## Run it

Requires Java 8, 11 or 17 (Spark 3.5 ships with `pyspark`).

```bash
pip install -r requirements.txt
python -m src.run --input data/raw --output data/processed
```

Expected output: partitioned Parquet under `data/processed/sales_monthly/` plus
a JSON quality report on stdout.

## Tests

```bash
pytest -q
```

Tests build a local Spark session. If PySpark isn't installed, the suite skips
cleanly instead of failing.

## Tech

Python · PySpark 3.5 · Parquet · pytest
