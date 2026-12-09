# sql-analytics

Analytical SQL on a small sales dataset. No third-party dependencies — the
runner uses only the Python standard library (`sqlite3`).

## What's here

- `schema.sql` — `customers`, `products`, `orders`, `order_items`.
- `seed.sql` — fictional sales data, Jan–Mar 2026 (one cancelled order included
  on purpose, so the `status = 'completed'` filter matters).
- `queries/` — one file per question:
  - `01_monthly_revenue.sql` — monthly revenue with month-over-month growth
    (window function over a CTE).
  - `02_top_customers.sql` — top 5 customers by lifetime value and average ticket.
  - `03_category_mix.sql` — revenue share by category.
  - `04_repeat_customers.sql` — repeat buyers and days between first and
    second order.
- `run.py` — builds the database and runs every query, printing the results.

## Run it

```bash
python run.py
```

To keep a database file instead of the default in-memory one:

```bash
python run.py --db sales.db
```

## Tech

SQL (SQLite) · Python (stdlib only)
