# portfolio

Python and SQL scripts from my day-to-day data work — KPI queries, automation and messaging routines.

## What's here

- `Consultas_SQL.py` — SQL Server queries (pyodbc + pandas) behind store KPI panels: sales, CDC and services goals by store/region, with status flags (`Reconheça` / `Analise` / `Incentive`).
- `mensagem_fila_whatsapp.py` — daily WhatsApp alert routine for store teams: customers waiting in queue, per-seller and per-manager summaries (MongoDB sources).
- `utils.py` — shared helpers: store hours, message formatting, MongoDB connections, input sanitizing.

## Note

These scripts were written against internal systems (SQL Server, MongoDB, Delinea secrets vault) and are not runnable standalone — they're here as a record of real work. For a runnable example, see [pyspark-etl-pipeline](https://github.com/Nunes3511/pyspark-etl-pipeline).
