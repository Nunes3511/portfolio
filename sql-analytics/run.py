"""Build the SQLite dataset and run every query in queries/.

Usage:
    python run.py            # in-memory database
    python run.py --db sales.db

No third-party dependencies — uses only the standard library.
"""

import argparse
import sqlite3
from pathlib import Path

HERE = Path(__file__).parent


def run_script(conn, path):
    conn.executescript(path.read_text())


def run_query(conn, path):
    print(f"--- {path.name} ---")
    cur = conn.execute(path.read_text())
    cols = [d[0] for d in cur.description]
    print(" | ".join(cols))
    for row in cur.fetchall():
        print(" | ".join(str(v) for v in row))
    print()


def main():
    parser = argparse.ArgumentParser(description="Run the SQL analytics queries.")
    parser.add_argument("--db", default=":memory:", help="SQLite file (default: in-memory)")
    args = parser.parse_args()

    conn = sqlite3.connect(args.db)
    run_script(conn, HERE / "schema.sql")
    run_script(conn, HERE / "seed.sql")
    for query in sorted((HERE / "queries").glob("*.sql")):
        run_query(conn, query)
    conn.close()


if __name__ == "__main__":
    main()
