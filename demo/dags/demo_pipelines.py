"""Two generic demo pipelines (extract -> transform -> load) over synthetic data. They contain NO fault
injection: failures come from the mock source's behaviour. In a real engagement PipeGuard is pointed at
the client's own DAGs and this file is not used.
"""
import json
import os
import sqlite3
from datetime import datetime

from airflow.decorators import dag, task
from common import DATA, fetch


def build(dag_id, endpoint, id_field, num_field, cat_field, allowed, table):
    @dag(dag_id=dag_id, schedule=None, start_date=datetime(2026, 1, 1), catchup=False,
         default_args={"retries": 0}, tags=["demo"])
    def pipeline():
        @task
        def extract() -> str:
            os.makedirs(DATA, exist_ok=True)
            path = f"{DATA}/{dag_id}_raw.json"
            with open(path, "w") as f:
                json.dump(fetch(endpoint, limit=50), f)
            return path

        @task
        def transform(path: str) -> list:
            with open(path) as f:
                records = json.load(f)
            rows = []
            for r in records:
                rid, val, cat = r[id_field], r[num_field], r[cat_field]  # KeyError if the schema changed
                if val is None:
                    raise ValueError(f"Null {num_field} for {id_field}={rid}")
                if cat not in allowed:
                    raise ValueError(f"Invalid {cat_field}: {cat!r}")
                rows.append([rid, float(val), cat, r["ts"]])
            return rows

        @task
        def load(rows: list) -> int:
            con = sqlite3.connect(f"{DATA}/warehouse.db")
            con.execute(f"CREATE TABLE IF NOT EXISTS {table}"
                        "(id INTEGER PRIMARY KEY, value REAL, category TEXT, ts TEXT)")
            con.executemany(f"INSERT OR REPLACE INTO {table} VALUES (?,?,?,?)", rows)  # idempotent
            con.commit()
            return len(rows)

        load(transform(extract()))

    return pipeline()


orders = build("demo_orders", "/orders", "order_id", "amount", "currency", {"MYR", "USD", "SGD"}, "orders")
telemetry = build("demo_telemetry", "/telemetry", "reading_id", "value", "metric",
                  {"temperature", "pressure", "flow"}, "telemetry")