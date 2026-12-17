"""Incident log in SQLite: dedup, retry budgets, history for the LLM, approval queue, audit trail."""
import datetime as dt
import sqlite3

from .config import load


def _conn():
    c = sqlite3.connect(load().get("store", {}).get("path", "pipeguard.db"))
    c.row_factory = sqlite3.Row
    c.execute("""
        CREATE TABLE IF NOT EXISTS incidents(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT, dag_id TEXT, run_id TEXT, task_id TEXT, try_number INTEGER,
            category TEXT, confidence REAL, root_cause TEXT, suggested_fix TEXT,
            action TEXT, reason TEXT, outcome TEXT, tools TEXT, log_tail TEXT, mode TEXT)
    """)
    return c


def seen(dag_id, run_id, task_id, try_number) -> bool:
    with _conn() as c:
        return c.execute(
            "SELECT 1 FROM incidents WHERE dag_id=? AND run_id=? AND task_id=? AND try_number=?",
            (dag_id, run_id, task_id, try_number),
        ).fetchone() is not None


def retries_so_far(dag_id, run_id, task_id) -> int:
    with _conn() as c:
        return c.execute(
            "SELECT COUNT(*) FROM incidents WHERE dag_id=? AND run_id=? AND task_id=? "
            "AND action IN ('auto_retry','approved_retry')",
            (dag_id, run_id, task_id),
        ).fetchone()[0]


def history(dag_id, task_id, limit=5) -> list:
    with _conn() as c:
        rows = c.execute(
            "SELECT ts, category, root_cause, action, outcome FROM incidents "
            "WHERE dag_id=? AND task_id=? ORDER BY id DESC LIMIT ?",
            (dag_id, task_id, limit),
        ).fetchall()
    return [tuple(r) for r in rows]


def log_incident(fields: dict) -> int:
    fields = {**fields, "ts": dt.datetime.now().isoformat(timespec="seconds")}
    cols = ", ".join(fields)
    marks = ", ".join(f":{k}" for k in fields)
    with _conn() as c:
        return c.execute(f"INSERT INTO incidents({cols}) VALUES ({marks})", fields).lastrowid


def get(incident_id: int):
    with _conn() as c:
        return c.execute("SELECT * FROM incidents WHERE id=?", (incident_id,)).fetchone()


def update(incident_id: int, action: str, outcome: str):
    with _conn() as c:
        c.execute("UPDATE incidents SET action=?, outcome=? WHERE id=?", (action, outcome, incident_id))


def pending() -> list:
    with _conn() as c:
        return c.execute("SELECT * FROM incidents WHERE action='pending_approval' ORDER BY id").fetchall()


def recent(n=20) -> list:
    with _conn() as c:
        return c.execute("SELECT * FROM incidents ORDER BY id DESC LIMIT ?", (n,)).fetchall()


def for_run(dag_id, run_id) -> list:
    with _conn() as c:
        return c.execute(
            "SELECT * FROM incidents WHERE dag_id=? AND run_id=? ORDER BY id", (dag_id, run_id)
        ).fetchall()