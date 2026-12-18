"""Read-only tools the LLM can call while investigating.
Retrying is done only by the policy-gated node in agent.py.
Every output is redacted before the model sees it.
"""

import json
import socket
import time

import requests
from langchain_core.tools import tool

from . import store
from .adapters import get_orchestrator
from .config import load, monitored
from .redact import redact

orch = get_orchestrator()
NOT_IN_SCOPE = "Pipeline is not in monitoring scope."


def _out(x) -> str:
    return redact(str(x), load().get("privacy", {}))


# ---------- Source health probes ----------

def _shape(j):
    if isinstance(j, dict):
        return {
            k: (sorted(v) if isinstance(v, dict) else type(v).__name__)
            for k, v in j.items()
        }

    if isinstance(j, list):
        first = j[0] if j and isinstance(j[0], dict) else {}
        return {
            "type": "list",
            "count": len(j),
            "item_keys": sorted(first)
        }

    return type(j).__name__


def _probe(p: dict) -> dict:
    name = p.get("name") or p.get("url") or f"{p.get('host')}:{p.get('port')}"
    t0 = time.time()

    try:
        if p.get("type", "http") == "tcp":
            socket.create_connection(
                (p["host"], int(p["port"])),
                timeout=5
            ).close()

            return {
                "target": name,
                "reachable": True,
                "latency_ms": int((time.time() - t0) * 1000)
            }

        r = requests.get(
            p["url"],
            timeout=p.get("timeout", 10)
        )

        try:
            shape = _shape(r.json())
        except ValueError:
            shape = None

        return {
            "target": name,
            "status": r.status_code,
            "latency_ms": int((time.time() - t0) * 1000),
            "response_shape": shape
        }

    except (requests.RequestException, OSError) as e:
        return {
            "target": name,
            "error": f"{type(e).__name__}: {e}",
            "latency_ms": int((time.time() - t0) * 1000)
        }


def _ok(res: dict) -> bool:
    return bool(res.get("reachable")) or 200 <= res.get("status", 0) < 300


# ---------- Health check with exponential backoff ----------

def source_healthy(dag_id: str) -> bool:
    """Check source health with bounded retries and exponential backoff."""

    probes = load().get("sources", {}).get(dag_id, [])

    if not probes:
        print("[Health Check] No probes configured.")
        return True

    for p in probes:
        max_attempts = max(1, min(5, int(p.get("max_attempts", 3))))
        backoff = max(0, min(30, float(p.get("backoff_seconds", 2))))

        healthy = False

        for attempt in range(1, max_attempts + 1):
            result = _probe(p)
            healthy = _ok(result)

            print(f"[Health Check] Pipeline: {dag_id}")
            print(f"[Health Check] Attempt: {attempt}/{max_attempts}")
            print(f"[Health Check] Result: {_out(result)}")
            print(f"[Health Check] Healthy: {healthy}")

            if healthy:
                break

            if attempt < max_attempts:
                delay = backoff * (2 ** (attempt - 1))

                print(
                    f"[Health Check] Retrying in {delay} seconds..."
                )

                time.sleep(delay)

        if not healthy:
            print("[Health Check] Final decision: False")
            return False

    print("[Health Check] Final decision: True")
    return True


# ---------- AI investigation tools ----------

@tool
def get_task_log(
    dag_id: str,
    run_id: str,
    task_id: str,
    try_number: int
) -> str:
    """Read important error evidence and recent context from a failed task's log."""

    if not monitored(dag_id):
        return NOT_IN_SCOPE

    return _out(
        orch.task_log(dag_id, run_id, task_id, try_number)
    )


@tool
def get_run_overview(dag_id: str, run_id: str) -> str:
    """State of every task in a run, showing where it broke."""

    if not monitored(dag_id):
        return NOT_IN_SCOPE

    return _out(
        json.dumps(orch.run_overview(dag_id, run_id))
    )


@tool
def recent_run_stats(dag_id: str) -> str:
    """States of the last 20 runs, newest first."""

    if not monitored(dag_id):
        return NOT_IN_SCOPE

    states = [
        r["state"] for r in orch.recent_runs(dag_id)
    ]

    return json.dumps({
        "last_20_states_newest_first": states,
        "failed": states.count("failed"),
        "success": states.count("success")
    })


@tool
def query_incident_history(dag_id: str, task_id: str) -> str:
    """Retrieve past incidents for this task."""

    if not monitored(dag_id):
        return NOT_IN_SCOPE

    rows = store.history(dag_id, task_id)

    return _out(json.dumps(rows)) if rows else "No past incidents."


@tool
def check_source_health(dag_id: str) -> str:
    """Probe upstream systems for HTTP status, latency, response shape or TCP reachability."""

    if not monitored(dag_id):
        return NOT_IN_SCOPE

    probes = load().get("sources", {}).get(dag_id, [])

    if not probes:
        return "No source probes configured for this pipeline."

    return _out(
        json.dumps([_probe(p) for p in probes])
    )


TOOLS = [
    get_task_log,
    get_run_overview,
    recent_run_stats,
    query_incident_history,
    check_source_health
]