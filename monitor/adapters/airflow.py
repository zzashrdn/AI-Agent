"""Airflow 2.x adapter (REST API /api/v1). For Airflow 3 (/api/v2, token auth) only this file changes."""
import os
import time
from urllib.parse import quote

import requests

from .base import Orchestrator
from .base import Orchestrator
from ..log_utils import select_log_evidence


class AirflowOrchestrator(Orchestrator):
    def __init__(self, cfg: dict):
        self.base = cfg.get("url", "http://localhost:8080").rstrip("/") + "/api/v1"
        # Credentials come from the environment, never from the config file.
        # The "admin" fallback is for the local demo stack only.
        self.auth = (cfg.get("user", "admin"), os.getenv(cfg.get("password_env", "AIRFLOW_PASSWORD"), "admin"))

    def _req(self, method, path, **kw):
        r = requests.request(method, self.base + path, auth=self.auth, timeout=30, **kw)
        r.raise_for_status()
        return r

    @staticmethod
    def _q(x: str) -> str:
        return quote(x, safe="")

    def failed_tasks(self):
        out = []
        runs = self._req("GET", "/dags/~/dagRuns",
                         params={"state": "failed", "order_by": "-start_date", "limit": 50}).json()["dag_runs"]
        for run in runs:
            path = f"/dags/{run['dag_id']}/dagRuns/{self._q(run['dag_run_id'])}/taskInstances"
            for ti in self._req("GET", path, params={"state": "failed"}).json()["task_instances"]:
                out.append({"dag_id": run["dag_id"], "run_id": run["dag_run_id"],
                            "task_id": ti["task_id"], "try_number": ti["try_number"]})
        return out

    def task_log(self, dag_id, run_id, task_id, try_number):
        r = self._req(
            "GET",
            f"/dags/{dag_id}/dagRuns/{self._q(run_id)}/taskInstances/{task_id}/logs/{max(int(try_number), 1)}",
            headers={"Accept": "text/plain"}, params={"full_content": "true"},
        )
        return select_log_evidence(r.text, max_chars=12000)

    def run_overview(self, dag_id, run_id):
        r = self._req("GET", f"/dags/{dag_id}/dagRuns/{self._q(run_id)}/taskInstances")
        return [{"task_id": t["task_id"], "state": t["state"], "try_number": t["try_number"],
                 "duration_s": t.get("duration")} for t in r.json()["task_instances"]]

    def recent_runs(self, dag_id):
        r = self._req("GET", f"/dags/{dag_id}/dagRuns", params={"order_by": "-start_date", "limit": 20})
        return [{"run_id": x["dag_run_id"], "state": x["state"]} for x in r.json()["dag_runs"]]

    def retry(self, dag_id, run_id, task_id):
        self._req("POST", f"/dags/{dag_id}/clearTaskInstances", json={
            "dry_run": False, "task_ids": [task_id], "dag_run_id": run_id,
            "include_downstream": True, "reset_dag_runs": True,
        })

    def wait_for_run(self, dag_id, run_id, timeout=300, poll=10):
        time.sleep(5)
        end = time.time() + timeout
        while time.time() < end:
            state = self._req("GET", f"/dags/{dag_id}/dagRuns/{self._q(run_id)}").json()["state"]
            if state in ("success", "failed"):
                return state
            time.sleep(poll)
        return "timeout"

    # Used only by the evaluation harness (not part of the product interface)
    def trigger_run(self, dag_id: str) -> str:
        return self._req("POST", f"/dags/{dag_id}/dagRuns", json={}).json()["dag_run_id"]