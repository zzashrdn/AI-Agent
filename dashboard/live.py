
import requests

from monitor.config import load
from monitor.adapters.airflow import AirflowOrchestrator


def get_live_status():
    config = load()

    result = {
        "connected": False,
        "error": None,
        "pipelines": [],
        "stats": {
            "total_pipelines": 0,
            "successful": 0,
            "failed": 0,
            "running": 0,
            "queued": 0
        }
    }

    try:
        airflow = AirflowOrchestrator(
            config.get("orchestrator", {})
        )

        # Only retrieve pipelines monitored by PipeGuard
        monitor = config.get("monitor", {})
        excluded = set(monitor.get("exclude_dags") or [])

        dag_ids = [
            dag_id
            for dag_id in monitor.get("include_dags", [])
            if dag_id not in excluded
        ]

        result["stats"]["total_pipelines"] = len(dag_ids)

        for dag_id in dag_ids:

            # Retrieve recent pipeline executions
            runs = airflow.recent_runs(dag_id)

            for run in runs:
                state = run.get("state")

                if state == "success":
                    result["stats"]["successful"] += 1

                elif state == "failed":
                    result["stats"]["failed"] += 1

                elif state == "running":
                    result["stats"]["running"] += 1

                elif state == "queued":
                    result["stats"]["queued"] += 1

            # Retrieve the latest pipeline execution
            latest_run = runs[0] if runs else None

            tasks = []

            if latest_run:
                tasks = airflow.run_overview(
                    dag_id,
                    latest_run["run_id"]
                )

            result["pipelines"].append({
                "dag_id": dag_id,
                "state": (
                    latest_run["state"]
                    if latest_run else "no_runs"
                ),
                "run_id": (
                    latest_run["run_id"]
                    if latest_run else None
                ),
                "tasks": tasks,
                "recent_runs": runs
            })

        result["connected"] = True

    except requests.exceptions.RequestException:
        result["connected"] = False
        result["error"] = (
            "Unable to retrieve Airflow data. "
            "Check the server and credentials."
        )

    return result
