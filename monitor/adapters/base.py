"""The only thing PipeGuard needs from a pipeline platform. Implement this to support a new one
(Prefect, Azure Data Factory, Dagster, ...). Airflow is the first adapter."""
from abc import ABC, abstractmethod


class Orchestrator(ABC):
    @abstractmethod
    def failed_tasks(self) -> list[dict]:
        """Failed task instances: [{dag_id, run_id, task_id, try_number}]."""

    @abstractmethod
    def task_log(self, dag_id: str, run_id: str, task_id: str, try_number: int) -> str:
        """Tail of the task log."""

    @abstractmethod
    def run_overview(self, dag_id: str, run_id: str) -> list[dict]:
        """State of every task in a run."""

    @abstractmethod
    def recent_runs(self, dag_id: str) -> list[dict]:
        """Recent runs, newest first: [{run_id, state}]."""

    @abstractmethod
    def retry(self, dag_id: str, run_id: str, task_id: str) -> None:
        """Re-run a failed task (and what depends on it). The ONLY write action."""

    @abstractmethod
    def wait_for_run(self, dag_id: str, run_id: str) -> str:
        """Block until the run ends. Returns 'success', 'failed' or 'timeout'."""