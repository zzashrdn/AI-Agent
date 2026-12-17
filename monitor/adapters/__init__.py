import functools

from ..config import load
from .base import Orchestrator


@functools.lru_cache(maxsize=1)
def get_orchestrator() -> Orchestrator:
    cfg = load().get("orchestrator", {})
    kind = cfg.get("type", "airflow")
    if kind == "airflow":
        from .airflow import AirflowOrchestrator

        return AirflowOrchestrator(cfg)
    raise NotImplementedError(f"No adapter for '{kind}'. Implement monitor/adapters/base.Orchestrator.")
