"""Loads config.yaml. Everything client-specific lives there, never in code."""
import fnmatch
import os
from functools import lru_cache

import yaml


@lru_cache(maxsize=1)
def load() -> dict:
    with open(os.getenv("PIPEGUARD_CONFIG", "config.yaml")) as f:
        return yaml.safe_load(f) or {}


def mode() -> str:
    """observe (diagnose only) | approve (human approves retries) | auto (policy-gated retries)."""
    return os.getenv("PIPEGUARD_MODE") or load().get("mode", "observe")


def monitored(dag_id: str) -> bool:
    """Least privilege: the agent only touches pipelines in scope."""
    m = load().get("monitor", {})
    include = m.get("include_dags", ["*"])
    exclude = m.get("exclude_dags", [])
    return any(fnmatch.fnmatch(dag_id, p) for p in include) and not any(
        fnmatch.fnmatch(dag_id, p) for p in exclude
    )