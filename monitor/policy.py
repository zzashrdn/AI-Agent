"""Deterministic safety policy. Plain code, no LLM: the model diagnoses, this decides.
Safe by default: nothing is auto-retried unless the client declares the task retry-safe (idempotent)."""
from .config import load


def policy_for(dag_id: str) -> dict:
    p = load().get("policy", {})
    d = (p.get("dags") or {}).get(dag_id, {})
    return {
        "safe_tasks": set(d.get("retry_safe_tasks", [])),
        "min_confidence": d.get("min_confidence", p.get("min_confidence", 0.8)),
        "max_retries": d.get("max_auto_retries", p.get("max_auto_retries", 2)),
    }


def decide(category, confidence, dag_id, task_id, retries, source_ok, mode):
    """Returns (action, reason). action: escalate | recommend_retry | pending_approval | auto_retry."""
    pol = policy_for(dag_id)
    if task_id not in pol["safe_tasks"]:
        return "escalate", "task not declared retry-safe in config"
    if category != "transient":
        return "escalate", f"'{category}' needs a human fix"
    if confidence < pol["min_confidence"]:
        return "escalate", f"low confidence ({confidence:.2f})"
    if retries >= pol["max_retries"]:
        return "escalate", "retry budget used up"
    if not source_ok:
        return "escalate", "source still unhealthy, retry would fail"
    if mode == "observe":
        return "recommend_retry", "observe mode: retry recommended, not executed"
    if mode == "approve":
        return "pending_approval", "waiting for human approval"
    return "auto_retry", "transient, high confidence, declared retry-safe, source healthy"