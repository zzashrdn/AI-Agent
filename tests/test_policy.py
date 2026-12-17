"""The safety policy is the most important code in PipeGuard: these tests pin down when it may retry."""
import pytest

from monitor.policy import decide


def d(**overrides):
    args = dict(category="transient", confidence=0.95, dag_id="demo_orders", task_id="extract",
                retries=0, source_ok=True, mode="auto")
    args.update(overrides)
    return decide(**args)


def test_retries_when_everything_is_safe(cfg):
    assert d()[0] == "auto_retry"


def test_task_not_declared_retry_safe_is_escalated(cfg):
    assert d(task_id="load")[0] == "escalate"


def test_pipeline_not_in_policy_is_never_retried(cfg):
    assert d(dag_id="some_other_dag")[0] == "escalate"


@pytest.mark.parametrize("mode", ["observe", "approve", "auto"])
@pytest.mark.parametrize("category", ["data_quality", "schema_change", "permission",
                                      "resource", "code_bug", "unknown"])
def test_non_transient_failures_are_never_retried(cfg, category, mode):
    assert d(category=category, mode=mode)[0] == "escalate"


def test_low_confidence_is_escalated(cfg):
    assert d(confidence=0.79)[0] == "escalate"


def test_confidence_threshold_is_inclusive(cfg):
    assert d(confidence=0.8)[0] == "auto_retry"


def test_retry_budget(cfg):
    assert d(retries=1)[0] == "auto_retry"
    assert d(retries=2)[0] == "escalate"


def test_unhealthy_source_blocks_retry(cfg):
    action, reason = d(source_ok=False)
    assert action == "escalate"
    assert "unhealthy" in reason


@pytest.mark.parametrize("mode,expected", [
    ("observe", "recommend_retry"),
    ("approve", "pending_approval"),
    ("auto", "auto_retry"),
])
def test_mode_controls_what_happens_to_a_safe_retry(cfg, mode, expected):
    assert d(mode=mode)[0] == expected
