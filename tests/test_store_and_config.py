from monitor import config, store

INCIDENT = dict(
    dag_id="d", run_id="r", task_id="t", try_number=1, category="transient", confidence=0.9,
    root_cause="x", suggested_fix="y", action="pending_approval", reason="z",
    outcome="awaiting_approval", tools="a -> b", log_tail="", mode="approve",
)


def test_incident_lifecycle(cfg):
    incident_id = store.log_incident(INCIDENT)
    assert store.seen("d", "r", "t", 1)
    assert not store.seen("d", "r", "t", 2)  # a new attempt is a new incident
    assert [r["id"] for r in store.pending()] == [incident_id]
    assert store.retries_so_far("d", "r", "t") == 0

    store.update(incident_id, "approved_retry", "recovered")
    assert store.pending() == []
    assert store.retries_so_far("d", "r", "t") == 1  # approved retries count against the budget


def test_history_returns_newest_first(cfg):
    store.log_incident({**INCIDENT, "category": "schema_change"})
    store.log_incident({**INCIDENT, "try_number": 2, "category": "transient"})
    assert [row[1] for row in store.history("d", "t")] == ["transient", "schema_change"]


def test_monitoring_scope(cfg):
    assert config.monitored("demo_orders")
    assert not config.monitored("hr_payroll")      # not included
    assert not config.monitored("demo_secret")     # explicitly excluded


def test_mode_defaults_to_observe_and_env_overrides(cfg, monkeypatch):
    assert config.mode() == "observe"
    monkeypatch.setenv("PIPEGUARD_MODE", "auto")
    assert config.mode() == "auto"
