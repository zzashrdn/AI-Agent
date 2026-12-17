from types import SimpleNamespace as NS

import pytest
from pydantic import ValidationError


def test_tools_refuse_pipelines_outside_the_scope(cfg):
    from monitor import tools

    out = tools.get_task_log.invoke(
        {"dag_id": "hr_payroll", "run_id": "r", "task_id": "t", "try_number": 1}
    )
    assert out == tools.NOT_IN_SCOPE


def test_tool_output_is_redacted(cfg):
    from monitor import tools

    assert "jane@example.com" not in tools._out("failed for jane@example.com")


def test_source_is_healthy_when_no_probe_is_configured(cfg):
    from monitor import tools

    assert tools.source_healthy("demo_orders") is True


def test_source_health_follows_probe_results(cfg, monkeypatch):
    from monitor import tools

    monkeypatch.setattr(tools, "load", lambda: {"sources": {"demo_orders": [{"url": "http://x"}]}})
    monkeypatch.setattr(tools, "_probe", lambda p: {"status": 200})
    assert tools.source_healthy("demo_orders") is True
    monkeypatch.setattr(tools, "_probe", lambda p: {"status": 503})
    assert tools.source_healthy("demo_orders") is False
    monkeypatch.setattr(tools, "_probe", lambda p: {"error": "ReadTimeout"})
    assert tools.source_healthy("demo_orders") is False
    monkeypatch.setattr(tools, "_probe", lambda p: {"reachable": True})
    assert tools.source_healthy("demo_orders") is True


def test_response_shape_shows_field_names(cfg):
    from monitor import tools

    assert tools._shape([{"a": 1, "b": 2}]) == {"type": "list", "count": 1, "item_keys": ["a", "b"]}
    assert tools._shape({"rates": {"MYR": 4.2}}) == {"rates": ["MYR"]}


def _msg(calls):
    return NS(tool_calls=calls)


def test_investigation_loop_continues_while_tools_are_requested(cfg):
    from monitor import agent

    assert agent.after_investigate({"messages": [_msg([{"name": "get_task_log"}])]}) == "tools"


def test_investigation_loop_stops_when_the_model_is_done(cfg):
    from monitor import agent

    assert agent.after_investigate({"messages": [_msg([])]}) == "diagnose"


def test_investigation_loop_is_capped(cfg):
    from monitor import agent

    runaway = [_msg([{"name": "x"}]) for _ in range(agent.MAX_ROUNDS + 1)]
    assert agent.after_investigate({"messages": runaway}) == "diagnose"


def test_model_cannot_invent_a_category(cfg):
    from monitor import agent

    with pytest.raises(ValidationError):
        agent.Diagnosis(category="restart_everything", confidence=1.0, root_cause="", suggested_fix="")


def test_graph_builds(cfg):
    from monitor import agent

    assert agent.build_graph() is not None
