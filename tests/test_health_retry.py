from unittest.mock import patch, call
from monitor.tools import source_healthy


CONFIG = {
    "sources": {
        "marine_etl_pipeline": [
            {
                "name": "marine-api",
                "max_attempts": 3,
                "backoff_seconds": 2
            }
        ]
    }
}


@patch("monitor.tools.load", return_value=CONFIG)
@patch("monitor.tools.time.sleep")
@patch("monitor.tools._probe")
def test_immediate_success(probe, sleep, config):
    probe.return_value = {"status": 200}

    assert source_healthy("marine_etl_pipeline") is True
    assert probe.call_count == 1
    sleep.assert_not_called()


@patch("monitor.tools.load", return_value=CONFIG)
@patch("monitor.tools.time.sleep")
@patch("monitor.tools._probe")
def test_recovery_after_timeout(probe, sleep, config):
    probe.side_effect = [
        {"error": "ReadTimeout"},
        {"error": "ReadTimeout"},
        {"status": 200}
    ]

    assert source_healthy("marine_etl_pipeline") is True
    assert probe.call_count == 3
    assert sleep.call_args_list == [call(2), call(4)]


@patch("monitor.tools.load", return_value=CONFIG)
@patch("monitor.tools.time.sleep")
@patch("monitor.tools._probe")
def test_all_attempts_fail(probe, sleep, config):
    probe.return_value = {"error": "ReadTimeout"}

    assert source_healthy("marine_etl_pipeline") is False
    assert probe.call_count == 3
    assert sleep.call_args_list == [call(2), call(4)]