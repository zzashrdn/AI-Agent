from monitor.log_utils import select_log_evidence


def test_short_log_unchanged():
    log = "Task completed successfully."
    assert select_log_evidence(log) == log


def test_preserve_key_error():
    log = "KeyError: 'wave_height'\n" + "Normal log\n" * 2000
    result = select_log_evidence(log)
    assert "KeyError: 'wave_height'" in result


def test_preserve_timeout():
    log = "Connection timeout\n" + "Normal log\n" * 2000
    result = select_log_evidence(log)
    assert "Connection timeout" in result


def test_character_limit():
    log = "Normal log\n" * 5000
    result = select_log_evidence(log)
    assert len(result) <= 12000


def test_preserve_recent_context():
    log = "Normal log\n" * 2000 + "Task exited."
    result = select_log_evidence(log)
    assert "Task exited." in result


def test_empty_log():
    assert select_log_evidence("") == ""