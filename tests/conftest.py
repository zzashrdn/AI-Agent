import pytest
import yaml

from monitor import config

BASE = {
    "monitor": {"include_dags": ["demo_*"], "exclude_dags": ["demo_secret"]},
    "policy": {
        "min_confidence": 0.8,
        "max_auto_retries": 2,
        "dags": {"demo_orders": {"retry_safe_tasks": ["extract"]}},
    },
    "sources": {},
    "privacy": {"redact": True, "extra_patterns": []},
}


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    """A throwaway config file and database, so tests never touch real settings."""
    data = {**BASE, "store": {"path": str(tmp_path / "test.db")}}
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data))
    monkeypatch.setenv("PIPEGUARD_CONFIG", str(path))
    monkeypatch.delenv("PIPEGUARD_MODE", raising=False)
    config.load.cache_clear()
    yield data
    config.load.cache_clear()
