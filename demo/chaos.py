import os

import requests

SOURCE = os.getenv("DEMO_SOURCE_URL", "http://mock-source:9000")
DATA = "/opt/airflow/data"


def fetch(path: str, **params):
    """A plain HTTP call with a 10s timeout, like any real extract step."""
    r = requests.get(f"{SOURCE}{path}", params=params, timeout=10)
    r.raise_for_status()
    return r.json()