"""Optional alerts via an incoming webhook (Slack, Microsoft Teams, or any endpoint accepting {"text": ...})."""
import os

import requests

from .config import load


def notify(text: str) -> None:
    env_name = load().get("notify", {}).get("webhook_url_env", "PIPEGUARD_WEBHOOK")
    url = os.getenv(env_name)
    if not url:
        return
    try:
        requests.post(url, json={"text": text}, timeout=10)
    except requests.RequestException:
        pass  # alerting must never break monitoring