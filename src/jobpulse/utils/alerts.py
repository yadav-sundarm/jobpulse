"""Failure alerts. Posts to a Slack-compatible webhook if ALERT_WEBHOOK_URL is set; otherwise a no-op.
Alerting must never break the pipeline, so every error here is swallowed (and logged)."""
from __future__ import annotations
import os

import requests

from jobpulse.utils.logging import get_logger

log = get_logger(__name__)


def send_alert(text: str) -> bool:
    url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return False
    try:
        requests.post(url, json={"text": text}, timeout=10).raise_for_status()
        return True
    except Exception as exc:  # noqa: BLE001
        log.error("alert delivery failed", extra={"error": str(exc)})
        return False


def airflow_failure_callback(context: dict) -> None:
    ti = context.get("task_instance")
    send_alert(f":rotating_light: JobPulse task failed: dag={ti.dag_id} task={ti.task_id} "
               f"run={context.get('ds')} try={ti.try_number}")
