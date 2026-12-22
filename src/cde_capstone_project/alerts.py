"""Failure alerts for Airflow tasks.

`notify_failure` is used as the DAG's on_failure_callback. It posts a short message to a
Slack-compatible incoming webhook (ALERT_WEBHOOK_URL). If the variable is not set it only logs a
warning, so local runs work without any setup. An alert must never fail a task by itself, so every
error in here is caught and logged. The webhook URL is a secret and is never logged.
"""
import json
import os
import urllib.request

from cde_capstone_project.logging_setup import get_logger

log = get_logger(__name__)


def format_message(context: dict) -> str:
    ti = context.get("task_instance")
    error = str(context.get("exception") or "unknown error")[:300]
    task = f"{getattr(ti, 'dag_id', '?')}.{getattr(ti, 'task_id', '?')}"
    parts = [
        f":red_circle: CDEBite pipeline task FAILED: {task}",
        f"run: {context.get('run_id', '?')}",
        f"attempt: {getattr(ti, 'try_number', '?')}",
        f"error: {error}",
    ]
    log_url = getattr(ti, "log_url", None)
    if log_url:
        parts.append(f"log: {log_url}")
    return "\n".join(parts)


def notify_failure(context: dict) -> None:
    url = os.getenv("ALERT_WEBHOOK_URL")
    if not url:
        log.warning("ALERT_WEBHOOK_URL is not set; failure alert not sent")
        return
    try:
        body = json.dumps({"text": format_message(context)}).encode()
        request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(request, timeout=10)  # noqa: S310 - URL comes from our own config
        log.info("failure alert sent")
    except Exception:  # noqa: BLE001 - never let alerting break the pipeline
        log.exception("could not send the failure alert")