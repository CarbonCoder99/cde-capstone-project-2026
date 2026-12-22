import json
from types import SimpleNamespace

from cde_capstone_project import alerts


def context(error="boom"):
    ti = SimpleNamespace(dag_id="cdebite_daily", task_id="load_s3", try_number=3, log_url="http://airflow/log/1")
    return {"task_instance": ti, "run_id": "scheduled__2026-10-05", "exception": RuntimeError(error)}


def test_message_names_the_task_run_attempt_and_error():
    msg = alerts.format_message(context())
    for fragment in ["cdebite_daily.load_s3", "scheduled__2026-10-05", "attempt: 3", "boom", "http://airflow/log/1"]:
        assert fragment in msg


def test_long_errors_are_truncated():
    assert len(alerts.format_message(context("x" * 5000))) < 700


def test_message_survives_a_missing_task_instance():
    assert "FAILED" in alerts.format_message({})


def test_posts_json_to_the_webhook(monkeypatch):
    sent = {}

    def fake_urlopen(request, timeout):
        sent["url"], sent["body"], sent["timeout"] = request.full_url, json.loads(request.data), timeout

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example/abc")
    monkeypatch.setattr(alerts.urllib.request, "urlopen", fake_urlopen)
    alerts.notify_failure(context())
    assert sent["url"] == "https://hooks.example/abc"
    assert "cdebite_daily.load_s3" in sent["body"]["text"] and sent["timeout"] == 10


def test_without_a_webhook_it_only_logs(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    called = []
    monkeypatch.setattr(alerts.urllib.request, "urlopen", lambda *a, **k: called.append(1))
    alerts.notify_failure(context())
    assert called == []


def test_a_broken_webhook_never_raises(monkeypatch):
    def explode(*a, **k):
        raise OSError("network down")

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example/abc")
    monkeypatch.setattr(alerts.urllib.request, "urlopen", explode)
    alerts.notify_failure(context())  # must not raise