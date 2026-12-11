import json
from datetime import datetime
from unittest.mock import patch
from urllib.error import URLError

import pytest

from italia_corpus.alerts import send_alert


@pytest.mark.parametrize(("url", "override"), [
    ("https://discord.com/api/webhooks/123/token", "auto"),
    ("https://discordapp.com/api/webhooks/123/token", "auto"),
    ("https://example.test/discord-proxy", "discord"),
])
def test_discord_alert(monkeypatch, url, override):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
    monkeypatch.setenv("ALERT_WEBHOOK_FORMAT", override)
    with patch("italia_corpus.alerts.urlopen") as post:
        send_alert("snapshot_failed", "error", "Snapshot failed", "@everyone " + "x" * 2000)
    request, = post.call_args.args
    assert request.method == "POST"
    assert request.full_url == url
    assert post.call_args.kwargs == {"timeout": 5}
    payload = json.loads(request.data)
    assert payload["content"].startswith("Snapshot failed\n@everyone ")
    assert len(payload["content"]) <= 2000
    assert payload["allowed_mentions"] == {"parse": []}


@pytest.mark.parametrize(("host", "override", "severity", "priority"), [
    ("ntfy.sh", "auto", "error", "4"),
    ("ntfy.example.test", "ntfy", "warning", "3"),
])
def test_ntfy_alert(monkeypatch, host, override, severity, priority):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", f"https://{host}/topic")
    monkeypatch.setenv("ALERT_WEBHOOK_FORMAT", override)
    with patch("italia_corpus.alerts.urlopen") as post:
        send_alert("snapshot_failed", severity, "Snapshot", "Qualità")
    request, = post.call_args.args
    assert request.headers == {"Content-type": "text/plain; charset=utf-8", "Priority": priority}
    assert request.data.decode() == "Snapshot\nQualità"


def test_generic_alert(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://discord.com.example.test/api/webhooks/123")
    monkeypatch.delenv("ALERT_WEBHOOK_FORMAT", raising=False)
    with patch("italia_corpus.alerts.urlopen") as post:
        send_alert("collection_fallback", "warning", "Fallback", "Retained", details={"acts": 3})
    request, = post.call_args.args
    assert request.headers["Content-type"] == "application/json"
    payload = json.loads(request.data)
    assert datetime.fromisoformat(payload.pop("timestamp")).utcoffset().total_seconds() == 0
    assert payload == {"event": "collection_fallback", "severity": "warning",
                       "title": "Fallback", "message": "Retained", "details": {"acts": 3}}


@pytest.mark.parametrize("error", [URLError("secret-url"), TimeoutError("secret-url")])
def test_unreachable_webhook_only_logs_a_warning(monkeypatch, caplog, error):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://example.test/token")
    with patch("italia_corpus.alerts.urlopen", side_effect=error):
        send_alert("snapshot_failed", "error", "Snapshot failed", "Error")
    assert "Cannot send snapshot_failed alert" in caplog.text
    assert "secret-url" not in caplog.text
    assert "/token" not in caplog.text


@pytest.mark.parametrize("url", ["", "file:///etc/hosts", "http://[invalid"])
def test_unset_or_invalid_webhook_does_not_send(monkeypatch, url):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
    with patch("italia_corpus.alerts.urlopen") as post:
        send_alert("snapshot_failed", "error", "Snapshot failed", "Error")
    post.assert_not_called()
