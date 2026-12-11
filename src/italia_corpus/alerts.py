"""Best-effort delivery to an optional HTTP webhook."""

import json
import logging
import os
from datetime import UTC, datetime
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)


def send_alert(
    event: str,
    severity: str,
    title: str,
    message: str,
    *,
    details: dict[str, object] | None = None,
) -> None:
    url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in {"https", "http"} or not parsed.hostname:
            raise ValueError("ALERT_WEBHOOK_URL must be an HTTP(S) URL")
        format_name = os.getenv("ALERT_WEBHOOK_FORMAT", "").strip().lower() or "auto"
        if format_name == "auto":
            if (parsed.hostname in {"discord.com", "discordapp.com"}
                    and parsed.path.startswith("/api/webhooks/")):
                format_name = "discord"
            else:
                format_name = "ntfy" if parsed.hostname == "ntfy.sh" else "json"

        content = f"{title}\n{message}"[:1800]
        headers = {"Content-Type": "application/json"}
        if format_name == "discord":
            body = json.dumps({"content": content, "allowed_mentions": {"parse": []}})
        elif format_name == "ntfy":
            body = content
            headers = {"Content-Type": "text/plain; charset=utf-8",
                       "Priority": "4" if severity == "error" else "3"}
        elif format_name == "json":
            body = json.dumps({
                "event": event, "severity": severity, "title": title, "message": message[:1500],
                "timestamp": datetime.now(UTC).isoformat(), "details": details or {},
            })
        else:
            raise ValueError("Unknown ALERT_WEBHOOK_FORMAT")
        with urlopen(Request(url, body.encode("utf-8"), headers, method="POST"), timeout=5):
            pass
    except Exception as exc:
        # Exception messages can contain credentials from the configured webhook URL.
        logger.warning("Cannot send %s alert (%s)", event, type(exc).__name__)
