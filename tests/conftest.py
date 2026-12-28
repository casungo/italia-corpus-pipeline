"""Isolate unit tests from host-local .env feature flags loaded at import time."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _isolate_local_dotenv_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NORMATTIVA_OPENDATA_CATALOG", raising=False)
