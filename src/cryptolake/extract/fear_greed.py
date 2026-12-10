"""Crypto Fear & Greed Index (alternative.me). Free, no key. limit=0 returns the full history."""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path

from cryptolake.bronze import BronzeStore
from cryptolake.config import Settings
from cryptolake.http import ExtractError, Transport

log = logging.getLogger(__name__)


def extract(
    transport: Transport, store: BronzeStore, settings: Settings, now: datetime
) -> list[Path]:
    body = transport.get_json(settings.fng_url, {"limit": 0, "format": "json"})
    err = (body.get("metadata") or {}).get("error") if isinstance(body, dict) else "bad payload"
    if err or "data" not in body:
        raise ExtractError(f"Fear & Greed API error: {err or body}")
    log.info("fear_greed: %d daily values", len(body["data"]))
    return [store.write("fear_greed", "fng", body["data"], request={"limit": 0}, now=now)]
