"""USD -> INR/EUR reference rates from Frankfurter (ECB data, business days only, free, no key).

Long time-series ranges are served at coarser granularity by this API, so we request
small windows (<= 80 days) to always receive daily points.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from pathlib import Path

from cryptolake.bronze import BronzeStore
from cryptolake.config import Settings
from cryptolake.http import ExtractError, Transport

log = logging.getLogger(__name__)

WINDOW_DAYS = 80


def windows(start: date, end: date, size: int = WINDOW_DAYS):
    cur = start
    while cur <= end:
        stop = min(cur + timedelta(days=size - 1), end)
        yield cur, stop
        cur = stop + timedelta(days=1)


def extract(
    transport: Transport,
    store: BronzeStore,
    settings: Settings,
    watermark: date | None,
    now: datetime,
) -> list[Path]:
    end = now.date()
    # Overlap by 7 days so late ECB corrections are picked up; staging dedupes.
    start = max(settings.start_date, watermark - timedelta(days=7)) if watermark else settings.start_date
    written: list[Path] = []
    for w_start, w_end in windows(start, end):
        body = transport.get_json(
            f"{settings.fx_base_url}/{w_start}..{w_end}",
            {"from": "USD", "to": ",".join(settings.fx_quotes)},
        )
        if not isinstance(body, dict) or "rates" not in body:
            raise ExtractError(f"Frankfurter unexpected payload for {w_start}..{w_end}: {body}")
        if not body["rates"]:
            continue
        written.append(
            store.write(
                "fx_rates",
                f"usd_{w_start}_{w_end}",
                body,
                request={"from": "USD", "to": list(settings.fx_quotes), "start": str(w_start), "end": str(w_end)},
                now=now,
            )
        )
    log.info("fx: %d window files", len(written))
    return written
