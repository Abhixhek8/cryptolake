"""Binance public market-data API: daily OHLCV candles ("klines"). No API key needed.

Docs: GET /api/v3/klines  (max 1000 rows per call, so we paginate).
Extraction is *incremental*: we resume from the per-symbol watermark held in the warehouse.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

from cryptolake.bronze import BronzeStore
from cryptolake.config import Settings
from cryptolake.http import ExtractError, Transport

log = logging.getLogger(__name__)

DAY_MS = 86_400_000
PAGE_LIMIT = 1000


def utc_midnight_ms(now: datetime) -> int:
    ms = int(now.astimezone(timezone.utc).timestamp() * 1000)
    return ms - ms % DAY_MS


def fetch_symbol(
    transport: Transport,
    base_url: str,
    symbol: str,
    start_ms: int,
    end_ms: int,
    limit: int = PAGE_LIMIT,
) -> list[list]:
    """Page through klines for [start_ms, end_ms]; returns the raw array-of-arrays."""
    url = f"{base_url}/api/v3/klines"
    out: list[list] = []
    cursor = start_ms
    while cursor <= end_ms:
        batch = transport.get_json(
            url,
            {
                "symbol": symbol,
                "interval": "1d",
                "startTime": cursor,
                "endTime": end_ms,
                "limit": limit,
            },
        )
        if isinstance(batch, dict):  # Binance reports errors as {"code": -1121, "msg": "..."}
            raise ExtractError(f"Binance error for {symbol}: {batch}")
        if not batch:
            break
        out.extend(batch)
        next_cursor = int(batch[-1][6]) + 1  # close_time + 1ms
        if next_cursor <= cursor or len(batch) < limit:
            break
        cursor = next_cursor
    return out


def extract(
    transport: Transport,
    store: BronzeStore,
    settings: Settings,
    watermarks: dict[str, int],
    now: datetime,
) -> list[Path]:
    start_default = int(
        datetime.combine(settings.start_date, datetime.min.time(), tzinfo=timezone.utc).timestamp()
        * 1000
    )
    # Only *closed* candles: stop just before today's UTC midnight.
    end_ms = utc_midnight_ms(now) - 1
    written: list[Path] = []
    for coin in settings.coins:
        sym = coin.binance_symbol
        last = watermarks.get(sym)
        # Re-read the last stored day on purpose (self-healing); the staging layer dedupes.
        start_ms = last if last is not None else start_default
        if start_ms > end_ms:
            log.info("binance %s: up to date", sym)
            continue
        rows = fetch_symbol(transport, settings.binance_base_url, sym, start_ms, end_ms)
        if not rows:
            log.warning("binance %s: no rows returned for window", sym)
            continue
        written.append(
            store.write(
                "binance_klines",
                sym,
                rows,
                request={"symbol": sym, "interval": "1d", "start_ms": start_ms, "end_ms": end_ms},
                now=now,
            )
        )
        log.info("binance %s: %d candles", sym, len(rows))
    return written
