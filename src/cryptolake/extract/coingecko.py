"""CoinGecko /coins/markets: a *point-in-time* snapshot (rank, market cap, supply, ATH).

Because the API only returns "now", we snapshot daily and let dbt build a Type-2
slowly-changing dimension (snapshot) so history of rank changes is preserved.
"""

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
    headers = {"x-cg-demo-api-key": settings.coingecko_api_key} if settings.coingecko_api_key else None
    body = transport.get_json(
        f"{settings.coingecko_base_url}/coins/markets",
        {
            "vs_currency": "usd",
            "ids": ",".join(c.coin_id for c in settings.coins),
            "order": "market_cap_desc",
            "per_page": 250,
            "page": 1,
            "sparkline": "false",
        },
        headers,
    )
    if not isinstance(body, list):
        raise ExtractError(f"CoinGecko unexpected payload: {str(body)[:200]}")
    log.info("coingecko: %d coins", len(body))
    return [
        store.write(
            "coin_markets",
            "markets",
            body,
            request={"snapshot_date": str(now.date()), "ids": [c.coin_id for c in settings.coins]},
            now=now,
        )
    ]
