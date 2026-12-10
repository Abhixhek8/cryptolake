"""Offline transport that serves *synthetic* data in the exact response shapes of the real APIs.

Purpose: CI, tests, and demos without internet. Because it plugs in at the HTTP layer, the real
extractor code (pagination, parsing, watermarks) is exercised unchanged.

The data is generated (correlated Brownian motion with volatility regimes; default seed 22 was picked
so the demo path looks like a plausible market cycle) and is NOT
real market data. Pipeline runs in this mode are tagged ``mode='synthetic'`` and reports are
watermarked accordingly.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

import numpy as np

from cryptolake.config import Settings

DAY_MS = 86_400_000
HORIZON_END = date(2028, 12, 31)  # series are generated once to here, then sliced by "today"

# (start price in USD at 2021-01-01, annual LOG drift, annual vol, circulating supply)
PROFILES = {
    "BTC": (29_000.0, 0.15, 0.55, 19_500_000),
    "ETH": (730.0, 0.28, 0.70, 120_000_000),
    "BNB": (38.0, 0.30, 0.70, 150_000_000),
    "SOL": (1.8, 0.45, 0.95, 430_000_000),
    "XRP": (0.23, 0.10, 0.80, 55_000_000_000),
    "ADA": (0.18, 0.12, 0.85, 36_000_000_000),
    "DOGE": (0.0045, 0.20, 1.00, 145_000_000_000),
    "AVAX": (3.5, 0.28, 0.95, 400_000_000),
    "LINK": (10.5, 0.08, 0.85, 600_000_000),
    "LTC": (125.0, 0.00, 0.75, 74_000_000),
}


def _ms(d: date) -> int:
    return int(datetime.combine(d, datetime.min.time(), tzinfo=timezone.utc).timestamp() * 1000)


class SyntheticTransport:
    def __init__(self, settings: Settings, as_of: date, seed: int = 22) -> None:
        self.settings = settings
        self.as_of = as_of
        self.start = settings.start_date
        n_days = (HORIZON_END - self.start).days + 1
        rng = np.random.default_rng(seed)
        tickers = [c.ticker for c in settings.coins]
        k = len(tickers)

        # Market-wide factor with a slowly varying volatility regime -> realistic cross-correlation.
        regime = 0.75 + 0.5 * (np.sin(np.arange(n_days) / 120.0) ** 2) + 0.1 * rng.random(n_days)
        market = rng.standard_normal(n_days) * regime
        self.close: dict[str, np.ndarray] = {}
        self.open: dict[str, np.ndarray] = {}
        self.high: dict[str, np.ndarray] = {}
        self.low: dict[str, np.ndarray] = {}
        self.volume: dict[str, np.ndarray] = {}
        self.trades: dict[str, np.ndarray] = {}
        self.fiat: dict[str, np.ndarray] = {}
        for t in tickers:
            p0, mu, sigma, _ = PROFILES.get(t, (10.0, 0.2, 0.9, 1e9))
            beta = 0.55 + 0.35 * rng.random()
            idio = rng.standard_normal(n_days)
            z = beta * market + np.sqrt(1 - beta**2) * idio * regime
            daily = mu / 365 + sigma / np.sqrt(365) * z  # mu is a log-drift, so no Ito correction
            c = p0 * np.exp(np.cumsum(daily))
            o = np.concatenate([[p0], c[:-1]])
            spread = np.abs(rng.standard_normal(n_days)) * sigma / np.sqrt(365) * 0.6
            self.close[t], self.open[t] = c, o
            self.high[t] = np.maximum(o, c) * (1 + spread)
            self.low[t] = np.minimum(o, c) * (1 - np.minimum(spread, 0.9))
            # Target ~$50M-$1B of daily quote volume, spiking with big moves; convert to base units.
            target_quote = 5e7 * (1 + 19 * rng.random())
            quote = target_quote * np.exp(rng.standard_normal(n_days) * 0.35 + 8 * np.abs(daily))
            self.volume[t] = quote / c
            self.trades[t] = (self.volume[t] * 0.02 + 500).astype(int)
        self.market = market

        # Fear & Greed: smoothed market momentum + noise, clipped to [0, 100].
        mom = np.convolve(market, np.ones(14) / 14, mode="same")
        self.fng = np.clip(50 + 22 * mom * 3 + rng.standard_normal(n_days) * 7, 1, 99).round().astype(int)

        # FX: business days only (like the ECB), slow random walk.
        self.usd_inr = 73.0 + np.cumsum(rng.standard_normal(n_days) * 0.08 + 0.012)
        self.usd_eur = 0.82 + np.cumsum(rng.standard_normal(n_days) * 0.0012)

    # ------------------------------------------------------------------ routing
    def get_json(self, url: str, params: dict | None = None, headers: dict | None = None) -> Any:
        params = params or {}
        if "/klines" in url:
            return self._klines(params)
        if "/coins/markets" in url:
            return self._markets()
        if "/fng" in url:
            return self._fng()
        return self._fx(url, params)

    def _idx(self, d: date) -> int:
        return (d - self.start).days

    # ------------------------------------------------------------------ endpoints
    def _klines(self, p: dict) -> list[list]:
        ticker = next((c.ticker for c in self.settings.coins if c.binance_symbol == p["symbol"]), None)
        if ticker is None:
            return {"code": -1121, "msg": "Invalid symbol."}  # type: ignore[return-value]
        first = max(0, (int(p["startTime"]) - _ms(self.start) + DAY_MS - 1) // DAY_MS)
        last_closed = min(self._idx(self.as_of) - 1, len(self.close[ticker]) - 1)
        end_idx = min(last_closed, (int(p["endTime"]) - _ms(self.start)) // DAY_MS)
        out = []
        for i in range(int(first), int(end_idx) + 1):
            if len(out) >= int(p.get("limit", 1000)):
                break
            open_ms = _ms(self.start) + i * DAY_MS
            vol = float(self.volume[ticker][i])
            px = float(self.close[ticker][i])
            out.append([
                open_ms, f"{self.open[ticker][i]:.8f}", f"{self.high[ticker][i]:.8f}",
                f"{self.low[ticker][i]:.8f}", f"{px:.8f}", f"{vol:.8f}", open_ms + DAY_MS - 1,
                f"{vol * px:.8f}", int(self.trades[ticker][i]), f"{vol * 0.5:.8f}",
                f"{vol * px * 0.5:.8f}", "0",
            ])
        return out

    def _fng(self) -> dict:
        def cls(v: int) -> str:
            return ("Extreme Fear" if v <= 24 else "Fear" if v <= 46 else "Neutral" if v <= 54
                    else "Greed" if v <= 75 else "Extreme Greed")
        top = min(self._idx(self.as_of), len(self.fng) - 1)
        data = []
        for i in range(top, -1, -1):  # real API returns newest first
            d = self.start + timedelta(days=i)
            v = int(self.fng[i])
            data.append({"value": str(v), "value_classification": cls(v),
                         "timestamp": str(int(_ms(d) / 1000)), "time_until_update": "0"})
        return {"name": "Fear and Greed Index", "data": data, "metadata": {"error": None}}

    def _fx(self, url: str, p: dict) -> dict:
        span = url.rsplit("/", 1)[-1]
        s, e = (date.fromisoformat(x) for x in span.split(".."))
        quotes = p.get("to", "INR,EUR").split(",")
        rates: dict[str, dict[str, float]] = {}
        d = s
        while d <= min(e, self.as_of):
            if d.weekday() < 5 and d >= self.start:
                i = self._idx(d)
                row = {}
                if "INR" in quotes:
                    row["INR"] = round(float(self.usd_inr[i]), 4)
                if "EUR" in quotes:
                    row["EUR"] = round(float(self.usd_eur[i]), 4)
                rates[d.isoformat()] = row
            d += timedelta(days=1)
        return {"amount": 1.0, "base": "USD", "start_date": s.isoformat(),
                "end_date": e.isoformat(), "rates": rates}

    def _markets(self) -> list[dict]:
        i = min(self._idx(self.as_of) - 1, len(self.fng) - 1)
        rows = []
        for c in self.settings.coins:
            price = float(self.close[c.ticker][i])
            supply = float(PROFILES.get(c.ticker, (0, 0, 0, 1e9))[3])
            prev = float(self.close[c.ticker][i - 1])
            rows.append({
                "id": c.coin_id, "symbol": c.ticker.lower(), "name": c.name,
                "current_price": price, "market_cap": price * supply,
                "total_volume": float(self.volume[c.ticker][i] * price),
                "circulating_supply": supply, "ath": float(self.close[c.ticker][: i + 1].max()),
                "price_change_percentage_24h": (price / prev - 1) * 100,
            })
        rows.sort(key=lambda r: -r["market_cap"])
        for rank, r in enumerate(rows, 1):  # rank within the tracked universe
            r["market_cap_rank"] = rank
        return rows
