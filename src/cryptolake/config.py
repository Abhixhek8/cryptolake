"""Central configuration. Everything is overridable through environment variables."""

from __future__ import annotations

import csv
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COIN_SEED = ROOT / "dbt" / "seeds" / "coin_reference.csv"


@dataclass(frozen=True)
class Coin:
    ticker: str
    binance_symbol: str
    coin_id: str
    name: str
    category: str


def load_coins(path: Path = COIN_SEED) -> tuple[Coin, ...]:
    """The dbt seed is the single source of truth for which coins we track."""
    with path.open(newline="") as fh:
        return tuple(
            Coin(r["ticker"], r["binance_symbol"], r["coin_id"], r["name"], r["category"])
            for r in csv.DictReader(fh)
        )


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    start_date: date
    binance_base_url: str
    coingecko_base_url: str
    coingecko_api_key: str | None
    fng_url: str
    fx_base_url: str
    fx_quotes: tuple[str, ...]
    max_staleness_days: int
    s3_bucket: str | None
    s3_endpoint_url: str | None
    coins: tuple[Coin, ...]

    # ---- derived locations -------------------------------------------------
    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse" / "cryptolake.duckdb"

    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "gold"

    @property
    def reports_dir(self) -> Path:
        return self.data_dir / "reports"

    @property
    def dbt_dir(self) -> Path:
        return ROOT / "dbt"

    @property
    def sql_dir(self) -> Path:
        return ROOT / "sql"

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        return cls(
            data_dir=Path(env("CL_DATA_DIR", str(ROOT / "data"))),
            start_date=date.fromisoformat(env("CL_START_DATE", "2021-01-01")),
            binance_base_url=env("BINANCE_BASE_URL", "https://data-api.binance.vision"),
            coingecko_base_url=env("COINGECKO_BASE_URL", "https://api.coingecko.com/api/v3"),
            coingecko_api_key=env("COINGECKO_API_KEY") or None,
            fng_url=env("FNG_URL", "https://api.alternative.me/fng/"),
            fx_base_url=env("FX_BASE_URL", "https://api.frankfurter.app"),
            fx_quotes=tuple(env("FX_QUOTES", "INR,EUR").split(",")),
            max_staleness_days=int(env("CL_MAX_STALENESS_DAYS", "3")),
            s3_bucket=env("S3_BUCKET") or None,
            s3_endpoint_url=env("S3_ENDPOINT_URL") or None,
            coins=load_coins(),
        )


def utcnow():
    """Naive UTC timestamp (what DuckDB TIMESTAMP columns expect), without the deprecated utcnow()."""
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(tzinfo=None)
