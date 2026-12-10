"""Load bronze files into the DuckDB `raw` schema (the "L" in ELT).

* Raw tables keep source values as-is (prices stay VARCHAR) - casting is dbt's job.
* Loading is idempotent: each bronze file is loaded once, tracked in ``ops.load_log``,
  and each file is loaded inside a transaction (all rows + log entry, or nothing).
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime
from pathlib import Path
from typing import Callable

import duckdb
import pandas as pd

from cryptolake.config import Settings, utcnow

log = logging.getLogger(__name__)

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS raw.binance_klines (
    symbol VARCHAR, open_time BIGINT, open VARCHAR, high VARCHAR, low VARCHAR, close VARCHAR,
    volume VARCHAR, close_time BIGINT, quote_volume VARCHAR, trade_count BIGINT,
    taker_buy_base_volume VARCHAR, taker_buy_quote_volume VARCHAR,
    _source_file VARCHAR, _ingested_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS raw.fear_greed (
    value VARCHAR, value_classification VARCHAR, ts BIGINT,
    _source_file VARCHAR, _ingested_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS raw.fx_rates (
    rate_date VARCHAR, base_currency VARCHAR, quote_currency VARCHAR, rate DOUBLE,
    _source_file VARCHAR, _ingested_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS raw.coin_markets (
    snapshot_date VARCHAR, coin_id VARCHAR, symbol VARCHAR, name VARCHAR,
    current_price DOUBLE, market_cap DOUBLE, market_cap_rank INTEGER, total_volume DOUBLE,
    circulating_supply DOUBLE, ath DOUBLE, price_change_percentage_24h DOUBLE,
    _source_file VARCHAR, _ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ops.load_log (
    source_file VARCHAR PRIMARY KEY, source VARCHAR, rows_loaded BIGINT,
    loaded_at TIMESTAMP, run_id VARCHAR
);
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id VARCHAR PRIMARY KEY, mode VARCHAR, as_of DATE, started_at TIMESTAMP,
    finished_at TIMESTAMP, status VARCHAR, details VARCHAR
);
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id VARCHAR, check_name VARCHAR, severity VARCHAR, passed BOOLEAN,
    detail VARCHAR, checked_at TIMESTAMP
);
"""


def connect(settings: Settings, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(settings.warehouse_path), read_only=read_only)


def init_schemas(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)


def get_watermarks(con: duckdb.DuckDBPyConnection) -> dict:
    binance = dict(
        con.execute("SELECT symbol, max(open_time) FROM raw.binance_klines GROUP BY 1").fetchall()
    )
    fx = con.execute("SELECT max(CAST(rate_date AS DATE)) FROM raw.fx_rates").fetchone()[0]
    return {"binance": binance, "fx": fx}


# ---------------------------------------------------------------- parsers
def _meta(envelope: dict, rel: str) -> dict:
    return {
        "_source_file": rel,
        "_ingested_at": pd.Timestamp(envelope["meta"]["ingested_at"]),
    }


def parse_binance(env: dict, rel: str) -> pd.DataFrame:
    symbol = env["meta"]["request"]["symbol"]
    cols = [
        "symbol", "open_time", "open", "high", "low", "close", "volume", "close_time",
        "quote_volume", "trade_count", "taker_buy_base_volume", "taker_buy_quote_volume",
    ]
    rows = [
        (symbol, int(r[0]), r[1], r[2], r[3], r[4], r[5], int(r[6]), r[7], int(r[8]), r[9], r[10])
        for r in env["payload"]
    ]
    return pd.DataFrame(rows, columns=cols).assign(**_meta(env, rel))


def parse_fear_greed(env: dict, rel: str) -> pd.DataFrame:
    rows = [(str(r["value"]), r["value_classification"], int(r["timestamp"])) for r in env["payload"]]
    return pd.DataFrame(rows, columns=["value", "value_classification", "ts"]).assign(**_meta(env, rel))


def parse_fx(env: dict, rel: str) -> pd.DataFrame:
    body = env["payload"]
    rows = [
        (d, body["base"], quote, float(rate))
        for d, rates in body["rates"].items()
        for quote, rate in rates.items()
    ]
    return pd.DataFrame(
        rows, columns=["rate_date", "base_currency", "quote_currency", "rate"]
    ).assign(**_meta(env, rel))


def parse_coin_markets(env: dict, rel: str) -> pd.DataFrame:
    snap = env["meta"]["request"]["snapshot_date"]
    rows = [
        (
            snap, r["id"], r["symbol"], r["name"], r.get("current_price"), r.get("market_cap"),
            r.get("market_cap_rank"), r.get("total_volume"), r.get("circulating_supply"),
            r.get("ath"), r.get("price_change_percentage_24h"),
        )
        for r in env["payload"]
    ]
    cols = [
        "snapshot_date", "coin_id", "symbol", "name", "current_price", "market_cap",
        "market_cap_rank", "total_volume", "circulating_supply", "ath",
        "price_change_percentage_24h",
    ]
    return pd.DataFrame(rows, columns=cols).assign(**_meta(env, rel))


PARSERS: dict[str, tuple[str, Callable[[dict, str], pd.DataFrame]]] = {
    "binance_klines": ("raw.binance_klines", parse_binance),
    "fear_greed": ("raw.fear_greed", parse_fear_greed),
    "fx_rates": ("raw.fx_rates", parse_fx),
    "coin_markets": ("raw.coin_markets", parse_coin_markets),
}


def load_new_files(
    con: duckdb.DuckDBPyConnection, settings: Settings, run_id: str
) -> dict[str, int]:
    """Load every bronze file not yet in ops.load_log. Returns rows loaded per source."""
    already = {r[0] for r in con.execute("SELECT source_file FROM ops.load_log").fetchall()}
    stats: dict[str, int] = {}
    for source, (table, parser) in PARSERS.items():
        for path in sorted((settings.bronze_dir / source).glob("ingest_date=*/*.json")):
            rel = path.relative_to(settings.bronze_dir).as_posix()
            if rel in already:
                continue
            df = parser(json.loads(path.read_text()), rel)
            con.execute("BEGIN")
            try:
                if len(df):
                    con.register("_incoming", df)
                    con.execute(f"INSERT INTO {table} BY NAME SELECT * FROM _incoming")
                    con.unregister("_incoming")
                con.execute(
                    "INSERT INTO ops.load_log VALUES (?, ?, ?, ?, ?)",
                    [rel, source, len(df), utcnow(), run_id],
                )
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            stats[source] = stats.get(source, 0) + len(df)
    log.info("load: %s", stats or "nothing new")
    return stats
