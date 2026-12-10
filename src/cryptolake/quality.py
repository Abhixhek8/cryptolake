"""Data-quality gate that runs on the raw layer BEFORE dbt transformations.

Each check is recorded in ``ops.dq_results``. Checks with severity "error" stop the pipeline;
"warn" checks are recorded but do not block. (dbt tests then guard the modelled layers.)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime

import duckdb

from cryptolake.config import Settings, utcnow

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    name: str
    severity: str  # "error" | "warn"
    passed: bool
    detail: str


def _scalar(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None):
    return con.execute(sql, params or []).fetchone()[0]


def run_checks(con: duckdb.DuckDBPyConnection, settings: Settings, today: date) -> list[CheckResult]:
    r: list[CheckResult] = []

    n = _scalar(con, "SELECT count(*) FROM raw.binance_klines")
    r.append(CheckResult("klines_not_empty", "error", n > 0, f"{n} rows"))

    nulls = _scalar(
        con,
        "SELECT count(*) FROM raw.binance_klines "
        "WHERE symbol IS NULL OR open_time IS NULL OR close IS NULL",
    )
    r.append(CheckResult("klines_no_null_keys", "error", nulls == 0, f"{nulls} rows with NULL key/close"))

    bad = _scalar(
        con,
        "SELECT count(*) FROM raw.binance_klines WHERE "
        "TRY_CAST(close AS DOUBLE) IS NULL OR TRY_CAST(close AS DOUBLE) <= 0 "
        "OR TRY_CAST(high AS DOUBLE) < TRY_CAST(low AS DOUBLE)",
    )
    r.append(CheckResult("klines_price_sanity", "error", bad == 0, f"{bad} rows with non-positive close or high<low"))

    have = {x[0] for x in con.execute("SELECT DISTINCT symbol FROM raw.binance_klines").fetchall()}
    want = {c.binance_symbol for c in settings.coins}
    missing = sorted(want - have)
    r.append(CheckResult("all_symbols_present", "error", not missing, f"missing: {missing or 'none'}"))

    latest = _scalar(con, "SELECT max(CAST(epoch_ms(open_time) AS DATE)) FROM raw.binance_klines")
    stale = (today - latest).days if latest else 10**6
    r.append(
        CheckResult(
            "klines_freshness",
            "error",
            stale <= settings.max_staleness_days,
            f"latest candle {latest}, {stale}d old (limit {settings.max_staleness_days}d)",
        )
    )

    dup = _scalar(
        con,
        "SELECT count(*) - count(DISTINCT (symbol, open_time)) FROM raw.binance_klines",
    )
    r.append(CheckResult("klines_duplicate_rows", "warn", True, f"{dup} duplicate raw rows (expected: overlap re-reads, deduped in staging)"))

    n = _scalar(con, "SELECT count(*) FROM raw.fear_greed")
    oob = _scalar(
        con, "SELECT count(*) FROM raw.fear_greed WHERE TRY_CAST(value AS INT) NOT BETWEEN 0 AND 100 OR TRY_CAST(value AS INT) IS NULL"
    )
    r.append(CheckResult("fear_greed_valid", "error", n > 0 and oob == 0, f"{n} rows, {oob} out of range"))

    n = _scalar(con, "SELECT count(*) FROM raw.fx_rates")
    nonpos = _scalar(con, "SELECT count(*) FROM raw.fx_rates WHERE rate IS NULL OR rate <= 0")
    r.append(CheckResult("fx_rates_valid", "error", n > 0 and nonpos == 0, f"{n} rows, {nonpos} non-positive"))

    n = _scalar(con, "SELECT count(DISTINCT coin_id) FROM raw.coin_markets")
    r.append(CheckResult("coin_markets_coverage", "warn", n >= len(settings.coins), f"{n}/{len(settings.coins)} coins"))
    return r


def record_and_enforce(
    con: duckdb.DuckDBPyConnection, run_id: str, results: list[CheckResult]
) -> None:
    now = utcnow()
    con.executemany(
        "INSERT INTO ops.dq_results VALUES (?, ?, ?, ?, ?, ?)",
        [[run_id, c.name, c.severity, c.passed, c.detail, now] for c in results],
    )
    failed = [c for c in results if not c.passed and c.severity == "error"]
    for c in results:
        log.log(
            logging.INFO if c.passed else logging.ERROR,
            "dq %-24s %s  %s", c.name, "PASS" if c.passed else "FAIL", c.detail,
        )
    if failed:
        raise DataQualityError("; ".join(f"{c.name}: {c.detail}" for c in failed))
