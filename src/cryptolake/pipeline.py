"""Pipeline steps + a plain-Python runner.

The same step functions are used by the CLI (``python -m cryptolake run``) and by the Airflow DAG,
so orchestration is a thin layer on top of testable code.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import uuid
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any

from cryptolake import extract, load, quality
from cryptolake.bronze import BronzeStore
from cryptolake.config import ROOT, Settings, utcnow
from cryptolake.http import RequestsTransport, Transport
from cryptolake.synthetic import SyntheticTransport

log = logging.getLogger(__name__)


def make_now(mode: str, as_of: date | None) -> datetime:
    if mode == "synthetic":
        return datetime.combine(as_of or date.today(), time(12, 0), tzinfo=timezone.utc)
    return datetime.now(timezone.utc)


def make_transport(mode: str, settings: Settings, now: datetime) -> Transport:
    if mode == "synthetic":
        return SyntheticTransport(settings, as_of=now.date())
    if mode == "live":
        return RequestsTransport()
    raise ValueError(f"unknown mode {mode!r} (use 'live' or 'synthetic')")


def new_run_id(now: datetime) -> str:
    return f"{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


# ------------------------------------------------------------------ steps
def step_init(settings: Settings) -> None:
    """Create the warehouse file and raw/ops tables if missing (idempotent)."""
    con = load.connect(settings)
    try:
        load.init_schemas(con)
    finally:
        con.close()


def step_extract(
    source: str, settings: Settings, transport: Transport, now: datetime
) -> list[Path]:
    """Extract one source into bronze. Watermarks are read through a READ-ONLY connection so
    several extract tasks can run in parallel (DuckDB allows many readers, one writer)."""
    store = BronzeStore(settings.bronze_dir, settings.s3_bucket, settings.s3_endpoint_url)
    if not settings.warehouse_path.exists():
        step_init(settings)
    con = load.connect(settings, read_only=True)
    try:
        wm = load.get_watermarks(con)
    finally:
        con.close()
    if source == "binance":
        return extract.binance.extract(transport, store, settings, wm["binance"], now)
    if source == "fear_greed":
        return extract.fear_greed.extract(transport, store, settings, now)
    if source == "fx":
        return extract.fx.extract(transport, store, settings, wm["fx"], now)
    if source == "coingecko":
        return extract.coingecko.extract(transport, store, settings, now)
    raise ValueError(source)


SOURCES = ("binance", "fear_greed", "fx", "coingecko")


def step_load(settings: Settings, run_id: str) -> dict[str, int]:
    con = load.connect(settings)
    try:
        load.init_schemas(con)
        return load.load_new_files(con, settings, run_id)
    finally:
        con.close()


def step_quality(settings: Settings, run_id: str, today: date) -> None:
    con = load.connect(settings)
    try:
        results = quality.run_checks(con, settings, today)
        quality.record_and_enforce(con, run_id, results)
    finally:
        con.close()


def dbt_command(settings: Settings, *args: str) -> list[str]:
    return [
        sys.executable, "-m", "dbt.cli.main", *args,
        "--project-dir", str(settings.dbt_dir),
        "--profiles-dir", str(settings.dbt_dir),
        "--target-path", str(settings.data_dir / "dbt_target"),
        "--log-path", str(settings.data_dir / "dbt_logs"),
    ]


def step_dbt(settings: Settings, command: str = "build") -> None:
    env = {**os.environ, "DBT_DUCKDB_PATH": str(settings.warehouse_path)}
    cmd = dbt_command(settings, command)
    log.info("running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, env=env, cwd=ROOT, text=True, capture_output=True)
    sys.stdout.write(proc.stdout[-6000:])
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr[-2000:])
        raise RuntimeError(f"dbt {command} failed (exit {proc.returncode})")


def step_export_gold(settings: Settings) -> list[Path]:
    """Publish the marts as Parquet: the 'serving' zone of the lake that BI tools / notebooks read."""
    settings.gold_dir.mkdir(parents=True, exist_ok=True)
    con = load.connect(settings, read_only=True)
    out: list[Path] = []
    try:
        tables = [
            r[0] for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='marts' ORDER BY 1"
            ).fetchall()
        ]
        for t in tables:
            path = settings.gold_dir / f"{t}.parquet"
            con.execute(f"COPY (SELECT * FROM marts.{t}) TO '{path}' (FORMAT PARQUET)")
            out.append(path)
    finally:
        con.close()
    log.info("gold: exported %d parquet files", len(out))
    return out


def step_report(settings: Settings, mode: str) -> Path:
    from cryptolake.report import build_report

    return build_report(settings, mode)


# ------------------------------------------------------------------ runner
def _record_run(settings: Settings, run_id: str, mode: str, as_of: date, started: datetime,
                status: str, details: dict[str, Any]) -> None:
    con = load.connect(settings)
    try:
        load.init_schemas(con)
        con.execute("DELETE FROM ops.pipeline_runs WHERE run_id = ?", [run_id])
        con.execute(
            "INSERT INTO ops.pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?)",
            [run_id, mode, as_of, started.replace(tzinfo=None),
             utcnow(), status, json.dumps(details, default=str)],
        )
    finally:
        con.close()


def run_pipeline(
    mode: str = "live",
    as_of: date | None = None,
    settings: Settings | None = None,
    transport: Transport | None = None,
    skip_dbt: bool = False,
    skip_report: bool = False,
) -> str:
    settings = settings or Settings.from_env()
    now = make_now(mode, as_of)
    transport = transport or make_transport(mode, settings, now)
    run_id = new_run_id(now)
    started = datetime.now(timezone.utc)
    details: dict[str, Any] = {}
    log.info("run %s starting (mode=%s, as_of=%s)", run_id, mode, now.date())
    try:
        step_init(settings)
        details["extracted"] = {
            s: len(step_extract(s, settings, transport, now)) for s in SOURCES
        }
        details["loaded_rows"] = step_load(settings, run_id)
        step_quality(settings, run_id, now.date())
        if not skip_dbt:
            step_dbt(settings, "build")
            details["gold_files"] = [p.name for p in step_export_gold(settings)]
            if not skip_report:
                details["report"] = str(step_report(settings, mode))
        _record_run(settings, run_id, mode, now.date(), started, "success", details)
    except Exception as exc:
        details["error"] = f"{type(exc).__name__}: {exc}"
        _record_run(settings, run_id, mode, now.date(), started, "failed", details)
        raise
    log.info("run %s finished OK", run_id)
    return run_id
