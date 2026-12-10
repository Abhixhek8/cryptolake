"""Airflow DAG: daily CryptoLake ELT.

    init_warehouse
         |
    extract[binance | fear_greed | fx | coingecko]   <- dynamic task mapping, runs in parallel
         |
    load_raw -> quality_gate -> dbt_build -> export_gold -> build_report

Every task is a thin wrapper around a function in ``cryptolake.pipeline``, so the exact same logic
runs from the CLI (`python -m cryptolake run`), from tests, and here.

Config via env: CL_MODE=live|synthetic (default live).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task

from cryptolake import pipeline
from cryptolake.config import Settings

MODE = os.getenv("CL_MODE", "live")


def _now() -> datetime:
    # live: wall-clock; synthetic demo: pretend today is CL_AS_OF (default: real today)
    as_of = os.getenv("CL_AS_OF")
    return pipeline.make_now(MODE, datetime.fromisoformat(as_of).date() if as_of else None)


@dag(
    dag_id="cryptolake_daily",
    description="Crypto market ELT: APIs -> bronze lake -> DuckDB -> dbt -> gold parquet + report",
    schedule="30 0 * * *",  # 00:30 UTC, shortly after the daily candle closes
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,  # DuckDB is single-writer: never overlap runs
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "retry_exponential_backoff": True},
    tags=["data-engineering", "elt", "dbt", "duckdb"],
)
def cryptolake_daily():
    @task
    def init_warehouse() -> None:
        pipeline.step_init(Settings.from_env())

    @task(max_active_tis_per_dag=4)
    def extract(source: str) -> int:
        settings, now = Settings.from_env(), _now()
        paths = pipeline.step_extract(source, settings, pipeline.make_transport(MODE, settings, now), now)
        return len(paths)

    @task(trigger_rule="all_success")
    def load_raw(run_id: str | None = None, **context) -> dict[str, int]:
        return pipeline.step_load(Settings.from_env(), context["run_id"])

    @task
    def quality_gate(**context) -> None:
        pipeline.step_quality(Settings.from_env(), context["run_id"], _now().date())

    @task
    def dbt_build() -> None:
        pipeline.step_dbt(Settings.from_env(), "build")

    @task
    def export_gold() -> list[str]:
        return [p.name for p in pipeline.step_export_gold(Settings.from_env())]

    @task
    def build_report() -> str:
        return str(pipeline.step_report(Settings.from_env(), MODE))

    extracted = extract.expand(source=list(pipeline.SOURCES))
    (
        init_warehouse()
        >> extracted
        >> load_raw()
        >> quality_gate()
        >> dbt_build()
        >> export_gold()
        >> build_report()
    )


cryptolake_daily()
