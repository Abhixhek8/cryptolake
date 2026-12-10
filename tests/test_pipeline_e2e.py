"""End-to-end: bronze -> raw -> dbt build (75+ models/tests) -> gold parquet -> HTML report.

Runs the whole pipeline twice (second run is a later 'day') to prove incremental behaviour.
"""

from datetime import date, timedelta
from pathlib import Path

import pytest

from cryptolake import load, pipeline

pytestmark = pytest.mark.e2e


@pytest.fixture
def two_runs(settings, as_of):
    pipeline.run_pipeline("synthetic", as_of, settings)
    con = load.connect(settings, read_only=True)
    before = con.execute("select count(*) from marts.fct_daily_prices").fetchone()[0]
    con.close()
    pipeline.run_pipeline("synthetic", as_of + timedelta(days=3), settings)
    return before


def q(settings, sql):
    con = load.connect(settings, read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_full_pipeline_outputs(settings, two_runs):
    n_coins = len(settings.coins)

    # Incremental: exactly 3 new days per coin were added, with no duplicates.
    after = q(settings, "select count(*) from marts.fct_daily_prices")[0][0]
    assert after == two_runs + 3 * n_coins
    assert q(settings, "select count(*) - count(distinct (ticker, price_date)) from marts.fct_daily_prices")[0][0] == 0

    # Incremental run extracted only the new window (watermark), not the whole history.
    rows_last = q(settings, "select rows_loaded from ops.load_log where source='binance_klines' order by loaded_at desc limit 1")[0][0]
    assert rows_last <= 5

    # Both runs recorded as successful; DQ results persisted.
    assert [r[0] for r in q(settings, "select status from ops.pipeline_runs order by started_at")] == ["success"] * 2
    assert q(settings, "select count(*) from ops.dq_results")[0][0] > 10

    # SCD2 snapshot: one *current* row per coin, no duplicate current versions.
    assert q(settings, "select count(*) from marts.dim_coin_rank_history where is_current")[0][0] == n_coins

    # Indicators sane: RSI in range, drawdown <= 0, SMA200 warm-up honoured.
    assert q(settings, "select count(*) from marts.fct_daily_metrics where rsi_14 < 0 or rsi_14 > 100 or drawdown > 0")[0][0] == 0
    assert q(settings, "select count(*) from marts.fct_daily_metrics where sma_200 is not null and ticker='BTC'")[0][0] > 0

    # Gold zone + report were produced.
    gold = Path(settings.gold_dir)
    assert {p.stem for p in gold.glob("*.parquet")} >= {"fct_daily_prices", "mart_sentiment_summary"}
    report = (settings.reports_dir / "report.html").read_text()
    assert "SYNTHETIC DATA" in report and report.count("data:image/png;base64") >= 5


def test_analysis_sql_pack_runs_and_returns_rows(settings, as_of):
    pipeline.run_pipeline("synthetic", as_of, settings, skip_report=True)
    files = sorted(settings.sql_dir.glob("analysis/*.sql"))
    assert len(files) >= 8
    con = load.connect(settings, read_only=True)
    for f in files:
        df = con.execute(f.read_text()).fetchdf()
        assert len(df) > 0, f"{f.name} returned no rows"
    con.close()


def test_failed_quality_gate_stops_before_dbt_and_is_recorded(settings, as_of):
    from cryptolake.quality import DataQualityError

    class Broken:
        def __init__(self, inner):
            self.inner = inner

        def get_json(self, url, params=None, headers=None):
            if "/fng" in url:
                data = self.inner.get_json(url, params, headers)
                data["data"][0]["value"] = "999"  # impossible index value
                return data
            return self.inner.get_json(url, params, headers)

    from cryptolake.synthetic import SyntheticTransport

    with pytest.raises(DataQualityError, match="fear_greed_valid"):
        pipeline.run_pipeline("synthetic", as_of, settings, transport=Broken(SyntheticTransport(settings, as_of)))
    status = q(settings, "select status, details from ops.pipeline_runs")[0]
    assert status[0] == "failed" and "fear_greed_valid" in status[1]
    assert not q(settings, "select 1 from information_schema.schemata where schema_name='marts'")  # dbt never ran
