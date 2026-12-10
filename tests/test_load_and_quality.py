from datetime import datetime, timezone

import pytest

from cryptolake import load, pipeline, quality
from cryptolake.synthetic import SyntheticTransport


def extract_all(settings, as_of):
    now = pipeline.make_now("synthetic", as_of)
    t = SyntheticTransport(settings, as_of)
    for s in pipeline.SOURCES:
        pipeline.step_extract(s, settings, t, now)
    return now


def test_load_is_idempotent_and_logged(settings, as_of):
    extract_all(settings, as_of)
    first = pipeline.step_load(settings, "run-1")
    assert first["binance_klines"] > 0
    assert pipeline.step_load(settings, "run-2") == {}  # nothing new -> nothing loaded

    con = load.connect(settings, read_only=True)
    n_files, logged_rows = con.execute("select count(*), sum(rows_loaded) from ops.load_log").fetchone()
    raw_rows = sum(con.execute(f"select count(*) from raw.{t}").fetchone()[0]
                   for t in ("binance_klines", "fear_greed", "fx_rates", "coin_markets"))
    assert logged_rows == raw_rows and n_files > 4
    con.close()


def test_watermarks_advance_after_load(settings, as_of):
    extract_all(settings, as_of)
    pipeline.step_load(settings, "r")
    con = load.connect(settings)
    wm = load.get_watermarks(con)
    con.close()
    assert set(wm["binance"]) == {c.binance_symbol for c in settings.coins}
    assert wm["fx"] is not None and wm["fx"] <= as_of


def test_quality_passes_on_clean_data(settings, as_of):
    extract_all(settings, as_of)
    pipeline.step_load(settings, "r")
    pipeline.step_quality(settings, "r", as_of)  # must not raise
    con = load.connect(settings, read_only=True)
    assert con.execute("select count(*) from ops.dq_results where run_id='r' and not passed").fetchone()[0] == 0
    con.close()


@pytest.mark.parametrize(
    "corruption, expected",
    [
        ("update raw.binance_klines set close = '-5' where rowid = 0", "klines_price_sanity"),
        ("delete from raw.binance_klines where symbol = 'SOLUSDT'", "all_symbols_present"),
        ("update raw.fear_greed set value = '250' where rowid < 3", "fear_greed_valid"),
        ("update raw.fx_rates set rate = 0 where rowid < 3", "fx_rates_valid"),
    ],
)
def test_quality_gate_blocks_corrupted_data(settings, as_of, corruption, expected):
    extract_all(settings, as_of)
    pipeline.step_load(settings, "r")
    con = load.connect(settings)
    con.execute(corruption)
    con.close()
    with pytest.raises(quality.DataQualityError, match=expected):
        pipeline.step_quality(settings, "r", as_of)


def test_quality_gate_flags_stale_data(settings, as_of):
    extract_all(settings, as_of)
    pipeline.step_load(settings, "r")
    from datetime import timedelta

    with pytest.raises(quality.DataQualityError, match="klines_freshness"):
        pipeline.step_quality(settings, "r", as_of + timedelta(days=30))
