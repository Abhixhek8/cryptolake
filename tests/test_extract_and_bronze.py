import json
from datetime import datetime, timezone

import pytest

from cryptolake.bronze import BronzeStore
from cryptolake.extract import binance, fx
from cryptolake.http import ExtractError
from cryptolake.synthetic import SyntheticTransport

DAY = binance.DAY_MS


class CountingTransport:
    """Wraps a transport and records requests so we can assert on pagination."""

    def __init__(self, inner):
        self.inner, self.requests = inner, []

    def get_json(self, url, params=None, headers=None):
        self.requests.append((url, params))
        return self.inner.get_json(url, params, headers)


def test_binance_paginates_and_only_returns_closed_candles(settings, as_of):
    t = CountingTransport(SyntheticTransport(settings, as_of))
    now = datetime(as_of.year, as_of.month, as_of.day, 12, tzinfo=timezone.utc)
    start = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    end = binance.utc_midnight_ms(now) - 1
    rows = binance.fetch_symbol(t, settings.binance_base_url, "BTCUSDT", start, end, limit=100)

    assert len(t.requests) > 2  # forced multiple pages with limit=100
    opens = [r[0] for r in rows]
    assert opens == sorted(set(opens))  # no duplicates, strictly increasing
    assert all(b - a == DAY for a, b in zip(opens, opens[1:]))  # contiguous days
    assert opens[-1] + DAY - 1 <= end  # today's still-open candle excluded


def test_binance_error_payload_raises(settings, as_of):
    t = SyntheticTransport(settings, as_of)
    with pytest.raises(ExtractError, match="Invalid symbol"):
        binance.fetch_symbol(t, settings.binance_base_url, "NOPEUSDT", 0, 10**13)


def test_incremental_extract_resumes_from_watermark(settings, as_of, tmp_path):
    store = BronzeStore(tmp_path / "bronze")
    t = SyntheticTransport(settings, as_of)
    now = datetime(as_of.year, as_of.month, as_of.day, 12, tzinfo=timezone.utc)
    last_stored = binance.utc_midnight_ms(now) - 5 * DAY  # pretend we already have up to 5 days ago
    paths = binance.extract(t, store, settings, {c.binance_symbol: last_stored for c in settings.coins}, now)
    assert len(paths) == len(settings.coins)
    rows = json.loads(paths[0].read_text())["payload"]
    assert rows[0][0] == last_stored  # re-reads the watermark day (self-healing overlap)
    assert len(rows) == 5  # watermark day + 4 newer closed days


def test_fx_windows_cover_range_without_gaps_or_overlap():
    from datetime import date

    ws = list(fx.windows(date(2024, 1, 1), date(2024, 12, 31)))
    assert ws[0][0] == date(2024, 1, 1) and ws[-1][1] == date(2024, 12, 31)
    assert all((b[0] - a[1]).days == 1 for a, b in zip(ws, ws[1:]))
    assert all((e - s).days < fx.WINDOW_DAYS for s, e in ws)


def test_bronze_write_is_atomic_envelope_and_mirrors_to_s3(tmp_path):
    class StubS3:
        uploaded = []

        def upload_file(self, filename, bucket, key):
            self.uploaded.append((bucket, key))

    s3 = StubS3()
    store = BronzeStore(tmp_path, s3_bucket="b", s3_client=s3)
    p = store.write("src", "name", [1, 2], request={"k": "v"},
                    now=datetime(2024, 5, 1, 3, 4, 5, tzinfo=timezone.utc))
    env = json.loads(p.read_text())
    assert env["payload"] == [1, 2] and env["meta"]["request"] == {"k": "v"}
    assert "ingest_date=2024-05-01" in p.as_posix()
    assert not list(tmp_path.rglob("*.tmp"))  # no leftover temp files
    assert s3.uploaded == [("b", "bronze/src/ingest_date=2024-05-01/" + p.name)]
