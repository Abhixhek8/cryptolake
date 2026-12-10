from cryptolake.synthetic import SyntheticTransport


def test_klines_match_binance_schema_and_ohlc_invariants(settings, as_of):
    t = SyntheticTransport(settings, as_of)
    rows = t.get_json("https://x/api/v3/klines", {
        "symbol": "ETHUSDT", "interval": "1d", "startTime": 0, "endTime": 10**13, "limit": 1000})
    assert rows and all(len(r) == 12 for r in rows)
    for r in rows:
        o, h, l, c = (float(x) for x in r[1:5])
        assert l <= min(o, c) and h >= max(o, c) and l > 0
        assert r[6] - r[0] == 86_400_000 - 1
        assert isinstance(r[1], str) and isinstance(r[8], int)  # strings for prices, int trade count


def test_deterministic_and_prefix_stable_across_as_of_dates(settings, as_of):
    """Re-running on a later day must not rewrite history (what incremental loads rely on)."""
    from datetime import timedelta

    p = {"symbol": "BTCUSDT", "startTime": 0, "endTime": 10**13, "limit": 1000}
    a = SyntheticTransport(settings, as_of).get_json("https://x/klines", p)
    b = SyntheticTransport(settings, as_of + timedelta(days=10)).get_json("https://x/klines", p)
    assert len(b) == len(a) + 10 and b[: len(a)] == a


def test_fx_has_business_days_only_and_fng_is_newest_first(settings, as_of):
    t = SyntheticTransport(settings, as_of)
    fx = t.get_json("https://x/2024-03-01..2024-03-31", {"from": "USD", "to": "INR,EUR"})
    from datetime import date

    assert fx["rates"] and all(date.fromisoformat(d).weekday() < 5 for d in fx["rates"])
    fng = t.get_json("https://x/fng/", {})["data"]
    assert int(fng[0]["timestamp"]) > int(fng[-1]["timestamp"])
    assert all(0 <= int(x["value"]) <= 100 for x in fng)
