import pytest
import requests

from cryptolake.http import ExtractError, RequestsTransport


class FakeResp:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._body, self.headers, self.text = status, body, headers or {}, "x"

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls, self.headers = list(responses), 0, {}

    def get(self, url, **kw):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def make(responses, retries=3):
    sleeps = []
    t = RequestsTransport(retries=retries, session=FakeSession(responses), sleep=sleeps.append)
    return t, sleeps


def test_success_first_try():
    t, sleeps = make([FakeResp(200, {"ok": 1})])
    assert t.get_json("u") == {"ok": 1}
    assert sleeps == []


def test_retries_on_429_and_honours_retry_after():
    t, sleeps = make([FakeResp(429, headers={"Retry-After": "7"}), FakeResp(200, [1])])
    assert t.get_json("u") == [1]
    assert sleeps == [7.0]


def test_retries_on_5xx_and_network_errors_with_backoff():
    t, sleeps = make([FakeResp(503), requests.ConnectionError("boom"), FakeResp(200, {"a": 1})])
    assert t.get_json("u") == {"a": 1}
    assert len(sleeps) == 2 and sleeps[1] > sleeps[0]


def test_gives_up_after_retries():
    t, _ = make([FakeResp(500)] * 4, retries=3)
    with pytest.raises(ExtractError, match="giving up"):
        t.get_json("u")


def test_4xx_fails_fast_without_retry():
    t, sleeps = make([FakeResp(404)])
    with pytest.raises(ExtractError, match="HTTP 404"):
        t.get_json("u")
    assert sleeps == []
