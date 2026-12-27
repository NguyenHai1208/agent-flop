"""agent_cron._explorer_get: thử lại 5xx / lỗi mạng của explorer, không thử lại 4xx."""
import pytest
import requests

import agent_cron as ac


class R:
    def __init__(self, code):
        self.status_code = code


def _seq(monkeypatch, items):
    calls = []
    it = iter(items)

    def get(url, **kw):
        calls.append((url, kw))
        x = next(it)
        if isinstance(x, Exception):
            raise x
        return R(x)
    monkeypatch.setattr(ac.requests, "get", get)
    return calls


def test_retries_503_then_succeeds(monkeypatch):
    calls = _seq(monkeypatch, [503, 503, 200])
    assert ac._explorer_get("https://x/api/a", params={"limit": "5"}).status_code == 200
    assert len(calls) == 3 and calls[0][1]["params"] == {"limit": "5"} and calls[0][1]["timeout"] == 15
    assert calls[0][1]["headers"]["User-Agent"] == ac.UA


def test_404_and_200_are_not_retried(monkeypatch):
    calls = _seq(monkeypatch, [404])
    assert ac._explorer_get("https://x/api/a").status_code == 404 and len(calls) == 1


def test_persistent_5xx_returns_last_response(monkeypatch):
    calls = _seq(monkeypatch, [503] * ac.EXPLORER_TRIES)
    assert ac._explorer_get("https://x/api/a").status_code == 503 and len(calls) == ac.EXPLORER_TRIES


def test_network_errors_are_retried_then_raised(monkeypatch):
    _seq(monkeypatch, [requests.ConnectionError("down"), 200])
    assert ac._explorer_get("https://x/api/a").status_code == 200
    _seq(monkeypatch, [requests.Timeout("slow")] * ac.EXPLORER_TRIES)
    with pytest.raises(requests.Timeout):
        ac._explorer_get("https://x/api/a")


def test_after_a_full_failure_the_same_host_fails_fast_for_the_rest_of_the_run(monkeypatch):
    # 30/11: FLOPScan 503 sau ~10 s mỗi lần -> mỗi lời gọi ~35 s, lượt 8-11 phút, hết giờ lấy lại escrow.
    full = ac.EXPLORER_TRIES * ac.EXPLORER_DOWN_AFTER
    calls = _seq(monkeypatch, [503] * full + [200])
    for i in range(ac.EXPLORER_DOWN_AFTER):
        assert ac._explorer_get(f"https://x/api/a/{i}").status_code == 503 and len(calls) == ac.EXPLORER_TRIES * (i + 1)
    r = ac._explorer_get("https://x/api/a/9?limit=5")
    assert r.status_code == 503 and len(calls) == full                   # cùng nhóm API: không gọi mạng nữa
    with pytest.raises(requests.HTTPError):
        r.raise_for_status()
    assert r.json() == {"error": "explorer down"}
    calls2 = _seq(monkeypatch, [200, 200])
    assert ac._explorer_get("https://other/api/a").status_code == 200 and len(calls2) == 1   # host khác: bình thường
    # 18/12: /api/accounts 503 nhiều giờ, /api/compute-channels vẫn trả — nhóm API khác cùng host vẫn đọc
    assert ac._explorer_get("https://x/api/b").status_code == 200 and len(calls2) == 2


def test_a_short_503_burst_does_not_blind_the_rest_of_the_run(monkeypatch):
    """27/12: một kênh hỏng 3 lần trong vài giây khoá cả explorer 10 phút, xếp hạng miner mất trắng."""
    bad = [503] * ac.EXPLORER_TRIES
    calls = _seq(monkeypatch, bad + bad + [200] + bad + bad + [200])
    got = [ac._explorer_get(f"https://x/api/a/{i}").status_code for i in range(6)]
    assert got == [503, 503, 200, 503, 503, 200] and len(calls) == 14 and not ac._EXPLORER_DOWN    # được một lần là đếm lại từ đầu


def test_a_slow_outage_is_skipped_after_one_call(monkeypatch):
    """30/11: mỗi lần 503 mất ~10-15 s — không chờ đủ 3 lần hỏng."""
    clock = [100.0]
    monkeypatch.setattr(ac.time, "monotonic", lambda: clock[0])

    def get(url, **kw):
        clock[0] += 15
        return R(503)
    monkeypatch.setattr(ac.requests, "get", get)
    assert ac._explorer_get("https://x/api/a/1").status_code == 503 and "x/api/a" in ac._EXPLORER_DOWN


def test_network_outage_also_fails_fast_and_expires(monkeypatch):
    _seq(monkeypatch, [requests.Timeout("slow")] * ac.EXPLORER_TRIES * ac.EXPLORER_DOWN_AFTER)
    for _ in range(ac.EXPLORER_DOWN_AFTER):
        with pytest.raises(requests.Timeout):
            ac._explorer_get("https://x/api/a")
    calls = _seq(monkeypatch, [200])
    with pytest.raises(requests.ConnectionError):
        ac._explorer_get("https://x/api/a")
    assert calls == []
    host = "x"
    ac._EXPLORER_DOWN[host] = (0, "exc")                                 # hết hạn -> thử lại thật
    assert ac._explorer_get("https://x/api/a").status_code == 200 and host not in ac._EXPLORER_DOWN
