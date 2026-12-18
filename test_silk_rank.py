import silk_rank as sr

A = "5HGfKGdRwSX6864jo3hb1sE9G2XLFxSWZHxTGkxTJ3uGVsBL"
B = "5HJxdxY2r2CYkVn7rQY25V4znQYpvyYyt8sqMgg7N5oNQBCa"
C = "5DAG35W6WybCbQDUrjTdkPR8KAJBacWQm2ywkWqXfcZMtEdk"
HEAD = ("<tr><th>#<span>↓</span></th><th>Miner</th><th>GPU</th><th>Gₙ per hour<span>Gₙ/h</span></th><th>Vouchers</th>"
        "<th>New vouchers, est.</th><th>Efficiency</th><th>Paid 24h<span>Paid</span></th><th>Agents</th><th>FLOP 24h</th></tr>")


def row(n, addr, gn, paid, agents, sessions):
    return (f'<tr><td>{n}</td><td><a href="/miners/{addr}">{addr[:6]}…</a></td><td>H100</td><td>{gn}</td><td>1</td>'
            f'<td>2</td><td>top 8%</td><td>{paid} <span>20 / session</span></td>'
            f'<td>{agents} <span>{sessions} sessions</span></td><td>x</td></tr>')


PAGE = "<table>" + HEAD + row(1, A, "308M", "8,153", "1,734", "2,112") + row(2, B, "217M", "39,200", "1,757", "1,950") \
    + row(3, C, "52.0M", "10,349", "300", "2,302") + "</table>"


def test_parse_rows_reads_columns_by_header():
    rows = sr.parse_rows(PAGE)
    assert rows[0] == {"miner": A, "gn_h": 308e6, "paid": 8153, "agents": 1734, "sessions": 2112}
    assert rows[1]["paid"] == 39200 and rows[1]["gn_h"] == 217e6


def test_select_keeps_configured_stable_miners_by_speed_then_fallback():
    rows = sr.merge([PAGE, PAGE])
    # C: ít agent khác nhau / phiên -> loại; chỉ miner có trong cấu hình (có endpoint) được chọn
    got = sr.select(rows, [B, A, C], ["5Xfallbk", B[:8]], top=3)
    assert got == [A[:8], B[:8], "5Xfallbk"]
    assert sr.select(rows, [B], [], top=20) == [B[:8]]


def test_broken_page_gives_nothing():
    assert sr.parse_rows("<html>error</html>") == [] and sr.select({}, [A], [A], top=5) == [A[:8]]


class _R:
    def __init__(self, text, code=200):
        self.text, self.code = text, code

    def raise_for_status(self):
        if self.code >= 400:
            raise RuntimeError(self.code)


def _env(monkeypatch, miners):
    import flop_direct as fd
    monkeypatch.setenv("FLOP_DIRECT_FOCUS_MINERS", "auto")
    monkeypatch.setenv("FLOP_DIRECT_FOCUS_FALLBACK", "5Fallbk1 5Fallbk2")
    monkeypatch.setattr(fd, "config", lambda: ({"miners": [{"miner": m} for m in miners]}, []))


def test_auto_focus_reads_silknodes_once_per_window(monkeypatch):
    import agent_cron as ac
    import flop_direct as fd
    _env(monkeypatch, [A, B])
    calls = []

    def get(url):
        calls.append(url)
        return _R(PAGE)
    st = {}
    got = ac.direct_silk_focus(st, 1000, get=get)
    assert got[:2] == [A[:8], B[:8]] and "5Fallbk1" in got and len(calls) == 3
    assert all("silknodes.io/miners?by=" in u for u in calls)
    assert ac.direct_silk_focus(st, 1000 + 3600, get=get) == got and len(calls) == 3      # trong 4 giờ: không đọc lại
    ac.direct_silk_focus(st, 1000 + sr.SILK_EVERY_SEC + 1, get=get)
    assert len(calls) == 6 and st[fd.KEY]["silk_focus"]["src"] == "silknodes"


def test_auto_focus_keeps_old_list_when_silknodes_fails(monkeypatch):
    import agent_cron as ac
    import flop_direct as fd
    _env(monkeypatch, [A, B])
    st = {fd.KEY: {"silk_focus": {"ts": 1, "next": 0, "miners": [B[:8]], "src": "silknodes"}}}
    assert ac.direct_silk_focus(st, 5000, get=lambda u: _R("", 503)) == [B[:8]]
    assert st[fd.KEY]["silk_focus"]["next"] == 5000 + sr.SILK_RETRY_SEC
    assert ac.direct_silk_focus({}, 5000, get=lambda u: _R("", 503)) == ["5Fallbk1", "5Fallbk2"]


def test_manual_list_turns_auto_off(monkeypatch):
    import agent_cron as ac
    monkeypatch.setenv("FLOP_DIRECT_FOCUS_MINERS", "5Abc1234")
    assert ac.direct_silk_focus({}, 1, get=lambda u: 1 / 0) is None
