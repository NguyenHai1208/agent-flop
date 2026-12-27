import miner_stability as ms

NOW = 1_800_000_000


def row(i, pay, status="settled", age=4000, final=True, cid=None):
    return {"channelId": cid or f"0x{i:064x}", "openedAt": (NOW - age) * 1000, "paymentStatus": pay, "status": status,
            "observationHead": "finalized" if final else "best"}


def test_classify_distinguishes_paid_unpaid_timeout_pending_unknown():
    assert ms.classify(row(1, "PAID", age=600), NOW) == "paid"
    assert ms.classify(row(1, "REFUNDED", "timedout"), NOW) == "timeout"
    assert ms.classify(row(1, "REFUNDED", "refunded"), NOW) == "unpaid"
    assert ms.classify(row(1, "LOCKED", "open", age=600), NOW) == "pending"
    assert ms.classify(row(1, "LOCKED", "open", age=5 * 3600), NOW) == "unknown"
    assert ms.classify(row(1, "PAID", final=False, age=60), NOW) == "pending"       # chưa finalized: chưa tính PAID
    assert ms.classify(row(1, "PAID", final=False, age=5 * 3600), NOW) == "unknown"


def test_small_samples_are_pulled_to_the_prior():
    one = ms.net_stats([row(1, "PAID")], NOW)
    many = ms.net_stats([row(i, "PAID", age=4000 + i) for i in range(30)], NOW)
    s1, s30 = ms.score(one, {}, NOW), ms.score(many, {}, NOW)
    assert s30["score"] > s1["score"] and "ít mẫu" in s1["flags"]


def test_high_volume_miner_with_timeouts_is_excluded():
    rows = [row(i, "PAID", age=4000 + i) for i in range(200)]
    rows[:4] = [row(1000 + i, "REFUNDED", "timedout", age=3700 + i) for i in range(4)]   # 4 timeout mới nhất
    r = ms.score(ms.net_stats(rows, NOW), {}, NOW)
    assert r["excl"].startswith("4 timeout")


def test_low_paid_rate_in_24h_is_excluded_and_stable_miner_ranks_first():
    bad = [row(i, "PAID" if i % 3 == 0 else "REFUNDED", "refunded", age=4000 + i) for i in range(30)]
    good = [row(i, "PAID", age=4000 + i) for i in range(25)]
    ranked = ms.rank(["bad", "good", "none"], {"bad": ms.net_stats(bad, NOW), "good": ms.net_stats(good, NOW)}, {}, NOW)
    assert [m for m, _ in ranked][0] == "good" and ranked[-1][0] == "bad" and ranked[-1][1]["excl"]


def test_own_results_blend_in_and_repeated_own_failures_exclude():
    net = ms.net_stats([row(i, "PAID", age=4000 + i) for i in range(30)], NOW)
    st = {"own_hist": [[NOW - 100, 0], [NOW - 50, 0]]}
    r = ms.score(net, st, NOW)
    assert r["excl"].startswith("ví hỏng 2 lần/24h") and r["score"] < ms.score(net, {}, NOW)["score"]
    st2 = {"slow_fails": [NOW - 10, NOW - 20]}
    assert ms.score(net, st2, NOW)["excl"] == "quá hạn 2 lần/24h"


def test_idle_miner_is_penalised_and_week_window_counts():
    old = [row(i, "PAID", age=3 * 86400 + i) for i in range(20)]
    s = ms.score(ms.net_stats(old, NOW), {}, NOW)
    assert any("PAID gần nhất" in f for f in s["flags"])
    st = ms.net_stats(old + [row(99, "PAID", age=9 * 86400)], NOW)
    assert st["d7"]["paid"] == 20 and st["d1"]["decided"] == 0


def test_young_channels_do_not_inflate_the_recent_rate():
    # PAID chốt ngay còn timeout phải chờ hết hạn: kênh mới < 1h toàn PAID -> không tính vào tỉ lệ
    young = [row(i, "PAID", age=60 + i) for i in range(20)]
    old = [row(100 + i, "REFUNDED", "timedout", age=4000 + i) for i in range(3)] + \
          [row(200 + i, "PAID", age=5000 + i) for i in range(7)]
    st = ms.net_stats(young + old, NOW)
    assert st["recent"]["decided"] == 10 and st["recent"]["timeout"] == 3 and st["young"] == 20
    assert st["recent10_timeouts"] == 3


def test_stuck_locked_channels_count_against_the_miner():
    rows = [row(i, "LOCKED", "open", age=3 * 3600 + i) for i in range(5)] + [row(10 + i, "PAID") for i in range(5)]
    st = ms.net_stats(rows, NOW)
    assert st["recent"]["decided"] == 10 and st["recent"]["unknown"] == 5 and st["recent"]["paid"] == 5


def test_tiers_relax_step_by_step_but_never_below_80_percent():
    a = ms.net_stats([row(i, "PAID", age=3700 + i) for i in range(40)] + [row(99, "PAID", age=600)], NOW)
    assert ms.tier(a, NOW)[0] == 0                                         # A: 100%, 0 TO, PAID 10 phút trước
    b = ms.net_stats([row(i, "PAID", age=4000 + i) for i in range(34)] +
                     [row(100 + i, "REFUNDED", "refunded", age=5000 + i) for i in range(6)], NOW)
    assert ms.tier(b, NOW)[0] == 1                                         # 85%, PAID 67 phút trước -> B
    c = ms.net_stats([row(i, "PAID", age=2 * 3600 + i) for i in range(17)] +
                     [row(100 + i, "REFUNDED", "refunded", age=3 * 3600 + i) for i in range(4)], NOW)
    assert ms.tier(c, NOW)[0] == 2                                         # 81% trên 21 kênh -> C
    d = ms.net_stats([row(i, "PAID", age=3700 + i) for i in range(30)] +
                     [row(100 + i, "REFUNDED", "refunded", age=5000 + i) for i in range(10)], NOW)
    t, why = ms.tier(d, NOW)
    assert t is None and "PAID 30/40" in why                               # 75% -> không nấc nào
    e = ms.net_stats([row(i, "PAID", age=3700 + i) for i in range(40)] +
                     [row(100 + i, "REFUNDED", "timedout", age=3650 - i) for i in range(3)], NOW)
    assert ms.tier(e, NOW)[0] is None                                      # 3 timeout / 10 gần nhất


def test_own_failures_rest_the_miner_6h_then_24h():
    one = {"own_hist": [[NOW - 3600, 0]]}
    assert ms.own_rest(one, NOW).startswith("ví vừa hỏng 1 lần")
    assert ms.own_rest(one, NOW + 6 * 3600) == ""
    two = {"own_hist": [[NOW - 20 * 3600, 0], [NOW - 3600, 0]]}
    assert ms.own_rest(two, NOW + 10 * 3600).startswith("ví hỏng 2 lần/24h")
    assert ms.score(None, one, NOW)["excl"]


def test_wallet_success_breaks_ties_inside_a_tier():
    net = ms.net_stats([row(i, "PAID", age=3700 + i) for i in range(40)], NOW)
    paid = ms.score(net, {"own_hist": [[NOW - 600, 1]]}, NOW)
    plain = ms.score(net, {}, NOW)
    assert paid["own_paid"] and ms.sort_key(("x", paid)) < ms.sort_key(("y", plain))


def test_open_now_counts_live_channels():
    rows = [row(i, "LOCKED", "open", age=300 + i) for i in range(3)] + [row(9, "PAID", age=300)]
    assert ms.net_stats(rows, NOW)["open_now"] == 3


def test_tier_d_allows_two_recent_timeouts_but_not_three():
    base = [row(i, "PAID", age=3700 + i) for i in range(40)]
    two = ms.net_stats(base + [row(100 + i, "REFUNDED", "timedout", age=3650 - i) for i in range(2)], NOW)
    assert ms.TIERS[ms.tier(two, NOW)[0]][0] == "D"
    three = ms.net_stats(base + [row(100 + i, "REFUNDED", "timedout", age=3650 - i) for i in range(3)], NOW)
    assert ms.tier(three, NOW)[0] is None


def test_relaxed_timeout_rule_only_inside_window(monkeypatch):
    import miner_stability as ms
    now = 1_800_000_000
    c = {"paid": 45, "unpaid": 1, "timeout": 4, "pending": 0, "unknown": 0, "decided": 50, "total": 50}
    net = {"recent": dict(c), "r50": dict(c), "d1": dict(c), "d7": dict(c), "recent10_timeouts": 4,
           "last_paid": now - 600}
    monkeypatch.delenv("FLOP_DIRECT_TO_RELAX_UNTIL", raising=False)
    assert ms.tier(net, now)[0] is None and ms.score(net, {}, now)["excl"]
    monkeypatch.setenv("FLOP_DIRECT_TO_RELAX_UNTIL", str(now + 3600))
    monkeypatch.setenv("FLOP_DIRECT_TO_RELAX_MAX", "4")
    assert ms.tier(net, now)[0] == len(ms.TIERS) - 1 and not ms.score(net, {}, now)["excl"]
    net5 = dict(net, recent10_timeouts=5)
    assert ms.tier(net5, now)[0] is None and ms.score(net5, {}, now)["excl"]
    monkeypatch.setenv("FLOP_DIRECT_TO_RELAX_UNTIL", "2026-01-01T00:00:00Z")   # đã qua -> luật cũ
    assert ms.relax_max_to(now) is None


def test_a_floor_adds_one_last_tier_with_the_same_timeout_and_recency_rules():
    now = 1_000_000

    def net(paid, to10=0, age=3600):
        return {"r50": {"decided": 50, "paid": paid}, "recent10_timeouts": to10, "last_paid": now - age}
    e = len(ms.TIERS)
    assert ms.tier(net(35), now)[0] is None and ms.tier(net(35), now, 0.7)[0] == e and "nấc E" in ms.tier(net(35), now, 0.7)[1]
    assert ms.tier(net(34), now, 0.7)[0] is None and ms.tier(net(46), now, 0.7)[0] == ms.tier(net(46), now)[0] == 0
    assert ms.tier(net(35, to10=3), now, 0.7)[0] is None and ms.tier(net(35, age=4 * 3600), now, 0.7)[0] is None
    k = [ms.sort_key((0, {"excl": "", "tier": t, "score": 0.5})) for t in (0, e, None)]
    assert k == sorted(k) and len(set(k)) == 3
