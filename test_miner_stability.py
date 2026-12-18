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
    assert r["excl"] == "ví hỏng 2/2 kênh 24h" and r["score"] < ms.score(net, {}, NOW)["score"]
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
