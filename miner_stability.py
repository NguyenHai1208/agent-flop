"""Chấm ĐỘ ỔN ĐỊNH của miner: khả năng hoàn thành inference VÀ được thanh toán, không phải sản lượng (19/12).

Nguồn dữ liệu:
  - kênh của miner trên explorer (mọi agent, chỉ tính kênh đã FINALIZED cho Paid/Unpaid/Timeout);
  - kết cục của CHÍNH VÍ với miner (own_hist: PAID / hoàn tiền; lỗi RPC hay ví tự ngắt đã được loại ở nơi ghi — `no_blame`);
  - lần quá hạn phía miner và thời gian mỗi lượt của chính ví (slow_fails, turn_s).
FLOP 24h / voucher (SilkNodes) KHÔNG dùng để chấm — chỉ để tham khảo khi in.

Phân loại một kênh (classify):
  paid     PAID, finalized
  timeout  status timedout / timed_out / expired, finalized (miner không phục vụ/đóng kịp, kênh hết hạn)
  unpaid   REFUNDED (không phải timeout), finalized
  pending  chưa finalized hoặc còn LOCKED dưới PENDING_SEC, hoặc settled/closed đang chờ finalize (< SETTLE_WAIT_SEC)
  unknown  LOCKED quá PENDING_SEC, chưa finalized quá lâu, hoặc trạng thái lạ
Chỉ kênh đã mở >= MATURE_SEC mới vào tỉ lệ (kênh PAID chốt ngay còn kênh timeout phải chờ hết hạn: tính cả kênh mới thì
"20 kênh gần nhất" luôn toàn PAID — dry run 18/12). Đã quyết định (decided) = paid + unpaid + timeout + unknown
(LOCKED quá PENDING_SEC = miner không chốt, tính là không được trả; vẫn đếm riêng).

Điểm (score, 0..1, cao = ổn định):
  tỉ lệ PAID kiểu Bayes (PRIOR, PRIOR_N mẫu giả) cho 3 cửa sổ: RECENT_N kênh đã quyết định gần nhất (trọng số 0.5),
  24 giờ (0.3), 7 ngày (0.2) — ưu tiên dữ liệu mới, ít mẫu thì kéo về PRIOR (tránh 1/1 = 100%);
  trừ tỉ lệ timeout 24 giờ x TIMEOUT_W, tỉ lệ unknown 24 giờ x UNKNOWN_W, không PAID trong 6 giờ / 7 ngày;
  trộn kết quả của chính ví theo số mẫu (tối đa OWN_W_MAX); trừ cho lần quá hạn và lượt chậm của chính ví.
Loại tạm (excluded): timeout liên tục, PAID 24h quá thấp khi đủ mẫu, ví hỏng nhiều lần không lần nào được trả, quá hạn
lặp lại — kể cả khi miner có sản lượng rất cao.
"""
import time

DAY = 86400
WEEK = 7 * DAY
RECENT_N = 20
MATURE_SEC = 3600
PENDING_SEC = 2 * 3600
SETTLE_WAIT_SEC = 18 * DAY           # settle cưỡng bức chờ cửa sổ tranh chấp (604800 block, block ~1-2.4 s)
PRIOR = 0.5
PRIOR_N = 5
MIN_DECIDED = 5                      # ít hơn -> "ít mẫu"
TIMEOUT_W = 0.3
UNKNOWN_W = 0.15
IDLE_6H_PENALTY = 0.10
IDLE_7D_PENALTY = 0.25
OWN_W_MAX = 0.6
OWN_PRIOR_N = 4
OWN_FAIL_PENALTY = 0.10              # mỗi lần quá hạn phía miner (24 giờ) của chính ví
SLOW_PENALTY = 0.10
SLOW_TURN_SEC = 120
RATE_N = 50                          # tỉ lệ cho NẤC tính trên tối đa 50 kênh đã quyết định gần nhất
# NẤC (19/12): (tên, PAID tối thiểu, số kênh đã quyết định tối thiểu, timeout tối đa trong 10 kênh gần nhất,
# giây tối đa từ lần PAID gần nhất). Dùng nấc cao nhất còn miner mở được; không đạt nấc nào thì không mở.
# Không hạ dưới 80%: kênh 5 lượt khó hơn kênh thường (mỗi lượt cần ~96% để cả kênh đạt 80%).
TIERS = (("A", 0.90, 30, 0, 3600), ("B", 0.85, 30, 1, 7200), ("C", 0.80, 20, 1, 3 * 3600),
         ("D", 0.80, 20, 2, 3 * 3600))     # D (19/12): mức cuối — như C nhưng cho 2 timeout / 10 kênh gần nhất
# Nấc E (27/12, chủ ví): riêng miner được gọi với `floor` (nhóm nhiều lượt), PAID tối thiểu = floor; còn lại như D. Xếp sau A-D.
FLOOR_TIER = "E"
OWN_FAIL_REST_SEC = 6 * 3600         # ví hỏng 1 lần với miner -> nghỉ 6 giờ
OWN_FAIL2_REST_SEC = DAY             # hỏng 2 lần / 24 giờ -> nghỉ 24 giờ
EXCL_RECENT_TIMEOUTS = (10, 3)       # >= 3 timeout trong 10 kênh đã quyết định gần nhất
EXCL_DAY_RATE = (10, 0.40)           # >= 10 kênh đã quyết định 24h mà PAID < 40%
EXCL_OWN_FAILS = 2                   # ví hỏng >= 2 lần trong 24h, 0 lần được trả
EXCL_SLOW_FAILS = 2                  # >= 2 lần quá hạn phía miner trong 24h (chính ví)

# Nới luật timeout TẠM THỜI (21/12): chain chốt block chậm 30–126 s sáng 21/12 làm kênh cả mạng timeout hàng loạt -> 74
# miner bị loại vì timeout không do miner. Trong khung FLOP_DIRECT_TO_RELAX_UNTIL (giờ UTC ISO hoặc unix): cho tới
# FLOP_DIRECT_TO_RELAX_MAX timeout / 10 kênh (loại khi vượt) và nấc D nhận tới mức đó. Hết khung -> tự về luật cũ.
def relax_max_to(now: int):
    """Số timeout tối đa / 10 kênh khi đang nới, None khi không nới."""
    import os
    raw = (os.environ.get("FLOP_DIRECT_TO_RELAX_UNTIL") or "").strip()
    if not raw:
        return None
    try:
        import calendar
        until = int(raw) if raw.isdigit() else calendar.timegm(time.strptime(raw.rstrip("Z"), "%Y-%m-%dT%H:%M:%S"))
    except ValueError:
        return None
    if now >= until:
        return None
    try:
        return max(2, min(6, int(os.environ.get("FLOP_DIRECT_TO_RELAX_MAX") or 4)))
    except ValueError:
        return 4


def _tiers(now: int):
    m = relax_max_to(now)
    if m is None:
        return TIERS
    return TIERS[:-1] + ((TIERS[-1][0], TIERS[-1][1], TIERS[-1][2], max(TIERS[-1][3], m), TIERS[-1][4]),)


def _excl_to(now: int) -> int:
    m = relax_max_to(now)
    return EXCL_RECENT_TIMEOUTS[1] if m is None else max(EXCL_RECENT_TIMEOUTS[1], m + 1)


_TIMEOUT = {"timedout", "timed_out", "expired"}
_SETTLING = {"settled", "closed", "settling", "posted"}


def _ts(v):
    try:
        x = int(float(v))
    except (TypeError, ValueError):
        return None
    return x // 1000 if x > 10 ** 11 else x


def classify(row: dict, now: int) -> str:
    if not isinstance(row, dict):
        return "unknown"
    t = _ts(row.get("openedAt"))
    age = now - t if t else None
    pay = str(row.get("paymentStatus") or "").upper()
    status = str(row.get("status") or "").lower()
    final = str(row.get("observationHead") or "").lower() == "finalized"
    if not final:
        return "pending" if age is not None and age < PENDING_SEC else "unknown"
    if pay == "PAID":
        return "paid"
    if status in _TIMEOUT:
        return "timeout"
    if pay == "REFUNDED":
        return "unpaid"
    if status in _SETTLING:
        return "pending" if age is not None and age < SETTLE_WAIT_SEC else "unknown"
    if pay == "LOCKED" or status == "open":
        return "pending" if age is not None and age < PENDING_SEC else "unknown"
    return "unknown"


def _count(items) -> dict:
    c = {"paid": 0, "unpaid": 0, "timeout": 0, "pending": 0, "unknown": 0}
    for k in items:
        c[k] += 1
    c["decided"] = c["paid"] + c["unpaid"] + c["timeout"] + c["unknown"]
    c["total"] = sum(c[k] for k in ("paid", "unpaid", "timeout", "pending", "unknown"))
    return c


def net_stats(rows, now: int) -> dict:
    """Số liệu toàn mạng của MỘT miner từ các kênh explorer -> dict gọn (lưu được vào state)."""
    seen, items = set(), []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        cid = r.get("channelId")
        if cid in seen:
            continue
        seen.add(cid)
        t = _ts(r.get("openedAt"))
        if t is None or now - t > WEEK or t > now + 600:
            continue
        items.append((t, classify(r, now)))
    items.sort(key=lambda x: -x[0])
    mature = [(t, k) for t, k in items if now - t >= MATURE_SEC]
    decided = [k for _, k in mature if k != "pending"]
    paid_ts = [t for t, k in items if k == "paid"]
    return {"recent": _count(decided[:RECENT_N]),
            "r50": _count(decided[:RATE_N]),
            "recent10_timeouts": sum(1 for k in decided[:EXCL_RECENT_TIMEOUTS[0]] if k == "timeout"),
            "d1": _count(k for t, k in mature if now - t <= DAY),
            "d7": _count(k for _, k in mature),
            "young": sum(1 for t, _ in items if now - t < MATURE_SEC),
            "open_now": open_now(rows, now), "secs": paid_secs(rows, now), "dep": paid_deposit(rows),
            "last_paid": max(paid_ts) if paid_ts else None,
            "oldest": items[-1][0] if items else None, "n_rows": len(items)}


def paid_deposit(rows):
    """Mức cọc miner nhận, ước từ các kênh đã PAID: mức thấp thứ ba (một hai kênh cọc lạ không kéo số xuống); None khi ít kênh."""
    esc = []
    for r in rows or []:
        try:
            if str(r.get("paymentStatus") or "").upper() == "PAID" and int(r.get("escrow")) > 0:
                esc.append(int(r["escrow"]) / 1e18)
        except (AttributeError, TypeError, ValueError):
            continue
    return round(sorted(esc)[2], 2) if len(esc) >= 10 else None


def paid_secs(rows, now: int):
    """Giây mở -> chốt (phân vị 25%) của các kênh PAID mở trong 24 giờ, mọi agent; None khi dưới 5 kênh.
    22/12, 51 miner: tương quan hạng 0.65 với giây/lượt ví mình đo (thông lượng G_n/s và công suất chỉ ~0.17)."""
    v = {}
    for r in rows or []:
        if isinstance(r, dict) and classify(r, now) == "paid":
            a, b = _ts(r.get("openedAt")), _ts(r.get("updatedAt"))
            if a and b and b > a and 0 <= now - a <= DAY:
                v[r.get("channelId")] = b - a
    d = sorted(v.values())
    return d[len(d) // 4] if len(d) >= 5 else None


def open_now(rows, now: int, window: int = 3600) -> int:
    """Số kênh đang mở (LOCKED / open, mở trong `window` giây) của miner — ước lượng số chỗ đang bận."""
    n, seen = 0, set()
    for r in rows or []:
        if not isinstance(r, dict) or r.get("channelId") in seen:
            continue
        seen.add(r.get("channelId"))
        t = _ts(r.get("openedAt"))
        if t is None or not (0 <= now - t <= window):
            continue
        if str(r.get("paymentStatus") or "").upper() == "LOCKED" or str(r.get("status") or "").lower() == "open":
            n += 1
    return n


def bayes(p: int, n: int, prior: float = PRIOR, k: int = PRIOR_N) -> float:
    return (p + prior * k) / (n + k)


def own_counts(st: dict, now: int) -> tuple:
    hist = [h for h in ((st or {}).get("own_hist") or []) if isinstance(h, list) and len(h) == 2]
    recent = [h for h in hist if 0 <= now - int(h[0] or 0) <= DAY]
    return sum(1 for h in recent if h[1]), len(recent)


def _own_fails(st: dict, now: int, window: int = DAY) -> list:
    return sorted(int(h[0]) for h in ((st or {}).get("own_hist") or [])
                  if isinstance(h, list) and len(h) == 2 and not h[1] and 0 <= now - int(h[0] or 0) <= window)


def own_rest(st: dict, now: int) -> str:
    """'' hoặc lý do nghỉ theo kết quả của CHÍNH VÍ: 2 lần hỏng cách nhau <= 24h -> nghỉ 24h tính từ lần thứ 2;
    hỏng 1 lần -> nghỉ 6h."""
    f = _own_fails(st, now, 2 * DAY)
    if len(f) >= 2 and f[-1] - f[-2] <= DAY and now - f[-1] < OWN_FAIL2_REST_SEC:
        return f"ví hỏng 2 lần/24h (nghỉ tới {time.strftime('%H:%M', time.gmtime(f[-1] + OWN_FAIL2_REST_SEC))} UTC)"
    if f and now - f[-1] < OWN_FAIL_REST_SEC:
        return f"ví vừa hỏng 1 lần (nghỉ tới {time.strftime('%H:%M', time.gmtime(f[-1] + OWN_FAIL_REST_SEC))} UTC)"
    return ""


def own_recent_paid(st: dict, now: int) -> bool:
    """Kết cục GẦN NHẤT của ví với miner (24h) là được trả -> ưu tiên dùng lại."""
    h = [x for x in ((st or {}).get("own_hist") or []) if isinstance(x, list) and len(x) == 2
         and 0 <= now - int(x[0] or 0) <= DAY]
    return bool(h) and bool(max(h, key=lambda x: int(x[0]))[1])


def tier(net: dict, now: int, floor: float = 0) -> tuple:
    """(chỉ số nấc 0..len(TIERS)-1, len(TIERS) = nấc E khi có `floor` | None, mô tả). Chỉ dùng số liệu mạng; luật của ví nằm trong score()["excl"]."""
    if not net:
        return None, "không có số liệu mạng"
    r = net.get("r50") or net.get("recent") or {}
    n, p = int(r.get("decided") or 0), int(r.get("paid") or 0)
    to10 = int(net.get("recent10_timeouts") or 0)
    lp = net.get("last_paid")
    age = max(0, now - int(lp)) if lp else None          # giờ explorer có thể lệch vài phút so với runner
    why = ""
    ts = _tiers(now)
    if floor:
        ts += ((FLOOR_TIER, floor) + ts[-1][2:],)
    for i, (name, rate, min_n, max_to, max_age) in enumerate(ts):
        if n < min_n:
            why = f"ít mẫu ({n} kênh)"
            continue
        if p < rate * n:
            why = f"PAID {p}/{n}"
            continue
        if to10 > max_to:
            why = f"{to10} timeout/10 kênh gần nhất"
            continue
        if age is None or age > max_age:
            why = "không PAID trong " + (f"{age // 60} phút" if age is not None else "7 ngày")
            continue
        return i, f"nấc {name}: PAID {p}/{n}, TO {to10}/10, PAID gần nhất {age // 60} phút"
    return None, f"không đạt nấc nào ({why})"


def score(net: dict, st: dict, now: int, net_now: int = None, floor: float = 0) -> dict:
    """{"score", "excl" (lý do loại tạm | ""), "flags" [...], "parts"} cho một miner. `net` có thể None (explorer lỗi).
    `floor`: tỉ lệ PAID tối thiểu riêng của miner này (nấc E); 0 = chỉ các nấc chung."""
    st = st if isinstance(st, dict) else {}
    flags, excl = [], ""
    if net:
        rc, d1, d7 = net["recent"], net["d1"], net["d7"]
        rate = (0.5 * bayes(rc["paid"], rc["decided"]) + 0.3 * bayes(d1["paid"], d1["decided"])
                + 0.2 * bayes(d7["paid"], d7["decided"]))
        to_rate = d1["timeout"] / d1["decided"] if d1["decided"] else 0.0
        unk_rate = d1["unknown"] / d1["decided"] if d1["decided"] else 0.0
        s = rate - TIMEOUT_W * to_rate - UNKNOWN_W * unk_rate
        lp = net.get("last_paid")
        if lp is None:
            s -= IDLE_7D_PENALTY
            flags.append("không PAID 7 ngày")
        elif now - lp > 6 * 3600:
            s -= IDLE_6H_PENALTY
            flags.append(f"PAID gần nhất {(now - lp) // 3600}h trước")
        if d7["decided"] < MIN_DECIDED:
            flags.append("ít mẫu")
        if net.get("recent10_timeouts", 0) >= _excl_to(now):
            excl = f"{net['recent10_timeouts']} timeout/{EXCL_RECENT_TIMEOUTS[0]} kênh gần nhất"
        elif d1["decided"] >= EXCL_DAY_RATE[0] and d1["paid"] < EXCL_DAY_RATE[1] * d1["decided"]:
            excl = f"PAID 24h {d1['paid']}/{d1['decided']}"
    else:
        s = PRIOR - 0.1
        flags.append("không có số liệu mạng")
    op, on = own_counts(st, now)
    if on:
        w = OWN_W_MAX * on / (on + OWN_PRIOR_N)
        s = (1 - w) * s + w * bayes(op, on, k=OWN_PRIOR_N)
    rest = own_rest(st, now)
    if rest and not excl:
        excl = rest
    sf = [t for t in (st.get("slow_fails") or []) if 0 <= now - int(t) < DAY]
    if sf:
        s -= OWN_FAIL_PENALTY * len(sf)
        flags.append(f"quá hạn {len(sf)} lần/24h")
        if len(sf) >= EXCL_SLOW_FAILS and not excl:
            excl = f"quá hạn {len(sf)} lần/24h"
    ts_ = st.get("turn_s")
    if isinstance(ts_, (int, float)) and ts_ >= SLOW_TURN_SEC and now - int(st.get("turn_at") or 0) <= 3 * DAY:
        s -= SLOW_PENALTY
        flags.append(f"chậm {ts_:.0f}s/lượt")
    # net_now: thời điểm chụp số liệu mạng khi explorer đang lỗi (đánh giá "PAID gần đây" theo lúc chụp, không theo giờ
    # hiện tại — kẻo explorer sập vài giờ là mọi miner rớt nấc vì số liệu cũ).
    ti, tw = tier(net, net_now or now, floor)
    return {"score": round(max(0.0, min(1.0, s)), 4), "excl": excl, "flags": flags, "own": (op, on),
            "tier": ti, "tier_why": tw, "own_paid": own_recent_paid(st, now)}


def rank(miners, nets: dict, states: dict, now: int = None) -> list:
    """[(miner, kết quả score)] xếp: không bị loại trước, điểm cao trước. `nets`/`states` theo địa chỉ miner."""
    now = int(time.time()) if now is None else now
    out = [(m, score(nets.get(m), states.get(m) or {}, now)) for m in miners]
    out.sort(key=sort_key)
    return out


def sort_key(item) -> tuple:
    """(miner, score) -> khoá: không bị loại, nấc cao, ví vừa được trả, điểm cao trước."""
    r = item[1]
    t = r.get("tier")
    return (1 if r["excl"] else 0, len(TIERS) + 1 if t is None else t, 0 if r.get("own_paid") else 1, -r["score"])


def describe(net: dict) -> str:
    if not net:
        return "không có số liệu mạng"
    rc, d1, d7 = net["recent"], net["d1"], net["d7"]
    return (f"gần nhất {rc['paid']}/{rc['decided']} PAID, 24h {d1['paid']}/{d1['decided']} "
            f"(TO {d1['timeout']}, không chốt {d1['unknown']}, hoàn {d1['unpaid']}), 7d {d7['paid']}/{d7['decided']}"
            f", phủ {max(0, (int(time.time()) - int(net.get('oldest') or time.time())) // 3600)}h")
