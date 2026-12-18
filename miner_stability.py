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
SLOW_TURN_SEC = 150
EXCL_RECENT_TIMEOUTS = (10, 3)       # >= 3 timeout trong 10 kênh đã quyết định gần nhất
EXCL_DAY_RATE = (10, 0.40)           # >= 10 kênh đã quyết định 24h mà PAID < 40%
EXCL_OWN_FAILS = 2                   # ví hỏng >= 2 lần trong 24h, 0 lần được trả
EXCL_SLOW_FAILS = 2                  # >= 2 lần quá hạn phía miner trong 24h (chính ví)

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
            "recent10_timeouts": sum(1 for k in decided[:EXCL_RECENT_TIMEOUTS[0]] if k == "timeout"),
            "d1": _count(k for t, k in mature if now - t <= DAY),
            "d7": _count(k for _, k in mature),
            "young": sum(1 for t, _ in items if now - t < MATURE_SEC),
            "last_paid": max(paid_ts) if paid_ts else None,
            "oldest": items[-1][0] if items else None, "n_rows": len(items)}


def bayes(p: int, n: int, prior: float = PRIOR, k: int = PRIOR_N) -> float:
    return (p + prior * k) / (n + k)


def own_counts(st: dict, now: int) -> tuple:
    hist = [h for h in ((st or {}).get("own_hist") or []) if isinstance(h, list) and len(h) == 2]
    recent = [h for h in hist if 0 <= now - int(h[0] or 0) <= DAY]
    return sum(1 for h in recent if h[1]), len(recent)


def score(net: dict, st: dict, now: int) -> dict:
    """{"score", "excl" (lý do loại tạm | ""), "flags" [...], "parts"} cho một miner. `net` có thể None (explorer lỗi)."""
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
        if net.get("recent10_timeouts", 0) >= EXCL_RECENT_TIMEOUTS[1]:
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
        if on - op >= EXCL_OWN_FAILS and op == 0 and not excl:
            excl = f"ví hỏng {on - op}/{on} kênh 24h"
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
    return {"score": round(max(0.0, min(1.0, s)), 4), "excl": excl, "flags": flags, "own": (op, on)}


def rank(miners, nets: dict, states: dict, now: int = None) -> list:
    """[(miner, kết quả score)] xếp: không bị loại trước, điểm cao trước. `nets`/`states` theo địa chỉ miner."""
    now = int(time.time()) if now is None else now
    out = [(m, score(nets.get(m), states.get(m) or {}, now)) for m in miners]
    out.sort(key=lambda x: (1 if x[1]["excl"] else 0, -x[1]["score"]))
    return out


def describe(net: dict) -> str:
    if not net:
        return "không có số liệu mạng"
    rc, d1, d7 = net["recent"], net["d1"], net["d7"]
    return (f"gần nhất {rc['paid']}/{rc['decided']} PAID, 24h {d1['paid']}/{d1['decided']} "
            f"(TO {d1['timeout']}, không chốt {d1['unknown']}, hoàn {d1['unpaid']}), 7d {d7['paid']}/{d7['decided']}"
            f", phủ {max(0, (int(time.time()) - int(net.get('oldest') or time.time())) // 3600)}h")
