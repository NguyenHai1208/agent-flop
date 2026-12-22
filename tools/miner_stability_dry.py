"""DRY RUN xếp hạng miner theo ĐỘ ỔN ĐỊNH (miner_stability) — CHỈ ĐỌC: không seed, không xin offer, không mở kênh.

1. Ứng viên: FLOP_DIRECT_MINERS (biến repo; trống -> mặc định trong .github/workflows/agent_cron.yml).
2. Kênh của từng miner trên explorer (mọi agent), lật trang tới khi phủ 7 ngày hoặc FLOP_STAB_MAX_PAGES trang.
3. Kết quả của chính ví (own_hist, quá hạn, tốc độ lượt) từ state.json nếu có (workflow khôi phục từ Actions cache).
4. Kiểm endpoint: info-proof sẵn sàng + /session/info (không ký, không xin offer — xin offer giữ chỗ của miner).
5. SilkNodes: chỉ ghi miner có trong danh sách trang (tham khảo), không dùng để chấm.
In TOP 20 + toàn bộ bảng + miner bị loại tạm.
"""
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import flop_agent_claim  # noqa: E402
import flop_direct as fd  # noqa: E402
import miner_stability as ms  # noqa: E402

EXPLORER = os.environ.get("FLOP_STAB_EXPLORER", "https://testnet.flopscan.io").rstrip("/")
MAX_PAGES = int(os.environ.get("FLOP_STAB_MAX_PAGES") or 4)
PAGE = 100
UA = {"User-Agent": "agent-flop stability dry-run"}


def configured_miners() -> list:
    raw = os.environ.get("FLOP_DIRECT_MINERS", "").strip()
    if not raw:
        wf = (ROOT / ".github/workflows/agent_cron.yml").read_text(encoding="utf-8")
        m = re.search(r"FLOP_DIRECT_MINERS: \$\{\{ vars\.FLOP_DIRECT_MINERS \|\| '([^']*)'", wf)
        raw = m.group(1) if m else ""
        os.environ["FLOP_DIRECT_MINERS"] = raw
    cfg, err = fd.config()
    if not cfg:
        print(f"[stab] cấu hình miner lỗi: {err}")
        return []
    return cfg["miners"]


def history(miner: str, now: int) -> tuple:
    """(các kênh, lỗi) — lật trang tới khi kênh cũ nhất quá 7 ngày."""
    rows = []
    for page in range(MAX_PAGES):
        for attempt in range(3):
            try:
                r = requests.get(f"{EXPLORER}/api/compute-channels", headers=UA, timeout=20,
                                 params={"miner": miner, "limit": str(PAGE), "offset": str(page * PAGE)})
                if r.status_code == 503 and attempt < 2:
                    time.sleep(10)
                    continue
                r.raise_for_status()
                d = r.json()
                break
            except Exception as e:  # noqa: BLE001
                if attempt == 2:
                    return rows, f"{type(e).__name__}"
                time.sleep(5)
        data = d.get("data") if isinstance(d, dict) else None
        if not isinstance(data, list) or not data:
            break
        rows += data
        oldest = min((ms._ts(x.get("openedAt")) or now for x in data), default=now)
        if now - oldest > ms.WEEK or not (d.get("pagination") or {}).get("hasMore"):
            break
        time.sleep(0.3)
    return rows, ""


def silk_listed() -> set:
    try:
        r = requests.get("https://flop.silknodes.io/miners?by=paid&model=qwen3-14b", headers=UA, timeout=30)
        h = r.text.replace('\\"', '"')
        return set(re.findall(r'"a":"(5[1-9A-HJ-NP-Za-km-z]{47})"', h))
    except Exception:  # noqa: BLE001
        return set()


def _state() -> dict:
    p = Path(os.environ.get("STATE_FILE") or ROOT / "state.json")
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def discovered_miners(known: list) -> list:
    """Miner agent TỰ TÌM (state.json: discover.miners) chưa có trong cấu hình, chỉ model qwen3-14b — khi
    FLOP_STAB_WITH_DISCOVERED=1. Mỗi phần tử {"miner", "endpoint", "model", "new": True}."""
    if (os.environ.get("FLOP_STAB_WITH_DISCOVERED") or "").strip() not in ("1", "on", "true", "yes"):
        return []
    g = _state().get(fd.KEY) or {}
    have = {fd._mkey(m["miner"]) for m in known}
    out = []
    for x in ((g.get("discover") or {}).get("miners") or []):
        if not (isinstance(x, list) and len(x) >= 3) or "14b" not in str(x[2]).lower():
            continue
        if fd._mkey(x[0]) in have:
            continue
        have.add(fd._mkey(x[0]))
        out.append({"miner": x[0], "endpoint": x[1], "model": x[2], "new": True})
    return out


def cap_of(st: dict) -> tuple:
    """(cap GFLOP/s | None, chỗ trống on-chain 'free/n' | '') từ state của agent (đọc on-chain mỗi 10 phút)."""
    c = st.get("ccap") if isinstance(st.get("ccap"), list) else None
    cap = st.get("cap") if isinstance(st.get("cap"), (int, float)) else None
    if c and len(c) >= 5:
        return cap, f"{'còn chỗ' if c[2] else 'kín chỗ'} {float(c[3] or 0):.0%} trống, {c[4]} kênh"
    return cap, ""


def _q(v: list, f: float):
    v = sorted(v)
    return v[min(len(v) - 1, int(len(v) * f))] if v else None


def pick_stats(rows: list, st: dict, now: int) -> dict:
    """Tốc độ / công suất / cọc của một miner để chọn nhóm ưu tiên (22/12).
    Kênh PAID trong 24 giờ của MỌI agent: cọc (FLOP) và thời gian mở -> chốt (giây; gồm cả lúc agent kia nghĩ, chỉ để so
    các miner với nhau), việc đã chốt (G_n) nếu explorer có. Số của chính ví: giây/lượt và cọc tối thiểu miner đòi."""
    esc, dur, gps = [], [], []
    for r in rows:
        t0 = ms._ts(r.get("openedAt"))
        if not t0 or now - t0 > ms.DAY or ms.classify(r, now) != "paid":
            continue
        try:
            esc.append(int(str(r.get("escrow"))) / 1e18)
        except ValueError:
            pass
        t1 = next((ms._ts(r.get(k)) for k in ("settledAt", "closedAt", "finalizedAt", "updatedAt") if r.get(k)), None)
        if t1 and t1 > t0:
            dur.append(t1 - t0)
            try:
                gn = float(r.get("aggregateGn") or 0)
            except (TypeError, ValueError):
                gn = 0
            if gn > 0:
                gps.append(gn / (t1 - t0))
    caps = [r.get("capGflopsPerSec") for r in rows[:20] if isinstance(r.get("capGflopsPerSec"), (int, float))]
    c = st.get("ccap") if isinstance(st.get("ccap"), list) and len(st["ccap"]) >= 5 else None
    om = st.get("offer_min") if isinstance(st.get("offer_min"), list) else None
    f = (lambda x: None if x is None else round(x, 3))
    return {"n": len(esc), "esc_min": f(min(esc, default=None)), "esc_p25": f(_q(esc, .25)), "esc_p50": f(_q(esc, .5)),
            "dur_p25": _q(dur, .25), "dur_p50": _q(dur, .5), "gps_p50": f(_q(gps, .5)), "gps_p90": f(_q(gps, .9)),
            "cap": st.get("cap"), "chan_cap": caps[0] if caps else None,      # tổng của miner / phần của MỘT kênh
            "room": round(float(c[3] or 0), 2) if c else None, "chans": c[4] if c else None,
            "offer_min": om[0] if om else None, "offer_age_m": (now - int(om[1])) // 60 if om else None,
            "turn_s": st.get("turn_s"), "turn_max": st.get("turn_max"),
            "turn_age_m": (now - int(st["turn_at"])) // 60 if st.get("turn_at") else None,
            "slow_fails": len([t for t in st.get("slow_fails") or [] if now - int(t) < ms.DAY])}


def live_offer(miner: str, now: int) -> dict:
    """Offer miner đăng trên explorer (chỉ đọc, không xin offer): cọc tối thiểu và thời hạn của offer mới nhất."""
    try:
        r = requests.get(f"{EXPLORER}/api/session-offers", headers=UA, timeout=15, params={"miner": miner, "limit": "20"})
        r.raise_for_status()
        rows = [x["offer"] for x in r.json().get("data") or [] if isinstance(x, dict) and isinstance(x.get("offer"), dict)]
    except Exception as e:  # noqa: BLE001
        return {"lo_err": type(e).__name__}
    if not rows:
        return {"lo_n": 0}
    o = max(rows, key=lambda x: int(str(x.get("validUntil") or x.get("expiresAt") or x.get("expiry") or 0)))
    return {"lo_n": len(rows), "lo_min": round(int(str(o.get("minEscrow") or 0)) / 1e18, 3), "lo_dur": o.get("maxDuration"),
            "lo_mins": sorted({round(int(str(x.get("minEscrow") or 0)) / 1e18, 3) for x in rows})}


def own_states() -> dict:
    p = Path(os.environ.get("STATE_FILE") or ROOT / "state.json")
    try:
        st = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        print("[stab] không có state.json — chỉ dùng số liệu mạng (không có kết quả của chính ví)")
        return {}
    return (st.get(fd.KEY) or {}).get("miners") or {}


def main() -> int:
    now = int(time.time())
    miners = configured_miners()
    disc = discovered_miners(miners)
    if disc:
        print(f"[stab] + {len(disc)} miner qwen3-14b agent tự tìm (chưa có trong cấu hình)")
    miners = miners + disc
    only = os.environ.get("FLOP_STAB_ONLY", "").split()
    if only:
        miners = [m for m in miners if any(m["miner"].startswith(x) for x in only if len(x) >= 8)]
    print(f"[stab] {len(miners)} miner ứng viên (có endpoint), explorer {EXPLORER}, tối đa {MAX_PAGES} trang/miner")
    silk = silk_listed()
    print(f"[stab] SilkNodes: trang miner liệt kê {len(silk)} ví (chỉ tham khảo; bảng Paid/Gₙ không còn trong HTML)")
    owns = own_states()
    nets, states, info, picks = {}, {}, {}, {}
    toks = int(os.environ.get("FLOP_DIRECT_MAX_TOKENS") or 1024)
    with ThreadPoolExecutor(max_workers=3) as ex:
        hist = list(ex.map(lambda m: history(m["miner"], now), miners))
    keys = next((sorted(r) for rows, _ in hist for r in rows if ms.classify(r, now) == "paid"), [])
    print(f"[stab] trường của một kênh PAID: {' '.join(keys)}")
    for i, m in enumerate(miners):
        a = m["miner"]
        rows, err = hist[i]
        nets[a] = ms.net_stats(rows, now) if rows or not err else None
        states[a] = owns.get(fd._mkey(a)) or {}
        picks[a] = pick_stats(rows, states[a], now)
        if only:
            picks[a].update(live_offer(a, now))
        why = fd.miner_ready(m["endpoint"], a, model=m.get("model") or "", genesis=flop_agent_claim.DEFAULT_GENESIS)
        if not why:
            why = fd.miner_info_check(m["endpoint"], m.get("model") or "", toks)
        info[a] = {"endpoint": m["endpoint"], "ready": why or "sẵn sàng", "err": err, "silk": a in silk,
                   "new": bool(m.get("new")), "model": m.get("model") or "", "cap": cap_of(states[a])}
        if (i + 1) % 10 == 0:
            print(f"[stab] đã đọc {i + 1}/{len(miners)} miner")
    ranked = ms.rank([m["miner"] for m in miners], nets, states, now)
    ok_ready = [(a, r) for a, r in ranked if not r["excl"] and info[a]["ready"] == "sẵn sàng"]
    print("\n=== TOP 20 THEO ĐỘ ỔN ĐỊNH (không bị loại, endpoint sẵn sàng) ===")
    for i, (a, r) in enumerate(ok_ready[:20], 1):
        host = re.sub(r"^https?://", "", info[a]["endpoint"])[:38]
        op, on = r["own"]
        tn = ms.TIERS[r["tier"]][0] if r.get("tier") is not None else "-"
        print(f"{i:2d}. {a[:8]}… nấc {tn} điểm {r['score']:.3f} | {r['tier_why']} | {ms.describe(nets[a])} | ví {op}/{on} | {host}"
              + (f" | {', '.join(r['flags'])}" if r["flags"] else "") + (" | có trên SilkNodes" if info[a]["silk"] else ""))
    if disc:
        print("\n=== MINER TỰ TÌM ĐẠT NẤC (ứng viên thêm vào cấu hình; [cand] = địa chỉ endpoint model) ===")
        for a, r in ok_ready:
            if not info[a]["new"] or r.get("tier") is None:
                continue
            cap, room = info[a]["cap"]
            print(f"- {a[:8]}… nấc {ms.TIERS[r['tier']][0]} điểm {r['score']:.3f} | {r['tier_why']} | "
                  f"cap {cap if cap is not None else '?'} GFLOP/s {room} | {ms.describe(nets[a])}")
            print(f"[cand] {a} {info[a]['endpoint']} {info[a]['model']} | tier={r['tier']} score={r['score']:.4f} "
                  f"cap={cap if cap is not None else ''}")
    for a, r in ranked:                              # một dòng JSON mỗi miner, để chọn nhóm ưu tiên
        net = nets[a] or {}
        print("[pick] " + json.dumps({"miner": a, "endpoint": info[a]["endpoint"], "model": info[a]["model"],
                                      "new": info[a]["new"], "tier": r.get("tier"), "score": round(r["score"], 4),
                                      "excl": r["excl"] or "", "ready": info[a]["ready"][:60], "own": r["own"],
                                      "r50": [(net.get("r50") or {}).get("paid"), (net.get("r50") or {}).get("decided")],
                                      "d1": [(net.get("d1") or {}).get("paid"), (net.get("d1") or {}).get("decided")],
                                      "to10": net.get("recent10_timeouts"), **picks[a]}, ensure_ascii=False))
    cnt = {t[0]: sum(1 for _, r in ok_ready if r.get("tier") == i) for i, t in enumerate(ms.TIERS)}
    print(f"\n[stab] miner sẵn sàng theo nấc: {cnt}, không đạt nấc: {sum(1 for _, r in ok_ready if r.get('tier') is None)}")
    print("\n=== BỊ LOẠI TẠM ===")
    for a, r in ranked:
        if r["excl"]:
            print(f"- {a[:8]}… {r['excl']} | {ms.describe(nets[a])}")
    print("\n=== ENDPOINT KHÔNG SẴN SÀNG ===")
    for a, r in ranked:
        if not r["excl"] and info[a]["ready"] != "sẵn sàng":
            print(f"- {a[:8]}… điểm {r['score']:.3f} | {info[a]['ready'][:120]}")
    bad = [a for a in nets if nets[a] is None]
    if bad:
        print(f"\n[stab] explorer lỗi với {len(bad)} miner: {' '.join(x[:8] for x in bad)}")
    print("\nDRY RUN: không xin offer, không mở kênh, không gửi giao dịch.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
