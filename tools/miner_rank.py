"""Xếp hạng miner theo BẰNG CHỨNG on-chain ở cỡ phiên của ví này (mặc định escrow ~0.5 FLOP) — CHỈ ĐỌC.

Vì sao: FLOPScan đã gỡ /api/session-offers nên không còn đọc được minEscrow của miner. Cách thay: xem kênh thật trên
explorer — miner nào đã SETTLE (PAID) các kênh escrow cỡ 0.5 FLOP của agent khác trong 24 giờ qua thì nhận cỡ đó.

1. Endpoint do operator tự đăng trong issue flop-labs/network (như miner-scout); bỏ host khớp FLOP_RANK_EXCLUDE
   (mặc định "tensormesh").
2. Kiểm info-proof trong image CLI ghim digest: chữ ký hợp lệ, đúng testnet, ready. Model nào cũng được (giá theo
   GFLOP như nhau; voucher = escrow đã settle).
3. Kênh của miner trên explorer trong FLOP_RANK_WINDOW_H giờ (mặc định 24): đếm kênh escrow trong
   [FLOP_RANK_ESCROW x 0.6, x 1.6] — PAID / đã có kết cục, số agent khác trả, kết cục gần nhất.
4. In bảng xếp hạng + các dòng dán thẳng vào FLOP_DIRECT_MINERS cho miner đạt: >= FLOP_RANK_MIN_PAID (2) kênh PAID cỡ đó
   từ >= 2 agent khác, tỉ lệ PAID cỡ đó >= FLOP_RANK_MIN_RATIO (0.5).

Không seed, không mở kênh, không tốn FLOP. Chạy: Actions -> miner-rank -> Run workflow.
"""
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import miner_scout as ms  # noqa: E402

PLANCK = 10 ** 18
EXPLORER_PAUSE_SEC = 45          # explorer 503 tạm thời: nghỉ rồi hỏi lại
EXPLORER_MAX_PAUSES = 6          # số lần nghỉ liên tiếp trước khi bỏ hẳn số liệu kênh


def _f(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


def size_stats(rows, now: float, escrow: float, window_s: int, self_pub: str = "") -> dict:
    """Số liệu kênh của một miner trong cửa sổ, chung và ở cỡ escrow [x0.6, x1.6]."""
    lo, hi = escrow * 0.6 * PLANCK, escrow * 1.6 * PLANCK
    now = int(now)
    out = {"all": 0, "all_paid": 0, "n": 0, "paid": 0, "decided": 0, "agents": set(), "latest": None, "latest_ts": 0}
    for r in rows or []:
        try:
            t = int(r.get("openedAt")) // 1000
            esc = int(r.get("escrow"))
        except (TypeError, ValueError, AttributeError):
            continue
        if now - t > window_s:
            continue
        pay = str(r.get("paymentStatus") or "").upper()
        out["all"] += 1
        out["all_paid"] += pay == "PAID"
        if not lo <= esc <= hi:
            continue
        out["n"] += 1
        decided = pay in ("PAID", "REFUNDED") or now - t > ms.fd.HEALTH_LOCKED_SEC
        out["decided"] += decided
        if pay == "PAID":
            out["paid"] += 1
            a = ms.ss58_pubkey(str(r.get("agent") or ""))
            if a and a != self_pub:
                out["agents"].add(a)
        if decided and t >= out["latest_ts"]:
            out["latest_ts"], out["latest"] = t, pay == "PAID"
    out["agents"] = len(out["agents"])
    out["ratio"] = out["paid"] / out["decided"] if out["decided"] else 0.0
    return out


def offer_terms(ep: str, post=None) -> dict:
    """Offer có chữ ký miner tự cấp (POST <endpoint>/session/offer — đường SDK LongSession.requestOffer), CHỈ ĐỌC:
    miner ký điều khoản, không mở kênh, không tốn FLOP. {"min": FLOP|None, "dur": block|None, "why": lý do khi không có}."""
    import requests
    post = post or requests.post
    try:
        r = post(ep.rstrip("/") + "/session/offer", data=b"", timeout=15, allow_redirects=False,
                 headers={"User-Agent": "agent-flop-miner-rank/1"})
    except Exception as e:
        return {"min": None, "dur": None, "why": type(e).__name__}
    if r.status_code != 200:
        try:
            why = str((r.json() or {}).get("error") or "")[:60]
        except Exception:
            why = ""
        return {"min": None, "dur": None, "why": f"HTTP {r.status_code} {why}".strip()}
    try:
        o = (r.json() or {}).get("offer") or {}
        return {"min": int(o["minEscrow"]) / PLANCK, "dur": int(o.get("maxDuration") or 0) or None,
                "turns": o.get("maxTurns"), "why": ""}
    except Exception:
        return {"min": None, "dur": None, "why": "offer hỏng"}


def main() -> int:
    now = time.time()
    escrow = _f("FLOP_RANK_ESCROW", 0.5)
    window_s = int(_f("FLOP_RANK_WINDOW_H", 24) * 3600)
    min_paid, min_ratio = int(_f("FLOP_RANK_MIN_PAID", 2)), _f("FLOP_RANK_MIN_RATIO", 0.5)
    exclude = [x.strip().lower() for x in (os.environ.get("FLOP_RANK_EXCLUDE", "tensormesh")).split(",") if x.strip()]
    self_pub = ms.ss58_pubkey(os.environ.get("FLOP_SCOUT_SELF", "").strip()) or ""

    found = ms.extract(ms.github_texts(os.environ.get("GITHUB_TOKEN", ""), now))
    eps = sorted(ep for ep in found if not any(x in ep.lower() for x in exclude))
    print(f"[rank] endpoint trong issue: {len(found)}, sau khi bỏ {exclude}: {len(eps)}; escrow {escrow} FLOP, "
          f"cửa sổ {window_s // 3600}h")
    ms.MAX_PROBES = max(ms.MAX_PROBES, len(eps))
    proofs = ms.probe(eps)

    rows, seen, explorer_down, ex_fails = [], set(), False, 0
    for ep in eps:
        pr = proofs.get(ep) or {}
        ss58 = found[ep]["accounts"].get(str(pr.get("account") or ""))
        if not (pr.get("ok") and pr.get("genesis") and pr.get("ready") and ss58):
            continue
        pub = ms.ss58_pubkey(ss58)
        if pub in seen or pub == self_pub:
            continue
        seen.add(pub)
        ch = [] if explorer_down else ms.explorer_channels(ss58)
        while ch is None and not explorer_down:
            # Explorer lỗi (thường 503 tạm thời): nghỉ rồi hỏi lại; chỉ bỏ hẳn sau EXPLORER_MAX_PAUSES lần nghỉ liên tiếp.
            ex_fails += 1
            if ex_fails > EXPLORER_MAX_PAUSES:
                print(f"[rank] explorer không trả lời từ {ss58[:8]}… — phần còn lại không có số liệu kênh")
                explorer_down = True
                break
            print(f"[rank] explorer lỗi ở {ss58[:8]}… — nghỉ {EXPLORER_PAUSE_SEC}s rồi thử lại ({ex_fails}/{EXPLORER_MAX_PAUSES})")
            time.sleep(EXPLORER_PAUSE_SEC)
            ms._EXPLORER_DOWN["down"] = False
            ch = ms.explorer_channels(ss58)
        if ch is None:
            ch = []
        else:
            ex_fails = 0
        st = size_stats(ch, now, escrow, window_s, self_pub)
        slug = str(pr.get("slug") or "").lower()
        mh = "0x" + str(pr.get("model_hash") or "").lower().removeprefix("0x")
        rows.append((st, ss58, ep, slug, mh))

    rows.sort(key=lambda x: (x[0]["paid"], x[0]["ratio"], x[0]["agents"]), reverse=True)
    print(f"[rank] miner ready + info-proof hợp lệ: {len(rows)}")
    print("[rank] PAID cỡ ~{0} / có kết cục · agent khác · gần nhất · (mọi cỡ PAID/kênh) · model · miner · endpoint"
          .format(escrow))
    good = []
    for st, ss58, ep, slug, mh in rows:
        last = {True: "PAID", False: "hỏng", None: "-"}[st["latest"]]
        print(f"[rank] {st['paid']:>3}/{st['decided']:<3} {st['ratio']:>4.0%} · {st['agents']} agent · {last:<4} · "
              f"({st['all_paid']}/{st['all']}) · {slug} · {ss58} · {ep}")
        if st["paid"] >= min_paid and st["agents"] >= 2 and st["ratio"] >= min_ratio and st["latest"] is not False:
            good.append(f"{ss58} {ep} {slug} {mh}")
    print(f"[rank] ĐẠT ({len(good)}): >= {min_paid} PAID cỡ ~{escrow} FLOP từ >= 2 agent khác, tỉ lệ >= {min_ratio:.0%}, "
          "kết cục gần nhất không hỏng")
    for g in good:
        print(f"[rank:line] {g}")

    # Mức cọc miner đang đòi NGAY BÂY GIỜ (offer ký sẵn). Kênh force dưới mức này miner không xác nhận.
    from concurrent.futures import ThreadPoolExecutor
    cap = _f("FLOP_RANK_OFFER_MAX", 9.0)
    with ThreadPoolExecutor(16) as ex:
        terms = list(ex.map(lambda x: offer_terms(x[2]), rows))
    priced = sorted(((t["min"], t, r) for t, r in zip(terms, rows) if t["min"] is not None), key=lambda x: x[0])
    print(f"[offer] miner cấp offer: {len(priced)}/{len(rows)}; mức cọc tối thiểu (FLOP) từ thấp tới cao:")
    for mn, t, (st, ss58, ep, slug, mh) in priced:
        print(f"[offer] {mn:>8.4f} · {t['dur']} block · {t.get('turns')} lượt · PAID 24h {st['all_paid']}/{st['all']} · "
              f"{slug} · {ss58} · {ep}")
    why = {}
    for t in terms:
        if t["min"] is None:
            why[t["why"]] = why.get(t["why"], 0) + 1
    print(f"[offer] không cấp offer: {dict(sorted(why.items(), key=lambda x: -x[1]))}")
    for mn, t, (st, ss58, ep, slug, mh) in priced:
        if mn <= cap:
            print(f"[offer:line] {ss58} {ep} {slug} {mh}  # minEscrow {mn:.4f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
