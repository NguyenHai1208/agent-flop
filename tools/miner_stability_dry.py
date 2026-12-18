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
    print(f"[stab] {len(miners)} miner ứng viên (có endpoint), explorer {EXPLORER}, tối đa {MAX_PAGES} trang/miner")
    silk = silk_listed()
    print(f"[stab] SilkNodes: trang miner liệt kê {len(silk)} ví (chỉ tham khảo; bảng Paid/Gₙ không còn trong HTML)")
    owns = own_states()
    nets, states, info = {}, {}, {}
    toks = int(os.environ.get("FLOP_DIRECT_MAX_TOKENS") or 1024)
    for i, m in enumerate(miners):
        a = m["miner"]
        rows, err = history(a, now)
        nets[a] = ms.net_stats(rows, now) if rows or not err else None
        states[a] = owns.get(fd._mkey(a)) or {}
        why = fd.miner_ready(m["endpoint"], a, model=m.get("model") or "", genesis=flop_agent_claim.DEFAULT_GENESIS)
        if not why:
            why = fd.miner_info_check(m["endpoint"], m.get("model") or "", toks)
        info[a] = {"endpoint": m["endpoint"], "ready": why or "sẵn sàng", "err": err, "silk": a in silk}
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
