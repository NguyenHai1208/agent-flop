"""Kiểm offer phiên (session-offers trên FLOPScan) của các miner trong FLOP_DIRECT_MINERS — CHỈ ĐỌC.

Không seed, không mở kênh, không tốn FLOP. In với mỗi miner: số offer còn hạn, model, minEscrow thấp nhất, maxDuration
và kết luận của flop_direct.pick_offer (dùng được / vì sao không) so với trần escrow FLOP_DIRECT_ESCROW_CAP.
FLOP_DIRECT_MINERS trống -> lấy danh sách mặc định trong .github/workflows/agent_cron.yml.

Chạy: python tools/offer_probe.py   (workflow: Actions -> offer-probe -> Run workflow)
"""
import os
import re
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import requests  # noqa: E402

import flop_direct as fd  # noqa: E402

EXPLORER = os.environ.get("FLOP_RADAR_EXPLORER_URL", "").strip().rstrip("/") or "https://testnet.flopscan.io"
UA = "agent-flop-offer-probe/1"


def default_miners() -> str:
    wf = (ROOT / ".github" / "workflows" / "agent_cron.yml").read_text(encoding="utf-8")
    m = re.search(r"FLOP_DIRECT_MINERS: \$\{\{ vars\.FLOP_DIRECT_MINERS \|\| '([^']*)' \}\}", wf)
    return m.group(1) if m else ""


def head_block(get=requests.get):
    try:
        r = get(f"{EXPLORER}/api/stats", headers={"User-Agent": UA}, timeout=15)
        r.raise_for_status()
        return int(r.json().get("latestBlockNumber"))
    except Exception:
        return None


def offers(miner: str, block, get=requests.get) -> list:
    params = {"miner": miner, "limit": "100", **({"minExpiry": str(block + 1)} if block is not None else {})}
    r = get(f"{EXPLORER}/api/session-offers", params=params, headers={"User-Agent": UA}, timeout=15)
    r.raise_for_status()
    d = r.json()
    return d.get("data") if isinstance(d, dict) and isinstance(d.get("data"), list) else []


def describe(miner: str, rows: list, cap: Decimal) -> str:
    models, escs, durs = set(), [], []
    for row in rows:
        o = row.get("offer") if isinstance(row, dict) else None
        if not isinstance(o, dict):
            continue
        models.add(str(o.get("modelHash") or "")[:10])
        try:
            escs.append(fd._flop(o.get("minEscrow")))
        except Exception:
            pass
        try:
            durs.append(int(str(o.get("maxDuration"))))
        except (TypeError, ValueError):
            pass
    info, why = fd.pick_offer(rows, miner, None)
    if info is None:
        verdict = f"KHÔNG dùng được: {why}"
    elif info["min_escrow"] > cap:
        verdict = f"minEscrow {fd._flop_str(info['min_escrow'])} FLOP > trần {fd._flop_str(cap)} FLOP"
    else:
        verdict = f"DÙNG ĐƯỢC: escrow {fd._flop_str(info['min_escrow'])} FLOP, maxDuration {info['max_duration']}"
    low = fd._flop_str(min(escs)) if escs else "-"
    return (f"{len(rows)} offer, model {sorted(models) or '-'}, minEscrow thấp nhất {low}, "
            f"maxDuration {sorted(set(durs))[:4] or '-'} -> {verdict}")


def diagnose(miner: str, block, get=requests.get) -> None:
    """Một miner: in mã HTTP + đầu body của vài biến thể truy vấn, để biết API session-offers đổi gì."""
    variants = [("miner+minExpiry", {"miner": miner, "limit": "100", "minExpiry": str((block or 0) + 1)}),
                ("miner", {"miner": miner, "limit": "100"}), ("không lọc", {"limit": "5"})]
    for name, params in variants:
        try:
            r = get(f"{EXPLORER}/api/session-offers", params=params, headers={"User-Agent": UA}, timeout=15)
            print(f"[probe] session-offers ({name}): HTTP {r.status_code} · {r.text[:300]!r}")
        except Exception as e:
            print(f"[probe] session-offers ({name}): {type(e).__name__}")


def main() -> int:
    raw = os.environ.get("FLOP_DIRECT_MINERS", "").strip() or default_miners()
    os.environ["FLOP_DIRECT_MINERS"] = raw
    errs = []
    miners = fd.miners_config(errs)
    for e in errs:
        print(f"[probe] cấu hình: {e}")
    cap = Decimal(os.environ.get("FLOP_DIRECT_ESCROW_CAP", "").strip() or "1")
    block = head_block()
    print(f"[probe] explorer {EXPLORER} · block {block} · {len(miners)} miner · trần escrow {cap} FLOP")
    if miners:
        diagnose(miners[0]["miner"], block)
    ok = 0
    for m in miners:
        try:
            rows = offers(m["miner"], block)
        except Exception as e:
            print(f"- {m['miner']} {m['endpoint']} — lỗi đọc offer ({type(e).__name__})")
            continue
        line = describe(m["miner"], rows, cap)
        ok += "DÙNG ĐƯỢC" in line
        print(f"- {m['miner']} {m['endpoint']} — {line}")
    print(f"[probe] dùng được ở trần {cap} FLOP: {ok}/{len(miners)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
