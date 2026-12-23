"""CHỈ ĐỌC (nhánh tạm): với mỗi miner trong data_pick/cand.json đọc info-proof, kênh trên explorer (nấc ổn định, cỡ cọc đã
PAID) và xin MỘT offer để biết mức cọc đang đòi. Không seed, không ký, không mở kênh."""
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import requests  # noqa: E402

import flop_direct as fd  # noqa: E402
import flop_gateway as fg  # noqa: E402
import miner_stability as ms  # noqa: E402

UA = {"User-Agent": "agent-flop miner-pick"}


def rows_of(a):
    for i in range(3):
        try:
            r = requests.get("https://testnet.flopscan.io/api/compute-channels", params={"miner": a, "limit": "100"},
                             headers=UA, timeout=20)
            if r.status_code == 200:
                return r.json().get("data") or []
        except Exception:
            pass
        time.sleep(5)
    return None


def one(c):
    a, e = c
    e = e.rstrip("/")
    now = int(time.time())
    out = {"a": a, "e": e}
    p = fd.info_proof(e, 12) or {}
    mi = p.get("model_identity") or {}
    try:
        out["match"] = fg.same_account(fg.ss58_encode(bytes.fromhex(str(p.get("account_id")).removeprefix("0x"))), a)
    except Exception:
        out["match"] = None
    out["ready"], out["model"] = p.get("ready"), str(mi.get("registry_model") or "")
    rows = rows_of(a)
    if rows is None:
        out["err"] = "explorer"
    else:
        n = ms.net_stats(rows, now)
        out["tier"], out["why"], out["secs"] = ms.tier(n, now)[0], ms.describe(n)[:150], n.get("secs")
        esc = sorted(int(r.get("escrow") or 0) / 1e18 for r in rows if str(r.get("paymentStatus")).upper() == "PAID")
        out["paid"], out["min_paid"] = len(esc), esc[:4]
        out["n05"] = sum(0.45 <= x <= 0.55 for x in esc)
    try:
        r = requests.post(e + "/session/offer", data=b"", timeout=15, allow_redirects=False, headers=UA)
        if r.status_code == 200:
            o = r.json().get("offer") or {}
            out["ask"], out["dur"] = int(o["minEscrow"]) / 1e18, int(o.get("maxDuration") or 0)
        else:
            m = re.search(r'"minEscrowFlop"\s*:\s*"?([0-9.]+)', r.text)
            out["ask"], out["no"] = float(m[1]) if m else None, f"{r.status_code} {r.text[:90]}"
    except Exception as x:
        out["ask"], out["no"] = None, type(x).__name__
    return out


cand = json.loads((Path(__file__).resolve().parents[1] / "data_pick/cand.json").read_text())
with ThreadPoolExecutor(6) as ex:
    for o in ex.map(one, cand):
        print("[pick] " + json.dumps(o, ensure_ascii=False), flush=True)
