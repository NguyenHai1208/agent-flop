"""Chạy tay (workflow catalog-peek): in cấu trúc catalog gateway (/v1/models) — model, số miner có giá, các trường của
price_sources và mẫu vài dòng. Chỉ đọc, công khai, không ký."""
import json
import os
import sys
import urllib.request

URL = os.environ.get("CATALOG_URL") or "https://gateway.testnet.flop.network/v1/models"


def main():
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    req = urllib.request.Request(URL, headers={"User-Agent": "agent-flop-catalog-peek/1", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        d = json.loads(r.read(5_000_000).decode("utf-8", "replace"))
    rows = d.get("data") if isinstance(d, dict) else d
    print(f"top keys: {list(d)[:20] if isinstance(d, dict) else type(d).__name__}; models: {len(rows or [])}")
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        xf = row.get("x-flop") if isinstance(row.get("x-flop"), dict) else {}
        srcs = xf.get("price_sources") if isinstance(xf.get("price_sources"), list) else []
        keys = sorted({k for s in srcs if isinstance(s, dict) for k in s})
        print(f"\nMODEL {row.get('id')} | row keys {sorted(row)} | x-flop keys {sorted(xf)} | sources {len(srcs)}")
        print(f"  source keys: {keys}")
        for s in srcs[:3]:
            print("  sample:", json.dumps(s, ensure_ascii=False)[:600])
        other = {k: v for k, v in xf.items() if k != "price_sources"}
        print("  x-flop khác:", json.dumps(other, ensure_ascii=False)[:800])
        if "14b" in str(row.get("id") or "").lower() or os.environ.get("CATALOG_FULL"):
            print("  FULL row (trừ price_sources):", json.dumps(
                {k: v for k, v in row.items() if k != "x-flop"}, ensure_ascii=False)[:3000])
            print("  FULL x-flop:", json.dumps(other, ensure_ascii=False)[:6000])
            for s in srcs:
                extra = {k: v for k, v in s.items() if k not in ("miner_address", "version", "source", "effective_at",
                                                               "expires_at", "ratified_at", "flop_usd", "rounding")}
                print("  SRC", str(s.get("miner_address"))[:8], json.dumps(extra, ensure_ascii=False)[:300])
    return 0


if __name__ == "__main__":
    sys.exit(main())
