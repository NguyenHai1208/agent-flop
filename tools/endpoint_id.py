"""Chạy tay (workflow endpoint-id): với mỗi endpoint miner, đọc GET /session/info (công khai, không ký) để lấy địa chỉ
miner, model, trạng thái sẵn sàng; tuỳ chọn in trang tổng hợp (vd. flopmesh.com/live). Chỉ đọc, không seed."""
import json
import os
import sys
import urllib.request

UA = "agent-flop-endpoint-id/1"


def get(url, timeout=15):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json, text/html"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read(400_000).decode(errors="replace")


def find(d, keys):
    if isinstance(d, dict):
        for k, v in d.items():
            if k in keys and isinstance(v, (str, int, float, bool)):
                yield k, v
            yield from find(v, keys)
    elif isinstance(d, list):
        for x in d:
            yield from find(x, keys)


def main():
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    page = os.environ.get("ID_PAGE", "").strip()
    if page:
        try:
            st, txt = get(page)
            print(f"== {page} HTTP {st} ({len(txt)} ký tự)")
            try:
                d = json.loads(txt)
            except ValueError:
                d = None
            if isinstance(d, dict) and isinstance(d.get("miners"), list):
                print(f"updated={d.get('updated')} feeMultiplier={d.get('feeMultiplier')} indexer={d.get('indexerUrl')}")
                for m in d["miners"]:
                    if isinstance(m, dict):
                        print("MINER " + " ".join(str(m.get(k)) for k in (
                            "name", "miner", "endpoint", "model", "ready", "gasPaused", "capacity_free_slots",
                            "in_progress", "latencyMs", "minEscrowFlop", "maxDurationSeconds")))
            else:
                print(txt[:6000])
        except Exception as e:
            print(f"== {page} LỖI {e!r}"[:300])
    keys = {"miner", "minerAddress", "miner_address", "address", "account", "model", "modelId", "is_ready", "ready",
            "capGflopsPerSec", "version"}
    for ep in os.environ.get("ID_ENDPOINTS", "").split():
        ep = ep.rstrip("/")
        try:
            st, txt = get(ep + "/session/info")
            try:
                d = json.loads(txt)
                got = {}
                for k, v in find(d, keys):
                    got.setdefault(k, v)
                print(f"{ep} HTTP {st} {json.dumps(got, ensure_ascii=False)[:400]}")
            except ValueError:
                print(f"{ep} HTTP {st} không phải JSON: {txt[:200]!r}")
        except Exception as e:
            print(f"{ep} LỖI {e!r}"[:300])
    return 0


if __name__ == "__main__":
    sys.exit(main())
