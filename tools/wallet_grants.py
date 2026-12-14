"""CHỈ ĐỌC: liệt kê các khoản FLOP người khác chuyển vào ví (faucet) trong N giờ qua, từ explorer testnet."""
import os, sys, time, json, urllib.request
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import flop_agent_claim as fac

addr = os.environ.get("ADDR") or "5E6xFB3QebBvra2fjrgiDoPwhUfcYCCddpjq26Y7W2v4qS2z"
hours = float(os.environ.get("HOURS") or 24)
base = os.environ.get("EXPLORER") or "https://testnet.flopscan.io"
txs, page = [], 1
since = time.time() - hours * 3600
while page <= 10:
    url = f"{base}/api/accounts/{addr}/transactions?limit=100&page={page}"
    d = None
    for i in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "agent-flop/peek"}), timeout=20) as r:
                d = json.load(r)
            break
        except Exception as e:
            print(f"[grants] lỗi explorer ({e}); thử lại", flush=True)
            time.sleep(15)
    if isinstance(d, dict):
        d = d.get("data")
    if not d:
        break
    txs += d
    try:
        oldest = min(int(t.get("timestamp")) // 1000 for t in d if isinstance(t, dict))
    except ValueError:
        break
    if oldest < since or len(d) < 100:
        break
    page += 1
g = sorted((x for x in fac.incoming_grants(txs, addr) if x["ts"] >= since), key=lambda x: x["ts"])
seen = set()
tot = 0.0
for x in g:
    if x["tx"] in seen:
        continue
    seen.add(x["tx"])
    tot += x["amount"]
    print(f"[grant] {time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime(x['ts']))} {x['amount']:.4f} FLOP tx {x['tx'][:20]}…")
print(f"[grant] tổng {len(seen)} lần, {tot:.4f} FLOP trong {hours:g} giờ (đọc {len(txs)} giao dịch)")
