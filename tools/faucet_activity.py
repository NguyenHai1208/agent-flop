"""CHỈ ĐỌC: các giao dịch gần đây của ví faucet (signer) trên explorer testnet — faucet có đang cấp cho ví nào không."""
import os, sys, time, json, urllib.request
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import flop_agent_claim as fac

signer = os.environ.get("SIGNER") or ""
base = os.environ.get("EXPLORER") or "https://testnet.flopscan.io"
if not signer:
    with urllib.request.urlopen(urllib.request.Request("https://faucet.flop.network/limits",
                                                       headers={"User-Agent": "agent-flop/peek"}), timeout=20) as r:
        lim = json.load(r)
    fau = lim.get("faucet") or {}
    signer = fau.get("signer") or ""
    q = (fau.get("agent") or {}).get("queue")
    print(f"[faucet] status={fau.get('status')} balance={fau.get('balanceFlop')} queue={q} asOf={lim.get('asOf')}")
txs = None
for i in range(4):
    try:
        url = f"{base}/api/accounts/{signer}/transactions?limit=100"
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "agent-flop/peek"}), timeout=20) as r:
            d = json.load(r)
        txs = d.get("data") if isinstance(d, dict) else d
        break
    except Exception as e:
        print(f"[faucet] lỗi explorer ({e}); thử lại", flush=True)
        time.sleep(15)
now = time.time()
for t in (txs or [])[:60]:
    if not isinstance(t, dict):
        continue
    ts = int(t.get("timestamp") or 0) // 1000
    sec, meth, params = str(t.get("section") or ""), str(t.get("method") or ""), t.get("params")
    n, tot = 0, 0
    calls = params[0] if sec.lower() == "utility" and isinstance(params, list) and params and isinstance(params[0], list) \
        else [{"section": sec, "method": meth, "args": params}]
    for c in calls:
        if not isinstance(c, dict) or str(c.get("section") or "").lower() != "balances":
            continue
        a = c.get("args")
        v = a[1] if isinstance(a, list) and len(a) >= 2 else (a.get("value") if isinstance(a, dict) else None)
        v = fac._planck(v)
        if v:
            n += 1
            tot += v
    print(f"[faucet] {time.strftime('%m-%d %H:%M:%SZ', time.gmtime(ts))} ({int((now - ts) // 60)} phút trước) "
          f"{sec}.{meth} ok={t.get('success')} {n} ví, {tot / fac._PLANCK:g} FLOP")
