"""Chạy thử MỘT kênh nhiều lượt (ngữ cảnh nối tiếp) tới một miner, qua `flop launch claude --pay wallet` của CLI:
CLI mở kênh bằng LongSession (offer ký bởi miner, không force), dựng proxy cục bộ, chạy `claude` = tools/mt_agent.mjs
(gửi N lượt), rồi đóng kênh hợp tác. Escrow = MT_ESCROW (mặc định 1 FLOP, kể cả nạp thêm).

Bí mật: seed chỉ đi vào `keys import` qua biến môi trường (không nằm trên dòng lệnh), keystore + mật khẩu tạm,
thư mục tạm bị xoá trừ thư mục journal (in đường dẫn để --recover). Không in seed/mật khẩu.

Biến: MT_MINER, MT_ENDPOINT, MT_MODEL (mặc định qwen/qwen3-14b), MT_TURNS (15), MT_MAX_TOKENS (2048), MT_ESCROW (1),
MT_WORDS (1500), MT_CTX_CHARS (40000), MT_TIMEOUT_SEC (3000), MT_RPC (wss://testnet.flop.network), MT_JOURNAL_DIR.
"""
import json
import os
import secrets
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import flop_direct as fd  # noqa: E402
import flop_gateway as fg  # noqa: E402


def _e(name, default=""):
    return (os.environ.get(name) or "").strip() or default


def catalog_miners(model: str, quiet: bool = False) -> list:
    """Miner có giá (price_sources) cho model trong catalog gateway — launch --pay wallet chỉ nhận các miner này."""
    import urllib.request
    url = _e("MT_GATEWAY", "https://gateway.testnet.flop.network").rstrip("/") + "/v1/models"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "agent-flop"}), timeout=20) as r:
            data = json.loads(r.read().decode()).get("data") or []
    except Exception as e:  # noqa: BLE001
        print(f"[mt] đọc catalog lỗi: {type(e).__name__}")
        return []
    for entry in data:
        if str(entry.get("id", "")).lower() == model.lower():
            xf = entry.get("x-flop") or {}
            tools = "tools" in (entry.get("supported_parameters") or [])
            if not quiet:
                print(f"[mt] catalog {entry.get('id')}: tools={tools} max_out={(entry.get('top_provider') or {}).get('max_completion_tokens')}"
                  f" ctx={(xf.get('serving_profile') or {}).get('max_model_len') or entry.get('context_length')}")
            ps = xf.get("price_sources") or []
            if ps and not getattr(catalog_miners, "shown", False):
                catalog_miners.shown = True
                print("[mt] price_sources[0]: " + json.dumps(ps[0])[:600])
                print("[mt] x-flop keys: " + ",".join(sorted(xf.keys())))
            return [str(r.get("miner_address")) for r in ps if r.get("miner_address")]
    if not quiet:
        print(f"[mt] catalog không có model {model}: {len(data)} model " + ", ".join(str(e.get("id")) for e in data[:20]))
    return []


def main() -> int:
    for name in ("AGENT_PRIVATE_KEY", "FLOP_WALLET_SEED_HEX"):
        fd.actions_mask(*fd.seed_variants(os.environ.get(name, "")))
    import agent_cron
    wkey = fg.wallet_key(agent_cron.load_private_key())
    if wkey is None:
        print("[mt] thiếu khoá ví")
        return 1
    addr = fg.wallet_address(wkey)
    miner, endpoint = _e("MT_MINER"), _e("MT_ENDPOINT")
    model = _e("MT_MODEL", "qwen/qwen3-14b")
    escrow = _e("MT_ESCROW", "1")
    admitted = []
    t_end = time.time() + int(_e("MT_CATALOG_WAIT_SEC", "900"))
    n = 0
    while True:                             # catalog dao động (lúc 321 miner, lúc 0): đọc lại, gộp
        got = catalog_miners(model, quiet=n > 0)
        admitted = list(dict.fromkeys(admitted + got))
        n += 1
        if len(admitted) > 50 or time.time() > t_end:
            break
        time.sleep(15)
    print(f"[mt] đọc catalog {n} lần")
    print(f"[mt] catalog {model}: {len(admitted)} miner có giá: " + ", ".join(a[:8] + "…" for a in admitted[:40]))
    chosen = None                           # offer đã xin lúc chọn miner (miner chỉ cấp một offer mỗi lần)
    if miner in ("", "auto"):
        known = {}
        lst = _e("FLOP_DIRECT_MINERS")
        if not lst:
            import re
            wf = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                   ".github", "workflows", "agent_cron.yml")).read()
            m = re.search(r"FLOP_DIRECT_MINERS: \$\{\{ vars.FLOP_DIRECT_MINERS \|\| '([^']*)'", wf)
            lst = m.group(1) if m else ""
        for part in lst.split(";"):
            f = part.split()
            if len(f) >= 3 and f[2].lower() == model.lower():
                known[f[0]] = f[1]
        excl = [x.strip() for x in _e("MT_EXCLUDE").split(",") if x.strip()]
        only = _e("MT_ONLY").lower()          # chỉ miner có endpoint chứa chuỗi này (vd quantnode)
        pick = [a for a in admitted if a in known and not any(a.startswith(x) for x in excl)
                and (not only or only in known[a].lower())]
        print(f"[mt] miner vừa có giá trong catalog vừa có trong danh sách: {len(pick)}")
        if not pick:
            return 1
        miner, endpoint = pick[0], known[pick[0]]
        found, chosen = False, None
        t_off = time.time() + int(_e("MT_OFFER_WAIT_SEC", "1200"))
        rnd = 0
        while not found:
            rnd += 1
            for cand in pick:               # miner đầu tiên chịu ký offer (POST /session/offer) với cọc <= escrow
                try:
                    rows = fd.request_offer(known[cand])
                except Exception:  # noqa: BLE001
                    rows = []
                if rows:
                    me = int(str((rows[0].get("offer") or {}).get("minEscrow") or 0))
                    if me <= int(float(escrow) * 10**18):
                        miner, endpoint, found, chosen = cand, known[cand], True, rows
                        break
                    if rnd == 1:
                        print(f"[mt] {cand[:8]}… cọc tối thiểu {me / 1e18:g} FLOP > {escrow}")
                    continue
                if rnd == 1:
                    print(f"[mt] {cand[:8]}… không cấp offer: {fd.OFFER_STATUS.get(known[cand].rstrip('/'), '?')}")
            if found or time.time() > t_off:
                break
            time.sleep(30)
        print(f"[mt] xin offer {rnd} vòng")
        if not found:
            print("[mt] không miner nào nhận được mức cọc này")
            return 1
    elif admitted and miner not in admitted:
        print("[mt] miner này KHÔNG có giá trong catalog — CLI sẽ từ chối")
    if not miner or not endpoint:
        print("[mt] cần MT_MINER và MT_ENDPOINT")
        return 1
    timeout = int(_e("MT_TIMEOUT_SEC", "3000"))
    work = tempfile.mkdtemp(prefix="flop-mt-")
    os.chmod(work, 0o777)
    try:
        password = secrets.token_hex(24)
        fd.actions_mask(password)
        base, ks = fd.cli_command(work, [fd.SECRET_ENV, fd.PASSWORD_ENV], name=f"flop-mt-{secrets.token_hex(6)}")
        rc, so, se = fd._run(base + ["--output", "agent", "keys", "import", "--secret-env", fd.SECRET_ENV, "--out", ks,
                                     "--password-env", fd.PASSWORD_ENV, "--type", "ed25519"],
                             {fd.SECRET_ENV: "0x" + fg._raw_priv(wkey).hex(), fd.PASSWORD_ENV: password}, 120)
        imported = fd.last_json(so) or {}
        if rc != 0 or not fg.same_account(imported.get("address") or "", addr):
            print(f"[mt] keys import thất bại rc={rc}")
            return 1
        # Agent giả + đề bài
        os.makedirs(os.path.join(work, "bin"), exist_ok=True)
        os.makedirs(os.path.join(work, "home"), exist_ok=True)
        dst = os.path.join(work, "bin", "claude")
        shutil.copy(os.path.join(os.path.dirname(os.path.abspath(__file__)), "mt_agent.mjs"), dst)
        os.chmod(dst, 0o755)
        os.environ["FLOP_DIRECT_LONG_PROMPTS"] = "on"
        os.environ["FLOP_DIRECT_LONG_PROMPT_WORDS"] = _e("MT_WORDS", "1500")
        import long_prompts
        prompts = long_prompts.build_all(time.time())
        with open(os.path.join(work, "prompts.json"), "w") as f:
            json.dump(prompts, f)
        os.system(f"chmod -R a+rwX {work}")
        env = {
            fd.PASSWORD_ENV: password,
            "PATH": "/work/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            "HOME": "/work/home",
            "FLOP_MT_TURNS": _e("MT_TURNS", "15"),
            "FLOP_MT_MAX_TOKENS": _e("MT_MAX_TOKENS", "2048"),
            "FLOP_MT_CTX_CHARS": _e("MT_CTX_CHARS", "40000"),
            "FLOP_MT_PROMPTS": "/work/prompts.json",
        }
        # Indexer: FLOPScan không có /api/session-offers (404). Dùng OfferRelay cục bộ (loopback, docker mạng host):
        # phục vụ offer miner vừa tự ký (POST /session/offer); rỗng thì SDK tự xin offer từ miner.
        os.environ["FLOP_DIRECT_DOCKER_NETWORK"] = "host"
        relay = fd.OfferRelay()
        rows = chosen
        if rows is None:
            try:
                rows = fd.request_offer(endpoint)
            except Exception as e:  # noqa: BLE001
                rows = []
                print(f"[mt] xin offer lỗi: {type(e).__name__}")
        relay.put(miner, rows)
        o = (rows[0].get("offer") or {}) if rows else {}
        print(f"[mt] offer miner tự ký: {len(rows)} {fd.OFFER_STATUS.get(endpoint.rstrip('/'), '')} "
              + " ".join(f"{k}={o.get(k)}" for k in ("minEscrow", "maxDuration", "minDuration", "expiresAt") if k in o))
        name = f"mt-{int(time.time())}"
        base, ks = fd.cli_command(work, list(env), name=f"flop-mt-{secrets.token_hex(6)}")
        cmd = base + ["--network", "testnet", "--rpc", _e("MT_RPC", "wss://testnet.flop.network"),
                      "--keystore", ks, "--password-env", fd.PASSWORD_ENV,
                      "launch", "claude", "--pay", "wallet", "--agent-name", name,
                      "--miner", miner, "--endpoint", endpoint, "--model", model,
                      "--budget-flop", escrow, "--max-channel-flop", escrow, "--top-up-flop", escrow,
                      "--max-tokens", _e("MT_MAX_TOKENS", "2048"), "--indexer", _e("MT_INDEXER") or relay.url()]
        print(f"[mt] ví {addr[:8]}… miner {miner[:8]}… model {model} escrow {escrow} lượt {env['FLOP_MT_TURNS']}")
        t0 = time.time()
        for _try in range(5):
            rc, so, se = fd._run(cmd, env, timeout)
            if "no unique price for miner" not in (so + se) and "/v1/models right now" not in (so + se):
                break
            print("[mt] catalog lúc CLI đọc thiếu miner — thử lại sau 10 s")
            time.sleep(10)
        print(f"[mt] CLI thoát rc={rc} sau {int(time.time() - t0)} s")
        for line in (so + "\n" + se).splitlines():
            line = line.strip()
            if line and password not in line:
                print("[mt] " + line[:600])
        jd = os.path.join(work, "home", ".flop", "agents", "wallet", name)
        keep = _e("MT_JOURNAL_DIR")
        if keep and os.path.isdir(jd):
            os.makedirs(keep, exist_ok=True)
            shutil.copytree(jd, os.path.join(keep, name))
            print(f"[mt] journal lưu ở {os.path.join(keep, name)}")
        return 0
    finally:
        try:
            os.remove(os.path.join(work, "keystore.json"))
        except OSError:
            pass
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
