"""tools/presign_faucet.py + tools/send_presigned_claim.py: ký sẵn không lưu seed; gửi đúng giờ, giữ nonce khi faucet
bận, thử lại mỗi 20 giây có giới hạn, không gõ lặp khi bị từ chối, bỏ qua khi ví đã nhận trong 24 giờ."""
import importlib.util
import json

import pytest
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import flop_agent_claim as fac
import flop_gateway


@pytest.fixture(autouse=True)
def _no_slot(monkeypatch):
    """Các test cũ dùng giờ bất kỳ: tắt lịch khung giờ của máy nhà; test khung giờ tự bật lại."""
    monkeypatch.setenv("FAUCET_SLOT_OFFSET_MIN", "off")
    monkeypatch.setenv("FLOP_FAUCET_ASYNC", "on")          # test xin bất đồng bộ; test cách gửi thường tự tắt


def _load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).parent / "tools" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ps = _load("presign_faucet")
sp = _load("send_presigned_claim")

SEED = "22" * 32
KEY = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(SEED))
ADDR = flop_gateway.wallet_address(KEY)
GEN = fac.DEFAULT_GENESIS
DAY0 = 1_795_910_400                      # 2026-11-29 00:00:00Z
LIMITS = {"faucet": {"status": "open", "agent": {"claimPath": "/v1/testnet/agent-claims"}}}


def _get(url):
    return (200, {"network": "testnet", "genesisHash": GEN}) if url.endswith("/chain") else (200, LIMITS)


def _doc(days=2):
    return ps.build(KEY, ADDR, GEN, ps.slot_times("2026-11-29", days, ps.DEFAULT_SLOTS))


def _post(responses, sent):
    it = iter(responses)

    def post(url, body):
        sent.append(body)
        st, data = next(it)
        return st, data, {}
    return post


# --- ký sẵn ------------------------------------------------------------------------------------------------------

def test_presign_writes_verifiable_signatures_and_no_seed(tmp_path):
    out = tmp_path / "p.json"
    code = ps.main(["--expect", ADDR, "--days", "3", "--out", str(out), "--start", "2026-11-29"],
                   prompt=lambda p: SEED, get=_get, now=DAY0)
    assert code == 0
    raw = out.read_text(encoding="utf-8")
    assert SEED not in raw and SEED.upper() not in raw
    doc = json.loads(raw)
    assert doc["address"] == ADDR and doc["genesis"] == GEN and len(doc["claims"]) == 216         # 3 ngày x 72 khung (20 phút)
    first = doc["claims"][0]
    assert first["not_before"] == DAY0 + 5 * 60 and first["nonce"] == str(first["not_before"] * 1000)
    gaps = {b["not_before"] - a["not_before"] for a, b in zip(doc["claims"], doc["claims"][1:])}
    assert gaps == {1200}                                       # 20 phút nào cũng có chữ ký: mở máy lúc nào cũng gửi được
    pub = KEY.public_key()
    for c in doc["claims"]:
        pub.verify(bytes.fromhex(c["signature"][2:]), fac.message(GEN, ADDR, c["nonce"]))
    nonces = [int(c["nonce"]) for c in doc["claims"]]
    assert nonces == sorted(nonces) and len(set(nonces)) == len(nonces)


def test_presign_refuses_wrong_seed_or_wrong_chain(tmp_path):
    out = tmp_path / "p.json"
    assert ps.main(["--expect", "5CFP215CEbCtDduwG1Nzu5rmYXKfHc47wSATUi1oRvrkQnUP", "--out", str(out)],
                   prompt=lambda p: SEED, get=_get, now=DAY0) == 1 and not out.exists()
    bad = lambda url: (200, {"network": "devnet", "genesisHash": GEN})   # noqa: E731
    assert ps.main(["--expect", ADDR, "--out", str(out)], prompt=lambda p: SEED, get=bad, now=DAY0) == 1
    assert not out.exists()


# --- gửi theo lịch -----------------------------------------------------------------------------------------------

def test_before_next_ts_nothing_is_called():
    calls = []
    st = {"next_ts": DAY0 + 999999}
    out = sp.run(_doc(), st, DAY0, get=lambda u: calls.append(u), post=None, txs_fn=lambda a: calls.append(a))
    assert out == "wait" and calls == []


def test_sends_latest_due_slot_and_waits_a_day():
    sent, st = [], {}
    now = DAY0 + 20 * 3600                                      # 20:00Z: khung 19:45 đã tới
    ok = (200, {"success": True, "txHash": "0xabc"})
    out = sp.run(_doc(), st, now, get=_get, post=_post([ok], sent), txs_fn=lambda a: [])
    assert out.startswith("claimed") and sent[0]["nonce"] == str((DAY0 + 19 * 3600 + 45 * 60) * 1000)
    assert sent[0]["address"] == ADDR and st["next_ts"] == int(now) + sp.REFILL_WAIT and "pending" not in st


def test_busy_faucet_retries_every_20s_bounded_then_keeps_the_same_nonce():
    sent, naps, st = [], [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get, post=_post([(503, {"reason": "faucet_busy", "queue": "busy"})] * sp.TRIES, sent),
                 txs_fn=lambda a: [], sleep=naps.append, log=lambda m: None)
    assert out == "busy-retry-later" and len(sent) == sp.TRIES and naps == [sp.PAUSE_SEC] * (sp.TRIES - 1)
    assert len({b["nonce"] for b in sent}) == 1 and st["pending"] == sent[0]["nonce"]
    assert st["next_ts"] == now + sp.BUSY_WAIT
    sent2 = []                                                  # lượt lịch sau: CÙNG nonce dù đã có khung mới hơn
    sp.run(_doc(), st, now + 3700, get=_get, post=_post([(200, {"success": True, "txHash": "0x1"})], sent2),
           txs_fn=lambda a: [])
    assert sent2[0]["nonce"] == sent[0]["nonce"]


def test_refusal_is_final_and_honours_retry_after():
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get,
                 post=_post([(429, {"reason": "agent_cooldown", "retryAfterSeconds": 5000})], sent), txs_fn=lambda a: [])
    assert out == "refused:429:agent_cooldown" and len(sent) == 1
    assert st["next_ts"] == now + 5000 and sent[0]["nonce"] in st["used"] and "pending" not in st


def test_recent_grant_on_chain_skips_the_faucet():
    calls = []
    grant = {"hash": "0xg", "method": "batchAll", "section": "utility", "sender": "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw",
             "success": True, "timestamp": str((DAY0 + 19 * 3600) * 1000),
             "params": [[{"section": "balances", "method": "transferKeepAlive",
                          "args": {"dest": {"Id": ADDR}, "value": "10,000,000,000,000,000,000"}}]]}
    st = {}
    # Cấp 19:00Z, chưa chi gì -> 20:00Z chưa xin (không phí lượt theo IP), hẹn 20 phút.
    out = sp.run(_doc(), st, DAY0 + 20 * 3600, get=lambda u: calls.append(u), post=None, txs_fn=lambda a: [grant])
    assert out == "wait-spend" and calls == [] and st["next_ts"] == DAY0 + 20 * 3600 + sp.REFILL_WAIT
    # Vừa cấp 10 phút trước -> chờ đủ 20 phút tính từ khoản cấp.
    st = {}
    out = sp.run(_doc(), st, DAY0 + 19 * 3600 + 600, get=lambda u: calls.append(u), post=None, txs_fn=lambda a: [grant])
    assert out == "already-granted" and calls == [] and st["next_ts"] == DAY0 + 19 * 3600 + sp.REFILL_WAIT


def test_spent_after_grant_claims_again_without_waiting_a_day():
    grant = {"hash": "0xg", "method": "batchAll", "section": "utility", "sender": "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw",
             "success": True, "timestamp": str((DAY0 + 19 * 3600) * 1000),
             "params": [[{"section": "balances", "method": "transferKeepAlive",
                          "args": {"dest": {"Id": ADDR}, "value": "10,000,000,000,000,000,000"}}]]}
    spend = {"hash": "0xs", "method": "openChannel", "section": "computeChannels", "sender": ADDR, "success": True,
             "timestamp": str((DAY0 + 19 * 3600 + 900) * 1000), "params": []}
    sent = []
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), {}, now, get=_get, post=_post([(200, {"success": True, "txHash": "0xnew"})], sent),
                 txs_fn=lambda a: [spend, grant], sleep=lambda s: None)
    assert out.startswith("claimed") and len(sent) == 1


def test_agent_spend_missing_retries_in_twenty_minutes():
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get, post=_post([(403, {"reason": "agent_spend_missing"})], sent),
                 txs_fn=lambda a: [], sleep=lambda s: None)
    assert out == "refused:403:agent_spend_missing" and st["next_ts"] == now + sp.SPEND_MISSING_WAIT
    assert sent[0]["nonce"] in st["used"]


def test_closed_faucet_or_no_due_slot_waits_without_posting():
    sent = []
    closed = lambda u: (_get(u) if u.endswith("/chain") else (200, {"faucet": {"status": "daily_cap_reached"}}))  # noqa: E731
    st = {}
    assert sp.run(_doc(), st, DAY0 + 20 * 3600, get=closed, post=_post([], sent), txs_fn=lambda a: []) \
        == "faucet-closed:daily_cap_reached" and sent == []
    st2 = {}
    assert sp.run(_doc(), st2, DAY0 + 60, get=_get, post=_post([], sent), txs_fn=lambda a: []) == "no-signature"
    late = DAY0 + 10 * 86400
    assert sp.run(_doc(), {}, late, get=_get, post=_post([], sent), txs_fn=lambda a: []) == "no-signature:file-exhausted"
    assert sent == []


def test_genesis_mismatch_never_posts():
    sent = []
    other = lambda u: (200, {"network": "testnet", "genesisHash": "0x" + "11" * 32}) if u.endswith("/chain") else (200, LIMITS)  # noqa: E731
    assert sp.run(_doc(), {}, DAY0 + 20 * 3600, get=other, post=_post([], sent), txs_fn=lambda a: []) == "chain-mismatch"
    assert sent == []


def test_claim_after_waking_in_the_morning_uses_the_slot_just_passed():
    # Máy ngủ qua đêm, mở lúc 01:22Z: khung 01:05 (17 phút trước) được gửi, không phải khung cũ của tối hôm trước.
    sent = []
    now = DAY0 + 86400 + 3600 + 22 * 60
    sp.run(_doc(), {}, now, get=_get, post=_post([(200, {"success": True, "txHash": "0x1"})], sent), txs_fn=lambda a: [])
    assert sent[0]["nonce"] == str((DAY0 + 86400 + 3600 + 5 * 60) * 1000)


def test_dust_transfer_from_a_stranger_is_not_a_faucet_grant():
    # Testnet 29/11 08:32Z: một ví lạ chuyển 0.001 FLOP vào ví agent -> trước đây bị coi là "đã nhận faucet", hoãn 24 giờ.
    dust = {"hash": "0xdust", "method": "transferKeepAlive", "section": "balances",
            "sender": "5DLeyzzMT2jVaN14Vv9xjdeEuTmCFAf9bo72hGh4pL7LHo9h", "success": True,
            "timestamp": str((DAY0 + 19 * 3600) * 1000), "params": [{"Id": ADDR}, "1,000,000,000,000,000"]}
    st = {}
    out = sp.run(_doc(), st, DAY0 + 20 * 3600, get=lambda u: (500, None), post=None, txs_fn=lambda a: [dust])
    assert out != "already-granted" and not st.get("last_ok_ts")


def test_grant_pending_then_429_counts_as_granted(monkeypatch):
    # Testnet 30/11 07:04Z: faucet trả grant_pending (đang xếp hàng cấp) rồi 429 -> 10 FLOP về ví 07:05Z. Trước đây lịch
    # coi là bị từ chối và xin lại (bị từ chối) mỗi giờ suốt 24 giờ.
    monkeypatch.setattr(sp, "PAUSE_SEC", 0)
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get, sleep=lambda s: None, txs_fn=lambda a: [],
                 post=_post([(503, {"reason": "grant_pending"}), (429, {})], sent))
    assert out == "granted-queued:429" and len(sent) == 2 and sent[0]["nonce"] == sent[1]["nonce"]
    assert st["last_ok_ts"] == now and st["next_ts"] == now + sp.REFILL_WAIT and "pending" not in st


def test_plain_429_without_a_queued_grant_is_still_a_refusal(monkeypatch):
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get, sleep=lambda s: None, txs_fn=lambda a: [], post=_post([(429, {})], sent))
    assert out == "refused:429:" and not st.get("last_ok_ts") and st["next_ts"] == now + 3600


def test_cloudflare_html_429_keeps_the_nonce_and_waits(monkeypatch):
    # 01/12 08:38Z: Cloudflare trước faucet trả 429 trang HTML (không JSON) -> yêu cầu chưa tới faucet, không phải từ chối.
    monkeypatch.setattr(sp, "PAUSE_SEC", 0)
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get, sleep=lambda s: None, txs_fn=lambda a: [],
                 post=_post([(503, {"error": "Faucet busy; retry with the same nonce"}), (429, None)], sent))
    assert out == "edge-rate-limited:429" and len(sent) == 2
    assert st["pending"] == sent[0]["nonce"] and sent[0]["nonce"] not in (st.get("used") or [])
    assert st["next_ts"] == now + sp.EDGE_LIMIT_WAIT + sp.EDGE_MARGIN_SEC and not st.get("last_ok_ts")
    sent2 = []                                                  # lượt sau: CÙNG nonce
    sp.run(_doc(), st, st["next_ts"] + 1, get=_get, txs_fn=lambda a: [],
           post=_post([(200, {"success": True, "txHash": "0x1"})], sent2))
    assert sent2[0]["nonce"] == sent[0]["nonce"]


def test_busy_error_field_is_logged(monkeypatch):
    monkeypatch.setattr(sp, "PAUSE_SEC", 0)
    logs, sent = [], []
    sp.run(_doc(), {}, DAY0 + 20 * 3600, get=_get, sleep=lambda s: None, txs_fn=lambda a: [], log=logs.append,
           post=_post([(503, {"error": "Faucet busy; retry with the same nonce"})] * sp.TRIES, sent))
    assert "Faucet busy" in logs[0]


def test_edge_block_wait_counts_from_the_block_not_the_run_start(monkeypatch):
    # 02/12: lượt bắt đầu 10:44:30, bị Cloudflare chặn 10:44:55 (Retry-After 1 giờ) -> hẹn 11:44:31 vẫn còn bị chặn.
    sent, st = [], {}
    now = DAY0 + 20 * 3600

    def post(url, data):
        sent.append(data)
        if len(sent) <= 3:
            return 503, {"reason": "faucet_busy", "queue": "busy"}, {}
        return 429, None, {"Retry-After": "3600"}
    out = sp.run(_doc(), st, now, get=_get, sleep=lambda s: None, txs_fn=lambda a: [], post=post)
    assert out == "edge-rate-limited:429" and len(sent) == 4
    assert st["next_ts"] == now + 3 * sp.PAUSE_SEC + 3600 + sp.EDGE_MARGIN_SEC


def test_log_option_appends_output_to_a_file(tmp_path, monkeypatch):
    import sys as _sys
    log = tmp_path / "logs" / "claim.log"
    monkeypatch.setattr(_sys, "stdout", _sys.stdout)
    monkeypatch.setattr(_sys, "stderr", _sys.stderr)
    assert sp.main(["--file", str(tmp_path / "missing.json"), "--log", str(log)]) == 1
    _sys.stdout.flush()
    assert "chưa có chữ ký ký sẵn" in log.read_text(encoding="utf-8")


# --- ví mới ------------------------------------------------------------------------------------------------------

def test_sender_drops_old_wallet_schedule_when_file_is_for_a_new_wallet(tmp_path, monkeypatch):
    f = tmp_path / "faucet_presigned.json"
    f.write_text(json.dumps(_doc()), encoding="utf-8")
    sf = tmp_path / "faucet_presigned_state.json"
    sf.write_text(json.dumps({"address": "5OldWallet", "next_ts": 9_999_999_999, "used": ["1"]}), encoding="utf-8")
    seen = {}
    monkeypatch.setattr(sp, "run_watch", lambda doc, state, now, **kw: seen.update(state) or "ok")
    assert sp.main(["--file", str(f)]) == 0
    assert seen == {"address": ADDR, "refill_rules": 1}
    assert json.loads(sf.read_text(encoding="utf-8"))["address"] == ADDR


def test_new_wallet_seed_goes_to_clipboard_only_and_presigns_for_it(tmp_path, monkeypatch, capsys):
    nw = _load("new_wallet")
    monkeypatch.setattr(nw.pf, "DEFAULT_DIR", tmp_path)
    old = tmp_path / "faucet_presigned.json"
    old.write_text(json.dumps({"address": "5HUnkR5zOLD", "claims": [{}]}), encoding="utf-8")
    board = []
    assert nw.main(prompt=lambda _p: board[0], confirm=lambda _p: "", clip=lambda t: board.append(t) or True,
                   get=_get, now=DAY0 + 600) == 0
    seed = board[0]
    assert len(seed) == 64 and board[-1] == ""                       # clipboard xoá ở cuối
    out = capsys.readouterr().out
    assert seed not in out
    addr = flop_gateway.wallet_address(Ed25519PrivateKey.from_private_bytes(bytes.fromhex(seed)))
    doc = json.loads(old.read_text(encoding="utf-8"))
    assert doc["address"] == addr and len(doc["claims"]) > 6000 and seed not in old.read_text(encoding="utf-8")
    assert (tmp_path / "faucet_presigned.5HUnkR5z.old.json").exists()
    assert (tmp_path / "wallet_address.txt").read_text(encoding="utf-8").strip() == addr


def test_new_wallet_stops_when_the_pasted_seed_does_not_match(tmp_path, monkeypatch):
    nw = _load("new_wallet")
    monkeypatch.setattr(nw.pf, "DEFAULT_DIR", tmp_path)
    assert nw.main(prompt=lambda _p: "11" * 32, confirm=lambda _p: "", clip=lambda t: True, get=_get) == 1
    assert not (tmp_path / "faucet_presigned.json").exists()


# --- ghim IP -----------------------------------------------------------------------------------------------------

def test_set_ip_auto_and_manual_and_off(tmp_path):
    f = tmp_path / "allowed_ip.txt"
    assert sp.set_ip(f, "auto", get=lambda u: "203.0.113.7\n") == 0
    assert sp.allowed_ips(f) == {"203.0.113.7"}
    assert sp.set_ip(f, "198.51.100.1") == 0 and sp.allowed_ips(f) == {"198.51.100.1"}
    assert sp.set_ip(f, "not-an-ip") == 1 and sp.allowed_ips(f) == {"198.51.100.1"}
    assert sp.set_ip(f, "off") == 0 and not f.exists()
    assert sp.set_ip(f, "auto", get=lambda u: "garbage") == 1 and not f.exists()


def _setup(tmp_path, ip):
    f = tmp_path / "faucet_presigned.json"
    f.write_text(json.dumps(_doc()), encoding="utf-8")
    if ip:
        (tmp_path / "allowed_ip.txt").write_text(ip + "\n", encoding="utf-8")
    return f


def test_wrong_ip_sends_nothing_and_keeps_schedule(tmp_path, monkeypatch):
    f = _setup(tmp_path, "203.0.113.7")
    monkeypatch.setattr(sp, "public_ips", lambda get=None: {"198.51.100.9"})
    monkeypatch.setattr(sp, "run_watch", lambda *a, **k: pytest.fail("không được gửi"))
    assert sp.main(["--file", str(f)]) == 0
    st = json.loads((tmp_path / "faucet_presigned_state.json").read_text(encoding="utf-8"))
    assert st["last_outcome"] == "wrong-ip" and "pending" not in st and "next_ts" not in st


def test_unknown_ip_also_sends_nothing(tmp_path, monkeypatch):
    f = _setup(tmp_path, "203.0.113.7")
    monkeypatch.setattr(sp, "public_ips", lambda get=None: set())
    monkeypatch.setattr(sp, "IP_RETRY_PAUSE_SEC", 0)
    monkeypatch.setattr(sp, "run_watch", lambda *a, **k: pytest.fail("không được gửi"))
    assert sp.main(["--file", str(f)]) == 0


def test_matching_ip_or_no_pin_sends(tmp_path, monkeypatch):
    called = []
    monkeypatch.setattr(sp, "run_watch", lambda doc, state, now, **k: called.append(1) or "ok")
    f = _setup(tmp_path, "203.0.113.7")
    monkeypatch.setattr(sp, "public_ips", lambda get=None: {"203.0.113.7", "2001:db8::1"})
    assert sp.main(["--file", str(f)]) == 0
    (tmp_path / "allowed_ip.txt").unlink()
    monkeypatch.setattr(sp, "public_ips", lambda get=None: pytest.fail("không ghim thì không hỏi IP"))
    assert sp.main(["--file", str(f)]) == 0 and called == [1, 1]


def test_not_due_yet_does_not_look_up_ip(tmp_path, monkeypatch):
    f = _setup(tmp_path, "203.0.113.7")
    (tmp_path / "faucet_presigned_state.json").write_text(
        json.dumps({"address": ADDR, "watch": {"wallet": ADDR, "next_ts": 9_999_999_999}}), encoding="utf-8")
    monkeypatch.setattr(sp, "public_ips", lambda get=None: pytest.fail("chưa tới giờ thì không hỏi IP"))
    assert sp.main(["--file", str(f)]) == 0


# --- proxy cố định -----------------------------------------------------------------------------------------------

import requests as _rq  # noqa: E402


def test_proxy_url_forms_and_mask():
    assert sp.check_proxy_url("http://203.0.113.10:8080") == ""
    assert sp.check_proxy_url("http://user:p%40ss@203.0.113.10:8080") == ""
    assert "cổng" in sp.check_proxy_url("http://203.0.113.10")
    assert "http://" in sp.check_proxy_url("ftp://203.0.113.10:1080")
    assert "mật khẩu" in sp.check_proxy_url("http://user@203.0.113.10:8080")
    assert sp.mask_proxy("http://user:secret@1.2.3.4:80") == "http://user:***@1.2.3.4:80"
    assert sp.mask_proxy("http://1.2.3.4:80") == "http://1.2.3.4:80"


def test_proxy_precedence(tmp_path, monkeypatch):
    monkeypatch.delenv("FAUCET_PROXY_URL", raising=False)
    monkeypatch.setattr(sp, "PROXY_URL", "")
    assert sp.resolve_proxy(tmp_path) == ""
    (tmp_path / "proxy_url.txt").write_text("# comment\nhttp://9.9.9.9:1\n", encoding="utf-8")
    assert sp.resolve_proxy(tmp_path) == "http://9.9.9.9:1"
    monkeypatch.setenv("FAUCET_PROXY_URL", "http://8.8.8.8:2")
    assert sp.resolve_proxy(tmp_path) == "http://8.8.8.8:2"
    monkeypatch.setattr(sp, "PROXY_URL", "http://7.7.7.7:3")
    assert sp.resolve_proxy(tmp_path) == "http://7.7.7.7:3"


def _fake_session(monkeypatch, behave):
    seen = []

    def request(self, method, url, **kw):
        seen.append((url, kw.get("proxies"), kw.get("timeout"), self.trust_env))
        return behave(url)
    monkeypatch.setattr(_rq.sessions.Session, "request", request)
    return seen


class _Resp:
    def __init__(self, code, data):
        self.status_code, self._d = code, data

    def json(self):
        return self._d


def test_every_request_goes_through_the_proxy_with_15s_cap(monkeypatch):
    seen = _fake_session(monkeypatch, lambda u: _Resp(200, {"ip": "203.0.113.10"}))
    sp.install_proxy("http://u:p@203.0.113.10:8080")
    sp.install_proxy("http://u:p@203.0.113.10:8080")              # cài 2 lần không bọc chồng
    _rq.get("https://faucet.example/chain", timeout=30)
    _rq.post("https://faucet.example/claim", json={}, timeout=5)
    assert sp.proxy_ip() == ("203.0.113.10", None)
    px = {"http": "http://u:p@203.0.113.10:8080", "https": "http://u:p@203.0.113.10:8080"}
    _rq.post("https://faucet.example/claim", json={}, timeout=(30, 100))          # lượt xin: chỉ kẹp phần kết nối
    assert seen.pop()[2] == (15, 100)
    assert [(s[1], s[2], s[3]) for s in seen] == [(px, 15, False), (px, 5, False), (px, 15, False)]


def test_proxy_errors_are_explained(monkeypatch):
    def boom(exc):
        def b(u):
            raise exc
        return b
    _fake_session(monkeypatch, boom(_rq.exceptions.ProxyError("Tunnel connection failed: 407 Proxy Authentication Required")))
    sp.install_proxy("http://u:bad@203.0.113.10:8080")
    assert "407" in sp.proxy_ip()[1]
    _fake_session(monkeypatch, boom(_rq.exceptions.ProxyError("Cannot connect to proxy")))
    sp.install_proxy("http://203.0.113.10:8080")
    assert "proxy chết" in sp.proxy_ip()[1]
    _fake_session(monkeypatch, boom(_rq.exceptions.ConnectTimeout()))
    sp.install_proxy("http://203.0.113.10:8080")
    assert "15 giây" in sp.proxy_ip()[1]


def test_dead_proxy_stops_before_any_faucet_call(tmp_path, monkeypatch, capsys):
    f = tmp_path / "faucet_presigned.json"
    f.write_text(json.dumps(_doc()), encoding="utf-8")
    monkeypatch.setattr(sp, "PROXY_URL", "http://u:secret@203.0.113.10:8080")
    monkeypatch.setattr(sp, "install_proxy", lambda url: None)
    monkeypatch.setattr(sp, "proxy_ip", lambda: (None, "proxy không phản hồi trong 15 giây"))
    monkeypatch.setattr(sp, "run_watch", lambda *a, **k: pytest.fail("không được gửi"))
    assert sp.main(["--file", str(f)]) == 2
    out = capsys.readouterr().out
    assert "secret" not in out and "u:***@" in out and not (tmp_path / "faucet_presigned_state.json").exists()


def test_live_proxy_prints_ip_then_runs(tmp_path, monkeypatch, capsys):
    f = tmp_path / "faucet_presigned.json"
    f.write_text(json.dumps(_doc()), encoding="utf-8")
    monkeypatch.setattr(sp, "PROXY_URL", "http://203.0.113.10:8080")
    monkeypatch.setattr(sp, "install_proxy", lambda url: None)
    monkeypatch.setattr(sp, "proxy_ip", lambda: ("203.0.113.10", None))
    monkeypatch.setattr(sp, "run_watch", lambda doc, state, now, **k: "ok")
    assert sp.main(["--file", str(f)]) == 0
    assert "IP đang dùng: 203.0.113.10" in capsys.readouterr().out


def test_proxy_file_written_by_powershell_with_bom(tmp_path, monkeypatch):
    monkeypatch.delenv("FAUCET_PROXY_URL", raising=False)
    monkeypatch.setattr(sp, "PROXY_URL", "")
    (tmp_path / "proxy_url.txt").write_bytes("﻿http://u:p@198.51.100.5:39527\r\n".encode("utf-8"))
    url = sp.resolve_proxy(tmp_path)
    assert url == "http://u:p@198.51.100.5:39527" and sp.check_proxy_url(url) == ""
    (tmp_path / "allowed_ip.txt").write_bytes("﻿198.51.100.5\r\n".encode("utf-8"))
    assert sp.allowed_ips(tmp_path / "allowed_ip.txt") == {"198.51.100.5"}


def test_socks5_proxy_form_is_accepted(monkeypatch):
    import sys
    import types
    monkeypatch.setitem(sys.modules, "socks", types.ModuleType("socks"))   # CI không cài PySocks
    assert sp.check_proxy_url("socks5h://u:p@198.51.100.5:39527") == ""
    assert sp.check_proxy_url("socks5://198.51.100.5:1080") == ""


def _post3(responses, sent):
    it = iter(responses)

    def post(url, body):
        sent.append(body)
        return next(it)
    return post


def test_async_claim_with_presigned_signature_polls_the_receipt():
    sent, seen, st = [], [], {}
    now = DAY0 + 20 * 3600
    chain = {"network": "testnet", "genesisHash": GEN, "asyncClaims": True}

    def get(url):
        return (200, chain) if url.endswith("/chain") else (200, LIMITS)

    def status(url, receipt):
        seen.append((url, receipt))
        return 200, {"status": "finalized", "txHash": "0xbeef"}, {}

    out = sp.run(_doc(), st, now, get=get, post=_post3([(202, {"status": "pending", "receipt": "rc"},
                                                         {"Retry-After": "3"})], sent),
                 txs_fn=lambda a: [], sleep=lambda s: None, log=lambda m: None, status=status)
    assert sent[0]["async"] is True and out.startswith("claimed-async")
    assert seen[0][0].endswith(fac.STATUS_PATH) and seen[0][1] == "rc" and "receipt" not in st
    assert st["next_ts"] == int(now) + 3 + sp.REFILL_WAIT                # tính từ lúc nhận kết quả (sau 3 giây chờ)


def test_faucet_queue_busy_moves_to_a_higher_presigned_nonce_never_a_lower_one():
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    inner = (503, {"reason": "faucet_busy", "retryAfterSeconds": 100})
    out = sp.run(_doc(), st, now, get=_get, post=_post([inner], sent), txs_fn=lambda a: [], sleep=lambda s: None,
                 log=lambda m: None)
    assert out == "retry-new-nonce:503:faucet_busy" and sent[0]["nonce"] in st["used"] and "pending" not in st
    sent2 = []
    out2 = sp.run(_doc(), st, now + 200, get=_get, post=_post([], sent2), txs_fn=lambda a: [], sleep=lambda s: None,
                  log=lambda m: None)
    assert sent2 == [] and out2.startswith("no-signature")             # khung cũ hơn không được gửi
    sent3 = []
    sp.run(_doc(), st, now + 1300, get=_get, post=_post([(200, {"success": True, "txHash": "0x2"})], sent3),
           txs_fn=lambda a: [], sleep=lambda s: None, log=lambda m: None)
    assert int(sent3[0]["nonce"]) > int(sent[0]["nonce"])


def test_stale_nonce_from_parallel_agent_moves_to_next_frame_soon():
    sent, st = [], {}
    now = DAY0 + 20 * 3600
    out = sp.run(_doc(), st, now, get=_get, post=_post([(409, {"reason": "nonce_not_increasing"})], sent),
                 txs_fn=lambda a: [], sleep=lambda s: None)
    assert out.startswith("refused-nonce") and st["next_ts"] == now + 300 and sent[0]["nonce"] in st["used"]


def test_old_24h_schedule_is_dropped_once_for_refill_rules():
    calls = []
    ok = DAY0 + 11 * 3600
    st = {"last_ok_ts": ok, "next_ts": ok + fac.DAY + 120}
    out = sp.run(_doc(), st, DAY0 + 20 * 3600, get=lambda u: calls.append(u) or (500, None), post=None,
                 txs_fn=lambda a: None, sleep=lambda s: None)
    assert out != "wait" and st["refill_rules"] == 1
    st2 = {"refill_rules": 1, "last_ok_ts": ok, "next_ts": ok + fac.DAY + 120}
    assert sp.run(_doc(), st2, DAY0 + 20 * 3600, get=None, post=None, txs_fn=None) == "wait"


def test_home_burst_only_in_its_slot_and_retries_at_the_next_slot(monkeypatch):
    monkeypatch.delenv("FAUCET_SLOT_OFFSET_MIN")
    calls, st = [], {}
    # 20:15Z là khung của GitHub: máy nhà không gọi faucet, hẹn đúng đầu khung sau (20:25Z).
    out = sp.run(_doc(), st, DAY0 + 20 * 3600 + 900, get=lambda u: calls.append(u) or _get(u), post=None,
                 txs_fn=lambda a: [])
    assert out == "wait-slot" and not calls and st["next_ts"] == DAY0 + 20 * 3600 + 1500
    # 20:27Z: đợt chạy, xong trước 20:35Z (khung GitHub), lần sau đúng 20:45Z.
    sent, naps, st = [], [], {}
    now = DAY0 + 20 * 3600 + 1620
    out = sp.run(_doc(), st, now, get=_get, post=_post([(503, {"reason": "faucet_busy", "queue": "busy"})] * sp.TRIES, sent),
                 txs_fn=lambda a: [], sleep=naps.append, log=lambda m: None)
    assert out == "busy-retry-later" and 120 + sum(naps) <= 600 - fac.SLOT_END_MARGIN_SEC
    assert len(sent) == len(naps) + 1 <= sp.TRIES
    assert st["next_ts"] == DAY0 + 20 * 3600 + 2700


def test_ip_lookup_failure_is_retried_before_skipping_the_slot():
    answers, naps, logs = [set(), set(), {"171.229.24.212"}], [], []
    cur = sp.public_ips_retry(get_ips=lambda: answers.pop(0), sleep=naps.append, log=logs.append)
    assert cur == {"171.229.24.212"} and naps == [sp.IP_RETRY_PAUSE_SEC] * 2 and len(logs) == 2
    naps = []
    assert sp.public_ips_retry(get_ips=lambda: set(), sleep=naps.append, log=lambda m: None) == set()
    assert len(naps) == sp.IP_RETRY_TRIES - 1


# --- canh hàng đợi (25/12) ---------------------------------------------------------------------------------------

import test_flop_agent_claim as tf  # noqa: E402

BUSY_EDGE = (503, {"reason": "faucet_busy", "queue": "busy", "retryAfterSeconds": 25}, {})
ACCEPT = (202, {"receipt": "secret-rcpt", "retryAfterSeconds": 5}, {})
NOON = DAY0 + 12 * 3600 + 6 * 60          # 12:06Z: khung 12:05 vừa tới giờ, khung sau 12:25


def _w(monkeypatch, c, st, post, is_open=lambda t: True, txs=(), paid=5.0, status=None, logs=None, run_sec=270, mode="on"):
    monkeypatch.setenv("FAUCET_WATCH", mode)
    limits = tf._queue_get(c, is_open)

    def get(url):
        code, data = limits(url)
        return code, ({**data, "asyncClaims": True} if url.endswith("/chain") else data)
    return sp.run_watch(_doc(), st, c.t, get=get, post=post, txs_fn=lambda a: list(txs), sleep=c.sleep,
                        log=(logs if logs is not None else []).append, status=status or (lambda u, r: (503, {}, {})), paid_fn=lambda a, s: paid, run_sec=run_sec)


def test_watch_sends_the_presigned_signature_when_the_queue_opens_and_retries_at_the_faucets_hint(monkeypatch):
    c = tf._Clock(monkeypatch, NOON)
    bodies, inner = [], c.post(BUSY_EDGE)
    out = _w(monkeypatch, c, st := {}, lambda u, b: bodies.append(b) or inner(u, b), lambda t: t >= NOON + 100)
    want = max((x for x in _doc()["claims"] if x["not_before"] <= NOON), key=lambda x: x["not_before"])
    assert out.startswith("retry:503") and 0 <= c.sent[0][0] - (NOON + 100) <= 7       # gửi trong vài giây sau khi mở
    assert {(b["nonce"], b["signature"]) for b in bodies} == {(want["nonce"], want["signature"])}   # bận: giữ chữ ký
    assert all(b["async"] is True for b in bodies) and len(bodies) >= 4
    assert all(25 <= b[0] - a[0] <= 40 for a, b in zip(c.sent, c.sent[1:]))
    assert c.t - NOON <= 275 and st["watch"]["nonce"] == want["nonce"]                 # xong trước lần gọi 5 phút sau


def test_watch_follows_the_receipt_to_the_grant_then_waits_until_it_is_spent(monkeypatch):
    c, st, logs, seen = tf._Clock(monkeypatch, NOON), {}, [], []
    answers = iter([(202, {"status": "pending", "retryAfterSeconds": 10}, {}),
                    (200, {"status": "finalized", "amount": 13, "txHash": "0xpaid"}, {})])
    out = _w(monkeypatch, c, st, c.post(ACCEPT), status=lambda u, r: seen.append(r) or next(answers), logs=logs)
    assert out == "claimed-async" and seen == ["secret-rcpt"] * 2 and len(c.sent) == 1
    assert "secret-rcpt" not in " ".join(logs) and not st["watch"].get("nonce")
    c.t = NOON + 600
    assert _w(monkeypatch, c, st, c.post(BUSY_EDGE), paid=0.2) == "wait-spend" and len(c.sent) == 1
    c.t = NOON + 1200                                                                  # đã chi đủ, có chữ ký 12:25
    assert _w(monkeypatch, c, st, c.post(BUSY_EDGE), paid=1.0).startswith("retry:503")
    assert int(c.sent[-1][1]) > int(c.sent[0][1])


def test_watch_second_502_uses_a_newer_signature_only_when_one_is_due(monkeypatch):
    bad = (502, None, {fac.BODY_KEY: "error code: 502 upstream"})
    c, st, logs = tf._Clock(monkeypatch, NOON), {}, []
    _w(monkeypatch, c, st, c.post(bad), logs=logs)
    assert len({n for _, n in c.sent}) == 1 and any("chữ ký ký sẵn kế tiếp" in x for x in logs)
    assert any("upstream" in x for x in logs)
    c.t = NOON + 20 * 60
    _w(monkeypatch, c, st, c.post(bad))
    assert int(c.sent[-1][1]) == (DAY0 + 12 * 3600 + 25 * 60) * 1000                   # không dùng trước giờ của chữ ký


def test_watch_waits_for_the_next_signature_when_the_faucet_burned_this_one(monkeypatch):
    dead = (503, {"reason": "faucet_busy", "retryAfterSeconds": 10}, {})
    c, st = tf._Clock(monkeypatch, NOON), {}
    assert _w(monkeypatch, c, st, c.post(dead)) == "no-signature" and len(c.sent) == 1
    assert st["watch"]["next_ts"] == DAY0 + 12 * 3600 + 25 * 60
    c.t = NOON + 300
    assert _w(monkeypatch, c, st, c.post(dead)) == "wait"
    c.t = DAY0 + 12 * 3600 + 24 * 60 + 30                                              # chữ ký tới giờ ngay trong lần chạy
    _w(monkeypatch, c, st, c.post(BUSY_EDGE))
    assert c.sent[1][0] >= DAY0 + 12 * 3600 + 25 * 60 and c.sent[1][1] != c.sent[0][1]


def test_watch_takes_over_the_old_state_and_never_reuses_a_finished_nonce(monkeypatch):
    first = str((DAY0 + 12 * 3600 + 5 * 60) * 1000)
    c, st = tf._Clock(monkeypatch, NOON), {"pending": first, "used": [str(int(first) - 1200_000)], "next_ts": NOON + 900}
    _w(monkeypatch, c, st, c.post(BUSY_EDGE))
    assert {n for _, n in c.sent} == {first} and "pending" not in st                   # không chờ hẹn 20 phút của cách cũ
    c2 = tf._Clock(monkeypatch, NOON)
    assert _w(monkeypatch, c2, {"used": [first]}, c2.post(BUSY_EDGE)) == "no-signature" and not c2.sent
    c3 = tf._Clock(monkeypatch, NOON)
    st3 = {"next_ts": NOON + 900, "last_outcome": "edge-rate-limited:429"}
    assert _w(monkeypatch, c3, st3, c3.post(BUSY_EDGE)) == "wait" and not c3.sent      # IP đang bị chặn: vẫn nghỉ


def test_watch_notices_a_grant_won_elsewhere_and_a_too_low_nonce(monkeypatch):
    grant = {"success": True, "sender": "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw", "section": "balances",
             "method": "transferKeepAlive", "params": [ADDR, "13000000000000000000"], "timestamp": (NOON - 60) * 1000, "hash": "0xg"}
    c = tf._Clock(monkeypatch, NOON)
    st = {"watch": {"wallet": ADDR, "nonce": "1", "receipt": "r", "last_ok_ts": NOON - 9000}}
    assert _w(monkeypatch, c, st, c.post(BUSY_EDGE), txs=[grant], paid=0.0) == "wait-spend" and not c.sent
    assert st["watch"]["last_ok_ts"] == NOON - 60 and "receipt" not in st["watch"]
    low = (409, {"reason": "nonce_too_low", "error": "nonce"}, {})
    c = tf._Clock(monkeypatch, NOON)
    out = _w(monkeypatch, c, st := {}, c.post(low))
    assert out == "refused-nonce:409:nonce_too_low" and st["watch"]["next_ts"] - c.t <= 61


def test_main_checks_the_pinned_ip_even_when_the_old_schedule_says_wait(tmp_path, monkeypatch):
    f = tmp_path / "faucet_presigned.json"
    f.write_text(json.dumps(_doc()), encoding="utf-8")
    (tmp_path / "allowed_ip.txt").write_text("1.2.3.4\n", encoding="utf-8")
    sf = tmp_path / "faucet_presigned_state.json"
    sf.write_text(json.dumps({"address": ADDR, "refill_rules": 1, "next_ts": 9_999_999_999}), encoding="utf-8")
    monkeypatch.setattr(sp, "public_ips_retry", lambda: {"5.6.7.8"})
    ran = []
    monkeypatch.setattr(sp, "run_watch", lambda *a, **k: ran.append("watch") or "ok")
    monkeypatch.setattr(sp, "run", lambda *a, **k: ran.append("old") or "ok")
    assert sp.main(["--file", str(f)]) == 0 and not ran
    (tmp_path / "allowed_ip.txt").unlink()
    sp.main(["--file", str(f)])
    monkeypatch.setenv("FAUCET_WATCH", "off")
    sp.main(["--file", str(f)])
    assert ran == ["watch", "old"]


def test_default_mode_and_github_take_turns_15_tries_every_20_minutes(monkeypatch):
    """Lịch 25/12 + hướng dẫn 26/12: mỗi bên 20 phút một đợt 15 lượt, lượt sau đúng giờ faucet hẹn (25 s), hai bên không chồng nhau."""
    monkeypatch.delenv("FAUCET_SLOT_OFFSET_MIN", raising=False)
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    monkeypatch.delenv("FLOP_FAUCET_SPREAD_SEC", raising=False)
    monkeypatch.delenv("FLOP_FAUCET_ASYNC", raising=False)
    start, runs = DAY0 + 12 * 3600, {}
    for lane in ("home", "github"):
        c, st, rec, free = tf._Clock(monkeypatch, start), {}, {}, 0
        for i in range(24):                                                  # 2 giờ, mỗi 5 phút một lần chạy
            c.t = start + 300 * i + 40
            if c.t < free:
                continue                                                     # lần trước chưa xong: lịch bỏ qua lần này
            if lane == "home":
                out = _w(monkeypatch, c, st, c.post(BUSY_EDGE), mode="")
                st = json.loads(json.dumps(st))
            else:
                rec, out, _ = tf.fac.run_step(rec, tf.KEY, tf.ADDR, c.t, tf._get(), c.post(BUSY_EDGE), sleep=c.sleep, log=lambda m: None)
            assert out in ("wait", "wait-slot") or out.endswith("burst15"), out
            free = c.t
        t = [x for x, _ in c.sent]
        bursts = [t[i:i + 15] for i in range(0, len(t), 15)]
        assert len(bursts) == 6 and all(len(b) == 15 for b in bursts), len(t)
        assert all(25 <= y - x <= 27 for b in bursts for x, y in zip(b, b[1:]))
        assert all(1195 <= y[0] - x[0] <= 1205 for x, y in zip(bursts, bursts[1:]))
        runs[lane] = bursts
    both = sorted((b[0], b[-1]) for v in runs.values() for b in v)
    assert all(x[1] + 60 < y[0] for x, y in zip(both, both[1:]))


def test_burst_continues_the_nonce_and_receipt_the_queue_watch_left(monkeypatch):
    c, st = tf._Clock(monkeypatch, NOON), {}
    _w(monkeypatch, c, st, c.post(BUSY_EDGE))
    held = st["watch"]["nonce"]
    c2 = tf._Clock(monkeypatch, NOON + 60)
    st["watch"]["next_ts"] = 0
    out = _w(monkeypatch, c2, st, c2.post(BUSY_EDGE), mode="")
    assert out.endswith("burst15") and {n for _, n in c2.sent} == {held}
    st["watch"].update(receipt="r", receipt_at=NOON, next_ts=0)
    c3 = tf._Clock(monkeypatch, NOON + 600)
    paid = (200, {"status": "finalized", "amount": 10, "txHash": "0x1"}, {})
    assert _w(monkeypatch, c3, st, c3.post(BUSY_EDGE), mode="", status=lambda u, r: paid) == "claimed-async" and not c3.sent


def test_burst_outside_its_window_waits_for_the_next_one_without_asking(monkeypatch):
    monkeypatch.delenv("FAUCET_SLOT_OFFSET_MIN", raising=False)
    c, st = tf._Clock(monkeypatch, DAY0 + 12 * 3600 + 17 * 60), {}
    assert _w(monkeypatch, c, st, c.post(BUSY_EDGE), mode="") == "wait-slot" and not c.sent
    assert st["next_ts"] == DAY0 + 12 * 3600 + 25 * 60


def test_home_replaces_a_stuck_claim_with_the_next_signature(monkeypatch):
    first = str((DAY0 + 12 * 3600 + 5 * 60) * 1000)
    c = tf._Clock(monkeypatch, DAY0 + 12 * 3600 + 46 * 60)
    st = {"watch": {"wallet": ADDR, "nonce": first, "last_nonce": first, "receipt": "r", "receipt_at": NOON}}
    pending = (202, {"status": "pending"}, {"Retry-After": "5"})
    out = _w(monkeypatch, c, st, c.post(BUSY_EDGE), mode="", status=lambda u, r: pending)
    assert out.endswith("burst15") and {n for _, n in c.sent} == {str((DAY0 + 12 * 3600 + 45 * 60) * 1000)}


def test_both_lanes_send_the_same_claim_and_move_on_together(monkeypatch):
    """27/12: hai làn chung một đơn, không cần liên lạc với nhau; ví nhận tiền thì cả hai sang cùng một mốc mới."""
    for k in ("FAUCET_SLOT_OFFSET_MIN", "FLOP_FAUCET_SLOT_OFFSET_MIN", "FLOP_FAUCET_SPREAD_SEC", "FLOP_FAUCET_ASYNC"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(tf, "ADDR", ADDR)
    paid_at = NOON + 5 * 3600 + 600
    # Lúc bắt đầu mỗi làn còn giữ nonce riêng kiểu cũ, chưa từng tới faucet.
    old_h, old_g = str((NOON - 60) * 1000), str((NOON - 1500) * 1000 + 7)
    st = {"watch": {"wallet": ADDR, "nonce": old_h, "last_nonce": old_h, "edge": [old_h, True]}}
    rec, used = {"wallet": ADDR, "nonce": old_g, "last_nonce": old_g, "edge": [old_g, True]}, []
    for i in range(36):                                                      # 12 giờ
        t = NOON + 1200 * i
        txs = [tf._grant(paid_at)] if t > paid_at else []
        c = tf._Clock(monkeypatch, t)
        _w(monkeypatch, c, st, c.post(BUSY_EDGE), mode="", txs=txs)
        st, h = json.loads(json.dumps(st)), {n for _, n in c.sent}
        c = tf._Clock(monkeypatch, t + 600)
        rec, _, _ = fac.run_step(rec, tf.KEY, ADDR, c.t, tf._get(), c.post(BUSY_EDGE), sleep=c.sleep, log=lambda m: None,
                                 grants_fn=lambda a: [tf._grant(paid_at)] if c.t > paid_at else [], spent_since=5.0)
        rec, g = json.loads(json.dumps(rec)), {n for _, n in c.sent}
        if h and g:
            assert h == g and len(h) == 1, (i, h, g)
            used += [n for n in h if n not in used]
    assert len(used) == 3 and paid_at * 1000 < int(used[-1]) or len(used) == 4
    assert all(int(b) > int(a) for a, b in zip(used, used[1:]))


def test_home_sends_the_old_signature_again_after_a_502_when_the_next_is_not_due(monkeypatch):
    monkeypatch.delenv("FAUCET_SLOT_OFFSET_MIN", raising=False)
    monkeypatch.delenv("FLOP_FAUCET_ASYNC", raising=False)
    at = NOON - 60
    st = {"watch": {"wallet": ADDR, "last_ok_ts": at - 100, "last_outcome": "spent"}}
    c, ans = tf._Clock(monkeypatch, NOON), iter([(502, None, {})] + [BUSY_EDGE] * 20)
    assert ":burst" in _w(monkeypatch, c, st, c.post(lambda: next(ans)), mode="")
    assert len(c.sent) > 5 and {n for _, n in c.sent} == {str(at * 1000)}
