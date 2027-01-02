"""Test flop_direct — mua compute TRỰC TIẾP từ một miner (kênh đứng tên ví agent).

CLI chính thức và explorer được giả (runner/fetch_channel tiêm vào): không Docker, không Node, không mạng."""
import hashlib
import json
import os
import re
import sys
import threading
import time

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import agent_cron as ac
import flop_direct as fd
import flop_gateway as fg
import token_manager as tm

NOW = 1_800_000_000
KEY = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
ADDR = fg.wallet_address(KEY)
MINER = fg.ss58_encode(bytes([7]) * 32)
OTHER = fg.ss58_encode(bytes([9]) * 32)
CH = "0x" + "ab" * 32
CH2 = "0x" + "cd" * 32
MH = "0x" + "11" * 32
MH2 = "0x" + "22" * 32


def offer(miner=MINER, min_escrow=5 * 10 ** 16, model_hash=MH, forward=None, max_turns=1):
    """Một dòng /api/session-offers đúng định dạng SDK đọc ({"offer": {...}, "minerSignature": ...})."""
    o = {"miner": miner, "modelHash": model_hash, "precision": 0, "enclaveKey": "0x" + "00" * 32,
         "minEscrow": str(min_escrow), "maxTurns": max_turns, "maxDuration": "600", "expiry": "99999999",
         "nonce": "1"}
    if forward:
        o["forward"] = forward
    return {"offer": o, "minerSignature": "0x" + "ee" * 64}


@pytest.fixture(autouse=True)
def env(monkeypatch, tmp_path):
    for k in list(os.environ):
        if k.startswith("FLOP_DIRECT") or k.startswith("FLOP_WALLET"):
            monkeypatch.delenv(k)
    for k, v in {"FLOP_DIRECT_ENABLED": "on", "FLOP_DIRECT_MINER": MINER,
                 "FLOP_DIRECT_ENDPOINT": "https://miner.example", "FLOP_DIRECT_MODEL": "qwen/qwen2.5-0.5b-instruct",
                 "FLOP_WALLET_USE_DID": "on", "TESTNET_ENABLED": "true", "FLOP_DIRECT_MAX_PER_RUN": "1",
                 "FLOP_DIRECT_MAX_TOKENS": "8", "FLOP_DIRECT_PACE": "off",
                 "FLOP_DIRECT_FEE_PER_SESSION": "0", "FLOP_DIRECT_QUALITY_GATE": "off",
                 "FLOP_DIRECT_LONG_PROMPTS": "off", "FLOP_DIRECT_MULTITURN": "off", "FLOP_DIRECT_SELECT": "network", "FLOP_DIRECT_RECOVER": "1",
                 "TOKEN_LEDGER_FILE": str(tmp_path / "ledger.json")}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(ac, "STATE_FILE", str(tmp_path / "state.json"))


class CLI:
    """CLI giả: `keys import` trả địa chỉ (mặc định đúng ví agent), `session run` theo kịch bản."""

    def __init__(self, session=None, address=ADDR):
        self.calls, self.address = [], address
        self.session = session or (0, json.dumps({"ok": True, "reply": "OK", "channel": CH, "settle_tx": "0x01",
                                                  "completion_tokens": "2"}), "")

    def __call__(self, cmd, env, timeout):
        self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
        if "keys" in cmd and "import" in cmd:
            ks = cmd[cmd.index("--out") + 1]
            return 0, json.dumps({"ok": True, "address": self.address, "keystore": ks, "type": "ed25519"}), ""
        return self.session

    def sessions(self):
        return [c for c in self.calls if "session" in c["cmd"]]


def paid(agent=ADDR, miner_paid=20 * 10 ** 15, burned=10 ** 15, head="finalized"):
    return {"agent": agent, "status": "settled", "paymentStatus": "PAID", "minerPaid": str(miner_paid),
            "burned": str(burned), "observationHead": head}


def mst(state, miner=MINER):
    """Trạng thái riêng của một miner trong state[flop_direct]."""
    return state[fd.KEY]["miners"][fd._mkey(miner)]


def step(state, cli, explorer=None, book=True, network="testnet", **kw):
    explorer = explorer if explorer is not None else {}
    alerts = kw.pop("alerts", [])

    def book_fn(amount, channel, model, escrow=None):
        return tm.record_direct_spend(amount, f"inference-session direct {model}", channel, escrow=escrow)

    offers = kw.pop("offers", [offer()])
    offers_fn = kw.pop("offers_fn", lambda miner, mh: offers)
    return fd.run_step(state, agent_key=KEY, now=kw.pop("now", NOW), prompt=kw.pop("prompt", "What is 2+2?"),
                       network=network, fetch_channel=lambda cid: explorer.get(cid),
                       book_fn=book_fn if book else None, runner=cli, alert=alerts.append,
                       log=kw.pop("log", lambda m: None), offers_fn=offers_fn, **kw)


# --- cấu hình & chốt chặn -------------------------------------------------------------------

def test_off_by_default_makes_no_calls(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_ENABLED")
    cli = CLI()
    assert step({}, cli)["outcome"] == "off" and cli.calls == []


@pytest.mark.parametrize("var,val,why", [
    ("FLOP_DIRECT_MINER", "", "thiếu FLOP_DIRECT_MINER"),
    ("FLOP_DIRECT_MINER", "5notanaddress", "không phải địa chỉ SS58"),
    ("FLOP_DIRECT_ENDPOINT", "http://miner.example", "https://"),
    ("FLOP_DIRECT_MODEL", "qwen; rm -rf /", "ký tự lạ"),
    ("FLOP_DIRECT_MAX_FLOP", "2001", "<= 2000"),
    ("FLOP_DIRECT_MAX_FLOP", "-1", "số dương"),
    ("FLOP_DIRECT_VIA", "force", "FLOP_DIRECT_ALLOW_FORCE=on"),
    ("FLOP_DIRECT_VIA", "auto", "FLOP_DIRECT_ALLOW_FORCE=on"),
])
def test_bad_configuration_opens_nothing(monkeypatch, var, val, why):
    monkeypatch.setenv(var, val)
    cli = CLI()
    r = step({}, cli)
    assert r["outcome"] == "unconfigured" and why in r["reason"] and cli.calls == []


def test_force_needs_the_explicit_opt_in(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_VIA", "force")
    monkeypatch.setenv("FLOP_DIRECT_ALLOW_FORCE", "on")
    cli = CLI()
    assert step({}, cli)["outcome"] == "opened"
    assert cli.sessions()[0]["cmd"][-1] == "force"


def test_force_passes_a_channel_lifetime_the_cli_outlives(monkeypatch):
    # CLI 0.10.x mặc định kênh 1200 s, dài hơn ngân sách bước direct: đường force luôn truyền --max-duration (mặc định 600)
    # và CLI được chờ quá thời hạn đó + biên, không thì bị giết trước khi SDK kịp thu hồi escrow của kênh hỏng.
    monkeypatch.setenv("FLOP_DIRECT_VIA", "force")
    monkeypatch.setenv("FLOP_DIRECT_ALLOW_FORCE", "on")
    cli = CLI()
    assert step({}, cli)["outcome"] == "opened"
    run = cli.sessions()[0]
    assert run["cmd"][run["cmd"].index("--max-duration") + 1] == str(fd.DEFAULT_FORCE_MAX_DURATION_SEC)
    assert run["timeout"] >= fd.DEFAULT_FORCE_MAX_DURATION_SEC + fd.MAXDUR_MARGIN_SEC
    monkeypatch.setenv("FLOP_DIRECT_MAX_DURATION_SEC", "900")
    cli = CLI()
    step({}, cli)
    assert cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--max-duration") + 1] == "900"
    monkeypatch.setenv("FLOP_DIRECT_MAX_DURATION_SEC", "60")
    assert any("FLOP_DIRECT_MAX_DURATION_SEC" in e for e in fd.config()[1])


def test_buying_from_the_agents_own_wallet_is_refused(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MINER", fg.ss58_encode(fg._raw_pub(KEY), prefix=0))   # cùng ví, prefix khác
    cli = CLI()
    assert step({}, cli)["outcome"] == "refused" and cli.calls == []


def test_denied_miner_is_refused(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_DENY_MINERS", f"{OTHER},{MINER}")
    cli = CLI()
    assert step({}, cli)["outcome"] == "refused" and cli.calls == []
    monkeypatch.delenv("FLOP_DIRECT_DENY_MINERS")
    assert step({}, cli, deny=[MINER])["outcome"] == "refused" and cli.calls == []


# --- khoá: chỉ qua biến môi trường, keystore tạm, đúng địa chỉ ------------------------------------

def test_secret_is_never_on_the_command_line_and_only_reaches_the_import():
    cli = CLI()
    step({}, cli)
    seed_hex = fg._raw_priv(fg.wallet_key(KEY)).hex()
    for c in cli.calls:
        assert all(seed_hex not in a for a in c["cmd"])
    imp, run = cli.calls
    assert imp["env"][fd.SECRET_ENV] == "0x" + seed_hex
    assert fd.SECRET_ENV not in run["env"] and fd.PASSWORD_ENV in run["env"]
    assert imp["env"][fd.PASSWORD_ENV] == run["env"][fd.PASSWORD_ENV] and len(run["env"][fd.PASSWORD_ENV]) >= 32


def test_docker_command_pins_the_image_digest_and_passes_env_by_name_only():
    cli = CLI()
    step({}, cli)
    imp, run = cli.calls
    assert imp["cmd"][:2] == ["docker", "run"] and fd.DEFAULT_IMAGE in imp["cmd"] and "@sha256:" in fd.DEFAULT_IMAGE
    assert ["-e", fd.SECRET_ENV] == imp["cmd"][imp["cmd"].index(fd.SECRET_ENV) - 1:imp["cmd"].index(fd.SECRET_ENV) + 1]
    assert fd.SECRET_ENV not in run["cmd"]
    flop_args = run["cmd"][run["cmd"].index(fd.DEFAULT_IMAGE) + 1:]       # sau image = tham số của CLI
    assert flop_args[flop_args.index("--keystore") + 1] == "/work/keystore.json"
    assert flop_args[flop_args.index("--network") + 1] == "testnet"
    assert flop_args[flop_args.index("--via") + 1] == "offer"


def test_temporary_keystore_folder_is_removed(monkeypatch):
    made = []
    real = fd.tempfile.mkdtemp
    monkeypatch.setattr(fd.tempfile, "mkdtemp", lambda **k: made.append(real(**k)) or made[-1])
    step({}, CLI())
    assert made and not os.path.exists(made[0])


def test_keystore_for_another_address_stops_everything():
    cli, alerts = CLI(address=OTHER), []
    st = {}
    r = step(st, cli, alerts=alerts)
    assert r["outcome"] == "refused" and cli.sessions() == [] and alerts
    assert st[fd.KEY]["wait_until"] == NOW + fd.UNSUPPORTED_BACKOFF_SEC       # dừng CHUNG, mọi miner


def test_local_cli_mode(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_CLI", "node /opt/flop/cli.js")
    cli = CLI()
    step({}, cli)
    run = cli.sessions()[0]["cmd"]
    assert run[:2] == ["node", "/opt/flop/cli.js"] and run[run.index("--keystore") + 1].endswith("keystore.json")


# --- ghi sổ theo explorer -----------------------------------------------------------------

def test_happy_path_books_only_after_the_explorer_shows_paid():
    st, cli = {}, CLI()
    r = step(st, cli)
    assert r["outcome"] == "opened" and st[fd.KEY]["pending"][0]["channel"] == CH
    assert tm.load_ledger().get("session_cumulative") is None              # chưa ghi: explorer chưa có
    nxt = CLI(session=(0, json.dumps({"ok": True, "channel": CH2, "settle_tx": "0x02"}), ""))
    r = step(st, nxt, explorer={CH: paid()}, now=NOW + 300)
    assert r["booked"] == 1 and r["booked_flop"] == pytest.approx(0.021)
    led = tm.load_ledger()
    assert led["session_cumulative"]["FLOP"] == "0.021" and led["unlock"]["spent_testnet"]["FLOP"] == "0.021"
    assert led["direct_attributed"]["FLOP"] == "0.021" and led["gateway_epoch_done"]["FLOP"] == "0.021"
    assert [p["channel"] for p in st[fd.KEY]["pending"]] == [CH2]          # kênh cũ xong -> mở kênh mới


def test_direct_spend_does_not_confirm_pending_gateway_spend():
    """Chi trực tiếp nằm trong tổng on-chain của ví nhưng đã có trong sổ -> không được dùng để xác nhận
    nhầm khoản gateway đang chờ (đứng tên broker)."""
    tm.credit("100")
    tm.record_gateway_spend("5", "inference-session gateway m", "gw-1")
    st = {}
    step(st, CLI())
    step(st, CLI(), explorer={CH: paid(miner_paid=3 * 10 ** 18, burned=0)}, now=NOW + 300)
    tm.confirm_gateway_attribution("3", read_at=NOW + 400)               # chain = đúng phần trực tiếp
    assert tm.gateway_attribution() == {"unattributed": 5, "attributed": 0}


def test_devnet_practice_never_books(monkeypatch):
    monkeypatch.setenv("TESTNET_ENABLED", "false")
    st = {}
    step(st, CLI(), book=False, network="devnet")
    r = step(st, CLI(), explorer={CH: paid()}, book=False, network="devnet", now=NOW + 300)
    assert r["booked"] == 0 and st[fd.KEY]["stats"]["paid"] == 1
    assert tm.record_direct_spend("1", "x", CH)["outcome"] == "skipped_simulation"


def test_channel_not_in_our_name_is_never_booked():
    st, alerts = {}, []
    step(st, CLI())
    r = step(st, CLI(), explorer={CH: paid(agent=OTHER)}, now=NOW + 300, alerts=alerts)
    assert r["booked"] == 0 and alerts and tm.load_ledger().get("session_cumulative") is None


def test_unfinalized_paid_channel_waits():
    st = {}
    step(st, CLI())
    nxt = CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), ""))
    r = step(st, nxt, explorer={CH: paid(head="best")}, now=NOW + 300)
    assert r["booked"] == 0 and CH in [p["channel"] for p in st[fd.KEY]["pending"]]


def test_refunded_channel_is_dropped_with_zero_spend():
    st = {}
    step(st, CLI())
    r = step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")),
             explorer={CH: {"agent": ADDR, "status": "timedout", "paymentStatus": "REFUNDED",
                            "observationHead": "finalized", "minerPaid": "0", "burned": "0"}}, now=NOW + 300)
    assert r["outcome"] == "opened" and st[fd.KEY]["stats"]["refunded"] == 1
    assert tm.load_ledger().get("session_cumulative") is None


def test_the_same_channel_is_booked_once_even_after_state_loss():
    st = {}
    step(st, CLI())
    saved = dict(st[fd.KEY])
    step(st, CLI(), explorer={CH: paid()}, now=NOW + 300)
    st2 = {fd.KEY: saved}                                                 # trạng thái cũ còn kênh chờ
    step(st2, CLI(), explorer={CH: paid()}, now=NOW + 600)
    assert tm.load_ledger()["session_cumulative"]["FLOP"] == "0.021"


# --- không chồng kênh, quá giờ, lỗi ----------------------------------------------------------

def test_a_settled_channel_awaiting_the_explorer_does_not_block_and_alerts_once_when_old():
    st, alerts = {}, []
    step(st, CLI())                                                    # CLI báo settle; explorer chưa có
    cli = CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), ""))
    assert step(st, cli, now=NOW + 300)["outcome"] == "opened"         # không chặn phiên mới
    idle = CLI()
    st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_until"] = NOW + 10 ** 6   # chỉ để không mở thêm
    step(st, idle, now=NOW + fd.PENDING_ALERT_SEC + 10, alerts=alerts)
    step(st, idle, now=NOW + fd.PENDING_ALERT_SEC + 400, alerts=alerts)
    assert len(alerts) == 2 and all("khoá" in a for a in alerts)        # mỗi kênh báo đúng 1 lần


def test_a_failed_channel_blocks_only_its_own_miner():
    err = json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "miner acknowledgement timed out",
                      "channel": CH2})
    st = {}
    step(st, CLI(session=(1, "", err)))
    mst(st)["wait_until"] = 0                                          # hết nghỉ, kênh lỗi vẫn chưa xong
    cli = CLI()
    r = step(st, cli, now=NOW + 300)
    assert r["outcome"] == "pending" and cli.calls == []


def test_too_many_channels_awaiting_the_explorer_stop_new_sessions(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PENDING", "2")
    st = {fd.KEY: {"pending": [{"channel": "0x" + f"{i:064x}", "ts": NOW, "network": "testnet", "miner": MINER}
                               for i in range(2)]}}
    cli = CLI()
    r = step(st, cli)
    assert r["outcome"] == "pending" and cli.calls == []


def test_timeout_holds_new_sessions_and_alerts():
    st, alerts = {}, []
    r = step(st, CLI(session=(None, "", "")), alerts=alerts)
    assert r["outcome"] == "unknown_outcome" and alerts
    cli = CLI()
    assert step(st, cli, now=NOW + 3600)["outcome"] == "hold_unknown" and cli.calls == []
    assert step(st, cli, now=NOW + fd.UNKNOWN_HOLD_SEC + 1)["outcome"] == "opened"


def test_failure_with_a_channel_is_tracked_until_resolved():
    err = json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "miner acknowledgement timed out",
                      "channel": CH2, "recovery": "inspect finalized channel"})
    st = {}
    r = step(st, CLI(session=(1, "", err)))
    assert r["outcome"] == "error" and st[fd.KEY]["pending"][0]["channel"] == CH2
    assert mst(st)["wait_until"] == NOW + fd.ERROR_BACKOFF_SEC


def test_rpc_unreachable_backs_off_globally_and_briefly_without_blocking_the_miner():
    err = json.dumps({"ok": False, "code": "RPC_UNREACHABLE",
                      "message": "RPC unreachable: could not connect to wss://testnet.flop.network: RPC unreachable: "
                                 "connection to wss://testnet.flop.network timed out after 10 seconds"})
    st = {}
    r = step(st, CLI(session=(1, "", err)))
    assert r["outcome"] == "rpc_down"
    assert not mst(st).get("wait_until") and not mst(st).get("unknown_until")
    assert st[fd.KEY]["wait_until"] == NOW + fd.RPC_BACKOFF_SEC and fd.RPC_BACKOFF_SEC < fd.ERROR_BACKOFF_SEC
    assert not st[fd.KEY].get("pending") and not st[fd.KEY].get("unknown_escrow")
    assert float(st[fd.KEY]["day"]["escrow"]) == 0                     # từ chối rõ: trả lại trần ngày
    cli = CLI()
    assert step(st, cli, now=NOW + 60)["outcome"] == "backoff" and cli.calls == []
    assert step(st, CLI(), now=NOW + fd.RPC_BACKOFF_SEC + 1)["outcome"] == "opened"


def test_rpc_unreachable_stops_the_run_before_other_miners(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    err = json.dumps({"ok": False, "code": "RPC_UNREACHABLE", "message": "RPC unreachable: could not connect to "
                                                                       "wss://testnet.flop.network"})
    cli, st = MultiCLI(by_miner={k: (1, "", err) for k in (MINER, M2, M3)}), {}
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3))
    assert r["outcome"] == "rpc_down" and len(cli.miners()) == 1
    ms = st[fd.KEY]["miners"]
    assert all(not (ms.get(fd._mkey(k)) or {}).get("wait_until") for k in (MINER, M2, M3))


@pytest.mark.parametrize("other, opened", [("wss://good.example", True), ("", False)])
def test_the_cli_failing_to_reach_the_rpc_switches_rpc_and_retries_the_miner_in_the_same_run(monkeypatch, three_miners, other, opened):
    """27/12 10:46Z: đầu lượt chọn RPC dự phòng, 11 phút sau 5Ci8KZWN có chỗ thì CLI không kết nối được RPC đó -> nghỉ 10 phút."""
    monkeypatch.setenv("FLOP_DIRECT_CLI_RPC", "wss://bad.example")
    err = json.dumps({"ok": False, "code": "RPC_UNREACHABLE", "message": "RPC unreachable: could not connect to wss://bad.example"})
    picks, used = [], []

    class C(MultiCLI):
        def __call__(self, cmd, env, timeout):
            if "session" in cmd:
                used.append(cmd[cmd.index("--rpc") + 1])
                if used[-1] == "wss://bad.example":
                    self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
                    return 1, "", err
            return super().__call__(cmd, env, timeout)

    def pick(avoid=False):
        picks.append(avoid)
        if avoid and other:
            os.environ["FLOP_DIRECT_CLI_RPC"] = other
            return other
        return ""
    st = {}
    got, asked, logs, r = _long_first(monkeypatch, st, free=("m1", "m3"), free_at=200, cli=C(), rpc_pick_fn=pick)
    assert picks[0] is False and picks.count(True) == 1                         # xem lại trước khi mở, chỉ đổi một lần
    if opened:
        assert r["outcome"] == "opened" and got == [M2, M2] and used == ["wss://bad.example", other], (r, got, used, logs)
        assert not st[fd.KEY].get("wait_until") and not mst(st, M2).get("fail_streak")
        assert any("đã đổi RPC" in x for x in logs), logs
    else:
        assert r["outcome"] == "rpc_down" and got == [M2] and st[fd.KEY]["wait_until"] == NOW + fd.RPC_BACKOFF_SEC


def test_the_rpc_is_switched_only_once_per_run_when_every_rpc_fails(monkeypatch, three_miners):
    err = json.dumps({"ok": False, "code": "RPC_UNREACHABLE", "message": "RPC unreachable: could not connect to wss://x"})
    cli = MultiCLI(by_miner={k: (1, "", err) for k in (MINER, M2, M3)})
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3), rpc_pick_fn=lambda avoid=False: "y.example" if avoid else "")
    assert r["outcome"] == "rpc_down" and len(cli.miners()) == 2

    def boom(avoid=False):
        raise RuntimeError("x")
    assert step({}, CLI(), rpc_pick_fn=boom)["outcome"] == "opened"              # chọn lại lỗi: dùng RPC đang có


def test_cli_gets_a_longer_rpc_connect_bound(monkeypatch):
    cli = CLI()
    step({}, cli)
    cmd = cli.sessions()[0]["cmd"]
    assert cmd[cmd.index("--rpc-timeout") + 1] == str(fd.DEFAULT_RPC_TIMEOUT_MS)
    assert cmd.index("--rpc-timeout") < cmd.index("session")              # tuỳ chọn toàn cục: trước lệnh con
    monkeypatch.setenv("FLOP_DIRECT_RPC_TIMEOUT_MS", "999999")
    assert fd.rpc_timeout_ms() == fd.MAX_RPC_TIMEOUT_MS
    monkeypatch.setenv("FLOP_DIRECT_RPC_TIMEOUT_MS", "5")
    assert fd.rpc_timeout_ms() == fd.MIN_RPC_TIMEOUT_MS
    monkeypatch.setenv("FLOP_DIRECT_RPC_TIMEOUT_MS", "abc")
    assert fd.rpc_timeout_ms() == fd.DEFAULT_RPC_TIMEOUT_MS


def _rpc(ts_ms, syncing=False, fail=None):
    def call(method, params):
        if fail == method:
            raise ConnectionError("down")
        if method == "chain_getFinalizedHead":
            return "0x" + "ab" * 32
        if method == "state_getStorage":
            assert params[0] == fd._TIMESTAMP_NOW_KEY and params[1] == "0x" + "ab" * 32
            return "0x" + int(ts_ms).to_bytes(8, "little").hex()
        if method == "system_health":
            return {"isSyncing": syncing, "peers": 16}
        raise AssertionError(method)
    return call


def test_rpc_freshness_matches_the_sdk_sign_bound():
    now = 1_800_000_000_000
    assert fd.rpc_not_ready_reason(_rpc(now - 6_000), lambda: now) == ""
    why = fd.rpc_not_ready_reason(_rpc(now - 3_686_000, syncing=True), lambda: now)
    assert "3686s" in why and "đồng bộ" in why
    assert fd.rpc_not_ready_reason(_rpc(now + 60_000), lambda: now)           # đồng hồ lệch về tương lai cũng từ chối
    assert "không đọc được" in fd.rpc_not_ready_reason(_rpc(now, fail="state_getStorage"), lambda: now)


def test_stale_rpc_skips_the_session_without_holds_or_alerts():
    st, alerts, cli = {}, [], CLI()
    r = step(st, cli, alerts=alerts, rpc_ready_fn=lambda: "block finalized của RPC lệch 3686s")
    assert r["outcome"] == "rpc_down" and cli.sessions() == [] and alerts == []
    g = st[fd.KEY]
    assert g["wait_until"] == NOW + fd.RPC_LAG_BACKOFF_SEC and fd.RPC_LAG_BACKOFF_SEC < 300   # lượt 5 phút kế tiếp thử lại
    assert not mst(st).get("unknown_until") and not mst(st).get("wait_until")
    assert float((g.get("day") or {}).get("escrow") or 0) == 0 and not g.get("pending")
    calls = []
    r = step(st, CLI(), now=NOW + 300, rpc_ready_fn=lambda: calls.append(1) or "")
    assert r["outcome"] == "opened" and calls == [1]


def test_rpc_check_error_is_treated_as_not_ready():
    def boom():
        raise TimeoutError
    st, cli = {}, CLI()
    assert step(st, cli, rpc_ready_fn=boom)["outcome"] == "rpc_down" and cli.sessions() == []


def test_no_offer_backs_off_without_a_channel():
    err = json.dumps({"ok": False, "code": "SESSION_FAILED",
                      "message": "no live signed offer for the named miner and model within maxFlop", "channel": None})
    st = {}
    r = step(st, CLI(session=(1, "", err)))
    assert r["outcome"] == "no_offer" and st[fd.KEY].get("pending") == []


def test_unknown_settlement_outcome_holds_like_a_timeout():
    err = json.dumps({"ok": False, "code": "SESSION_FAILED",
                      "message": "cooperative settlement outcome unknown; inspect finalized history before recovery",
                      "channel": CH2})
    st, alerts = {}, []
    assert step(st, CLI(session=(1, "", err)), alerts=alerts)["outcome"] == "unknown_outcome" and alerts
    assert mst(st)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC


def test_unsupported_cli_option_stops_for_a_day():
    err = json.dumps({"ok": False, "code": "CLI_ERROR", "message": "error: unknown option '--via'"})
    st, alerts = {}, []
    assert step(st, CLI(session=(1, "", err)), alerts=alerts)["outcome"] == "unsupported" and alerts
    assert st[fd.KEY]["wait_until"] == NOW + fd.UNSUPPORTED_BACKOFF_SEC       # dừng CHUNG, mọi miner


def test_success_without_a_valid_channel_id_is_treated_as_unknown():
    st = {}
    r = step(st, CLI(session=(0, json.dumps({"ok": True, "channel": "nope"}), "")))
    assert r["outcome"] == "unknown_outcome" and mst(st)["unknown_until"] > NOW


def test_daily_escrow_cap(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "1")
    st, offers = {}, [offer(min_escrow=5 * 10 ** 17)]                       # 0.5 FLOP mỗi phiên theo offer
    for i in range(3):
        step(st, CLI(), explorer={CH: paid()}, now=NOW + i * 300, offers=offers)
        st[fd.KEY]["pending"] = []
    assert st[fd.KEY]["last_outcome"] == "daily_cap" and st[fd.KEY]["day"]["escrow"] == 1.0


# --- escrow theo offer miner công bố (escrow là chi phí) -----------------------------------------

def _max_flop(cli):
    run = cli.sessions()[0]["cmd"]
    return run[run.index("--max-flop") + 1]


def test_escrow_is_the_offers_min_escrow_when_not_set():
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=216 * 10 ** 15)])
    assert r["outcome"] == "opened" and _max_flop(cli) == "0.216"
    assert r["escrow"] == "0.216" and r["escrow_src"] == "offer"


def test_the_cheapest_offer_of_the_model_sets_the_escrow():
    cli = CLI()
    step({}, cli, offers=[offer(min_escrow=3 * 10 ** 17), offer(min_escrow=2 * 10 ** 17)])
    assert _max_flop(cli) == "0.2"


def test_exact_raw_amount_is_preserved(monkeypatch):
    cli = CLI()
    step({}, cli, offers=[offer(min_escrow=123456789012345678)])
    assert _max_flop(cli) == "0.123456789012345678"                    # đủ 18 chữ số lẻ, không làm tròn
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_CAP", "2")
    monkeypatch.setenv("FLOP_DIRECT_MAX_OVERPAY", "0")                  # phiên 8 token: chỉ kiểm độ chính xác số
    cli = CLI()
    step({}, cli, offers=[offer(min_escrow=1050496031746020001)])       # kênh devnet thật: escrow 1.0505
    assert _max_flop(cli) == "1.050496031746020001"


def test_offer_above_the_escrow_cap_is_not_bought(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_OVERPAY", "0")                  # phiên 8 token: chỉ kiểm trần escrow
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_CAP", "1")
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=2 * 10 ** 18)])          # 2 FLOP > trần mặc định 1
    assert r["outcome"] == "no_offer" and "FLOP_DIRECT_ESCROW_CAP" in r["reason"] and cli.calls == []
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_CAP", "3")
    assert step({}, CLI(), offers=[offer(min_escrow=2 * 10 ** 18)])["outcome"] == "opened"
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_CAP", "5000")                 # trần cứng 2000 vẫn áp
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "10000")
    assert step({}, CLI(), offers=[offer(min_escrow=2001 * 10 ** 18)])["outcome"] == "no_offer"


def test_no_offer_means_no_cli_call():
    cli, st = CLI(), {}
    r = step(st, cli, offers=[])
    assert r["outcome"] == "no_offer" and cli.calls == [] and mst(st)["wait_until"] == NOW + fd.ERROR_BACKOFF_SEC


@pytest.mark.parametrize("bad", [
    offer(miner=OTHER),                                  # miner khác
    offer(forward={"price": "1"}),                       # offer forward (không phải spot)
    offer(max_turns=0),
    offer(min_escrow=-1),
    offer(model_hash="0xnothex"),
    {"offer": "garbage"}, "garbage", None,
])
def test_unusable_offer_rows_are_ignored(bad):
    cli = CLI()
    assert step({}, cli, offers=[bad])["outcome"] == "no_offer" and cli.calls == []


def test_several_models_need_an_explicit_model_hash(monkeypatch):
    rows = [offer(min_escrow=10 ** 17, model_hash=MH), offer(min_escrow=4 * 10 ** 17, model_hash=MH2)]
    cli = CLI()
    r = step({}, cli, offers=rows)
    assert r["outcome"] == "no_offer" and "FLOP_DIRECT_MODEL_HASH" in r["reason"] and cli.calls == []
    monkeypatch.setenv("FLOP_DIRECT_MODEL_HASH", MH2)
    cli = CLI()
    assert step({}, cli, offers=rows)["outcome"] == "opened" and _max_flop(cli) == "0.4"


def test_model_hash_without_a_matching_offer(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MODEL_HASH", MH2)
    cli = CLI()
    assert step({}, cli, offers=[offer(model_hash=MH)])["outcome"] == "no_offer" and cli.calls == []


def test_bad_model_hash_setting(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MODEL_HASH", "abc")
    assert step({}, CLI())["outcome"] == "unconfigured"


def test_fixed_escrow_below_the_offer_minimum_is_refused_before_the_cli(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.05")
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=2 * 10 ** 17)])
    assert r["outcome"] == "no_offer" and "minEscrow" in r["reason"] and cli.calls == []


def test_fixed_escrow_at_or_above_the_offer_minimum_is_used(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.3")
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=2 * 10 ** 17)])
    assert r["outcome"] == "opened" and _max_flop(cli) == "0.3" and r["escrow_src"] == "fixed"


def test_offer_lookup_failure_backs_off_briefly():
    fd.OFFER_STATUS.clear()                # trạng thái chung của tiến trình: test chạy trước có thể để lại lý do khác
    def boom(miner, mh):
        raise RuntimeError("explorer down")
    cli, st = CLI(), {}
    r = step(st, cli, offers_fn=boom)
    assert r["outcome"] == "offer_lookup_error" and cli.calls == [] and mst(st)["wait_until"] == NOW + 900


def test_force_mode_with_fixed_escrow_does_not_need_offers(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_VIA", "force")
    monkeypatch.setenv("FLOP_DIRECT_ALLOW_FORCE", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.2")
    cli = CLI()
    assert step({}, cli, offers=[])["outcome"] == "opened" and _max_flop(cli) == "0.2"


def test_without_offers_or_fixed_escrow_nothing_runs():
    cli = CLI()
    r = fd.run_step({}, agent_key=KEY, now=NOW, prompt="p", network="testnet", fetch_channel=lambda c: None,
                    runner=cli, log=lambda m: None)
    assert r["outcome"] == "unconfigured" and cli.calls == []


def test_not_enough_run_time_skips(monkeypatch):
    cli = CLI()
    r = step({}, cli, deadline=1000.0, clock=lambda: 900.0)
    assert r["outcome"] == "run_budget" and cli.calls == []


def test_last_json_reads_the_cli_agent_line():
    assert fd.last_json('banner\n{"ok":true,"channel":"0x1"}\n') == {"ok": True, "channel": "0x1"}
    assert fd.last_json("not json") is None


# --- nối vào agent_cron -------------------------------------------------------------------

def test_agent_step_wires_explorer_prompts_and_booking(monkeypatch):
    monkeypatch.setenv("FLOP_GATEWAY_PROMPTS", "q1|q2")
    cli = CLI()
    monkeypatch.setattr(fd, "_run", cli)
    seen = []

    class _R:
        status_code = 200

        def __init__(self, data):
            self._d = data

        def json(self):
            return {"data": self._d}

        def raise_for_status(self):
            return None

    def get(url, **k):
        from urllib.parse import urlencode
        seen.append(url + ("?" + urlencode(k["params"]) if k.get("params") else ""))
        if "/api/session-offers" in url:
            class _O(_R):
                def json(self):
                    return {"data": [offer()], "pagination": {"total": 1}}
            return _O(None)
        return _R(paid())

    monkeypatch.setattr(ac.requests, "get", get)
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    monkeypatch.setattr(ac, "_telegram_send", lambda m: True)
    st = {}
    assert ac.direct_session_step(st, KEY, NOW) == "opened"
    assert "q1" in cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--prompt") + 1]
    status = ac.direct_session_step(st, KEY, NOW + 300)
    assert status.startswith("pending") or status.startswith("opened")
    assert any(u.endswith(f"/api/compute-channels/{CH}") and "testnet.flopscan.io" in u for u in seen)
    assert any("/api/session-offers?" in u and f"miner={MINER}" in u for u in seen)
    assert tm.load_ledger()["session_cumulative"]["FLOP"] == "0.021"


def test_agent_step_skips_sessions_while_the_rpc_is_stale(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_RPC_FALLBACKS", "off")              # RPC dự phòng có test riêng
    monkeypatch.setenv("FLOP_GATEWAY_PROMPTS", "q1|q2")
    cli = CLI()
    monkeypatch.setattr(fd, "_run", cli)
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    monkeypatch.setattr(ac, "_telegram_send", lambda m: True)
    seen = []

    def stale(call):
        seen.append(call)
        return "block finalized của RPC lệch 3686s"

    monkeypatch.setattr(ac, "direct_rpc_not_ready", stale)

    class _R:
        status_code = 200

        def json(self):
            return {"data": [offer()], "pagination": {"total": 1}}

        def raise_for_status(self):
            return None

    monkeypatch.setattr(ac.requests, "get", lambda url, **k: _R())
    st = {}
    status = ac.direct_session_step(st, KEY, NOW)
    assert status.startswith("rpc_down") and cli.sessions() == [] and len(seen) == 1
    assert st[fd.KEY]["wait_until"] == NOW + fd.RPC_LAG_BACKOFF_SEC


def test_agent_step_is_off_by_default(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_ENABLED")
    assert ac.direct_session_step({}, KEY, NOW) == "off"


# --- nhiều phiên mỗi lượt + nhiều miner ------------------------------------------------------

M2 = fg.ss58_encode(bytes([5]) * 32)
M3 = fg.ss58_encode(bytes([6]) * 32)


class MultiCLI(CLI):
    """CLI giả: mỗi phiên một kênh mới; `by_miner` = kịch bản riêng cho từng miner (mặc định thành công)."""

    def __init__(self, by_miner=None, clock=None, cost=0):
        super().__init__()
        self.by_miner, self.n, self.clock, self.cost = by_miner or {}, 0, clock, cost

    def __call__(self, cmd, env, timeout):
        if "session" not in cmd:
            return super().__call__(cmd, env, timeout)
        self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
        if self.clock is not None:
            self.clock[0] += self.cost
        miner = cmd[cmd.index("--miner") + 1]
        if miner in self.by_miner:
            return self.by_miner[miner]
        self.n += 1
        return 0, json.dumps({"ok": True, "channel": "0x" + f"{self.n:064x}", "settle_tx": "0x01"}), ""

    def miners(self):
        return [c["cmd"][c["cmd"].index("--miner") + 1] for c in self.sessions()]


def _offers_for(*miners):
    return lambda miner, mh: [offer(miner=miner, model_hash=mh or MH)] if miner in miners else []


@pytest.fixture
def three_miners(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_MINER")
    monkeypatch.delenv("FLOP_DIRECT_ENDPOINT")
    monkeypatch.setenv("FLOP_DIRECT_MINERS", f"{MINER} https://m1.example\n{M2} https://m2.example qwen/qwen3-14b; "
                                             f"{M3} https://m3.example qwen/qwen3-8b {MH2}")


def test_several_sessions_per_run_with_one_keystore_and_distinct_prompts(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "4")
    cli, st = MultiCLI(), {}
    r = step(st, cli, prompts=["p0", "p1", "p2", "p3", "p4"])
    assert r["outcome"] == "opened" and r["opened"] == 4 and len(st[fd.KEY]["pending"]) == 4
    assert sum(1 for c in cli.calls if "import" in c["cmd"]) == 1         # keystore nạp MỘT lần
    prompts = [c["cmd"][c["cmd"].index("--prompt") + 1] for c in cli.sessions()]
    assert prompts == ["p0", "p1", "p2", "p3"]
    step(st, MultiCLI(), prompts=["p0", "p1", "p2", "p3", "p4"], now=NOW + 300)
    assert st[fd.KEY]["prompt_idx"] == 8


def test_sessions_stop_when_the_run_budget_runs_out(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "10")
    monkeypatch.setenv("FLOP_DIRECT_RPC_TIMEOUT_MS", "10000")              # +10 s chờ kết nối RPC mỗi phiên
    monkeypatch.setenv("FLOP_DIRECT_TIMEOUT_SEC", "100")
    clock = [0.0]
    cli = MultiCLI(clock=clock, cost=100)
    no_dur = offer()
    no_dur["offer"]["maxDuration"] = "0"                                  # không có thời hạn -> timeout theo cấu hình
    r = step({}, cli, deadline=450.0, clock=lambda: clock[0], offers=[no_dur])
    assert r["opened"] == 4 and "thời gian" in r["reason"]              # bắt đầu ở 0..300 ok; 400+130 > 450


def test_daily_cap_stops_mid_run(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "10")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "0.12")
    st = {}
    r = step(st, MultiCLI())                                             # offer 0.05 FLOP mỗi phiên
    assert r["opened"] == 2 and "trần" in r["reason"] and st[fd.KEY]["day"]["escrow"] == pytest.approx(0.1)


def test_miners_list_is_parsed_and_rotated(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "4")
    cli, st = MultiCLI(), {}
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3))
    assert cli.miners() == [MINER, M2, M3, MINER]
    s = {c["cmd"][c["cmd"].index("--miner") + 1]: c["cmd"] for c in cli.sessions()}
    assert s[M2][s[M2].index("--endpoint") + 1] == "https://m2.example"
    assert s[M2][s[M2].index("--model") + 1] == "qwen/qwen3-14b"
    assert s[MINER][s[MINER].index("--model") + 1] == "qwen/qwen2.5-0.5b-instruct"   # mặc định FLOP_DIRECT_MODEL
    cli2 = MultiCLI()
    step(st, cli2, offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)
    assert cli2.miners()[0] == M2                                        # lượt sau tiếp vòng xoay


def test_miner_entry_model_hash_is_used_for_its_offers(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    seen = []

    def offers_fn(miner, mh):
        seen.append((miner, mh))
        return [offer(miner=miner, model_hash=mh or MH)]

    step({}, MultiCLI(), offers_fn=offers_fn)
    assert (M3, MH2) in seen


def test_a_miner_without_offers_is_skipped_for_the_others(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    cli, st = MultiCLI(), {}
    r = step(st, cli, offers_fn=_offers_for(M2, M3))
    assert set(cli.miners()) == {M2, M3} and MINER not in cli.miners() and r["opened"] == 3
    assert mst(st, MINER)["wait_until"] == NOW + fd.ERROR_BACKOFF_SEC


def test_offers_are_looked_up_once_per_miner_per_run(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "6")
    calls = []

    def offers_fn(miner, mh):
        calls.append(miner)
        return [offer(miner=miner, model_hash=mh or MH)]

    step({}, MultiCLI(), offers_fn=offers_fn)
    assert sorted(calls) == sorted([MINER, M2, M3])


def test_a_timed_out_miner_is_held_while_the_others_continue(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    cli, st, alerts = MultiCLI(by_miner={M2: (None, "", "")}), {}, []
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), alerts=alerts)
    assert r["opened"] == 3 and cli.miners().count(M2) == 1 and alerts
    assert mst(st, M2)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC
    cli2 = MultiCLI()
    step(st, cli2, offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)
    assert M2 not in cli2.miners()


def test_a_failed_channel_blocks_only_that_miner(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    err = json.dumps({"ok": False, "message": "miner acknowledgement timed out", "channel": CH2})
    st = {}
    step(st, MultiCLI(by_miner={M3: (1, "", err)}), offers_fn=_offers_for(MINER, M2, M3))
    for v in st[fd.KEY]["miners"].values():
        v["wait_until"] = 0
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)
    assert M3 not in cli.miners() and set(cli.miners()) == {MINER, M2}


def test_unsupported_option_stops_every_miner(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    err = json.dumps({"ok": False, "message": "error: unknown option '--via'"})
    cli = MultiCLI(by_miner={MINER: (1, "", err)})
    st = {}
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3))
    assert r["outcome"] == "unsupported" and cli.miners() == [MINER]
    assert step(st, MultiCLI(), offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)["outcome"] == "backoff"


def test_cli_too_old_for_the_chain_runtime_is_our_fault_not_the_miners(monkeypatch, three_miners):
    # 30/11 07:17Z: runtime testnet 1014042, SDK trong image v0.1.538 chỉ nhận tới 1014041 -> mọi phiên hỏng và agent
    # chặn từng miner (lỗi 3 lần liền — nghỉ 4h) dù lỗi nằm ở CLI của mình.
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    err = json.dumps({"ok": False, "message": "Unsupported runtime spec version 1014042; qualified spec versions are "
                                              "1013000, 1014040, 1014041"})
    cli = MultiCLI(by_miner={MINER: (1, "", err)})
    st, alerts = {}, []
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), alerts=alerts)
    g = st[fd.KEY]
    assert r["outcome"] == "cli_outdated" and cli.miners() == [MINER]               # dừng ngay, không thử miner khác
    assert not mst(st).get("fail_streak") and not mst(st).get("wait_until")         # không chặn miner
    assert g["wait_until"] == NOW + fd.RUNTIME_OLD_BACKOFF_SEC and len(alerts) == 1
    assert g["day"]["escrow"] == 0                                                   # chưa mở kênh: trả lại trần ngày
    assert step(st, MultiCLI(), offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)["outcome"] == "backoff"
    cli2 = MultiCLI(by_miner={MINER: (1, "", err)})
    step(st, cli2, offers_fn=_offers_for(MINER, M2, M3), now=NOW + fd.RUNTIME_OLD_BACKOFF_SEC + 60, alerts=alerts)
    assert len(alerts) == 1                                                          # báo một lần mỗi image


def test_own_wallet_and_denied_entries_are_dropped_but_others_used(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_MINER")
    monkeypatch.delenv("FLOP_DIRECT_ENDPOINT")
    own = fg.ss58_encode(fg._raw_pub(KEY), prefix=0)
    monkeypatch.setenv("FLOP_DIRECT_MINERS", f"{own} https://a.example, {OTHER} https://b.example, {M2} https://c.example")
    monkeypatch.setenv("FLOP_DIRECT_DENY_MINERS", OTHER)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    cli = MultiCLI()
    r = step({}, cli, offers_fn=_offers_for(own, OTHER, M2))
    assert set(cli.miners()) == {M2} and r["opened"] == 2


def test_duplicate_miner_under_another_prefix_is_listed_once(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MINERS", f"{MINER} https://a.example; "
                                             f"{fg.ss58_encode(bytes([7]) * 32, prefix=0)} https://b.example")
    cfg, errs = fd.config()
    assert errs == [] and len(cfg["miners"]) == 1 and cfg["miners"][0]["endpoint"] == "https://a.example"


@pytest.mark.parametrize("raw,why", [
    ("5notanaddress https://a.example", "SS58"),
    (f"{MINER}", "cần"),
    (f"{MINER} http://a.example", "https://"),
    (f"{MINER} https://a.example qwen!model", "ký tự lạ"),
    (f"{MINER} https://a.example qwen 0xnothex", "hash"),
])
def test_bad_miner_entries_are_reported(monkeypatch, raw, why):
    monkeypatch.setenv("FLOP_DIRECT_MINERS", raw)
    cli = MultiCLI()
    r = step({}, cli)
    assert r["outcome"] == "unconfigured" and why in r["reason"] and cli.calls == []


# --- định cỡ phiên theo việc thật (giá × GFLOP, công suất miner, học từ kênh đã settle) ------------

from decimal import Decimal  # noqa: E402

LONG = "Explain the trade-offs of optimistic versus pessimistic locking in distributed databases. " * 4


def _plan(**kw):
    base = dict(prompt=LONG, max_tokens=1024, gn_per_token=28.0, cap_gfs=130.0, price=Decimal("0.003"),
                min_escrow=Decimal("0.05"), escrow_cap=Decimal("100"), settle_target=300, margin=0.2)
    base.update(kw)
    return fd.plan_session(**base)


def test_big_model_on_a_strong_miner_is_sized_up_to_the_escrow_cap():
    plan, why = _plan()
    ptok = len(LONG) // 4
    unit = Decimal("0.003") * Decimal("28") * Decimal("1.2")
    assert plan["max_tokens"] == int(Decimal(100) / unit) - ptok            # trần escrow cắt trước thời gian
    assert Decimal(plan["escrow"]) <= Decimal(100) and Decimal(plan["escrow"]) > Decimal(95)
    assert plan["gn_est"] == pytest.approx(28.0 * (ptok + plan["max_tokens"]))


def test_the_settle_time_bounds_the_session_on_a_weaker_miner():
    plan, _ = _plan(cap_gfs=32.0)
    ptok = len(LONG) // 4
    assert plan["max_tokens"] == int(32.0 * 300 / 28.0) - ptok
    assert plan["gn_est"] <= 32.0 * 300 + 1e-6                              # settle trong ~300 s


def test_offer_max_duration_shortens_the_window():
    plan, _ = _plan(cap_gfs=130.0, max_duration=60)
    assert plan["gn_est"] <= 130.0 * 60 + 1e-6


def test_a_miner_too_weak_for_the_model_is_skipped():
    plan, why = _plan(gn_per_token=54.0, cap_gfs=10.0)
    assert plan is None and "GFLOP/s" in why


def test_escrow_never_goes_below_the_offer_minimum():
    plan, _ = _plan(prompt="hi", max_tokens=16, gn_per_token=1.0, min_escrow=Decimal("0.5"))
    assert plan["escrow"] == "0.5"


def test_offer_minimum_above_the_cap_is_refused():
    plan, why = _plan(min_escrow=Decimal("150"))
    assert plan is None and "FLOP_DIRECT_ESCROW_CAP" in why


def test_cap_too_small_for_even_the_minimum_session():
    plan, why = _plan(escrow_cap=Decimal("0.5"))
    assert plan is None and "trần" in why


@pytest.mark.parametrize("slug,size", [("Qwen/Qwen3-14B", 14.0), ("qwen/qwen2.5-0.5b-instruct", 0.5),
                                       ("NousResearch/Arete-27B", 27.0), ("Qwen/Qwen3.8-27B", 27.0),
                                       ("flop-ops-demo", None), ("llama-3-70b-instruct", 70.0)])
def test_model_size_from_slug(slug, size):
    assert fd.model_size_b(slug) == size


def test_session_uses_the_planned_tokens_and_escrow(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    cli = CLI()
    r = step({}, cli, prompt=LONG, miner_cap_fn=lambda m: 130.0, price_fn=lambda mh: Decimal("0.003"))
    run = cli.sessions()[0]["cmd"]
    tok, esc = int(run[run.index("--max-tokens") + 1]), Decimal(run[run.index("--max-flop") + 1])
    assert r["outcome"] == "opened" and 800 < tok <= 1024 and Decimal(95) < esc <= Decimal(100)


def test_unknown_miner_capacity_falls_back_to_a_small_safe_session(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    cli = CLI()
    step({}, cli, prompt=LONG)                                               # không biết cap -> 10 GFLOP/s
    run = cli.sessions()[0]["cmd"]
    assert int(run[run.index("--max-tokens") + 1]) == int(10 * 300 / 28.0) - len(LONG) // 4


def test_the_rest_of_the_daily_cap_shrinks_the_last_session(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "5")
    st, cli = {}, MultiCLI()
    r = step(st, cli, prompt=LONG, miner_cap_fn=lambda m: 130.0)            # ~100 FLOP/phiên > trần ngày 25
    esc = Decimal(cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--max-flop") + 1])
    assert r["opened"] == 1 and Decimal(24) < esc <= Decimal(25)            # thu cho vừa 25, không bỏ hẳn
    assert r["reason"] and "trần" in r["reason"]
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    r = step({}, MultiCLI(), prompt=LONG, miner_cap_fn=lambda m: 130.0)
    assert r["opened"] == 5


def test_settled_channels_teach_gflops_per_token_and_miner_capacity(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    st = {}
    cli = CLI(session=(0, json.dumps({"ok": True, "channel": CH, "completion_tokens": "400"}), ""))
    step(st, cli, prompt=LONG, miner_cap_fn=lambda m: 130.0)
    ptok = len(LONG) // 4
    info = {**paid(), "aggregateGn": str(20 * (ptok + 400)), "capGflopsPerSec": 60}
    nxt = CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), ""))
    step(st, nxt, prompt=LONG, explorer={CH: info}, now=NOW + 300, miner_cap_fn=lambda m: 130.0)
    assert st[fd.KEY]["gnpt"][MH] == pytest.approx(20.0)                     # GFLOP/token đo được
    assert mst(st)["cap"] == 60.0                                            # công suất thật thay ước lượng
    run = nxt.sessions()[0]["cmd"]
    assert int(run[run.index("--max-tokens") + 1]) == int(60 * 300 / 20.0) - ptok


def test_learning_is_smoothed():
    g, ms = {"gnpt": {MH: 10.0}}, {}
    fd._learn(g, ms, {"model_hash": MH, "ptok": 10, "completion_tokens": 90, "miner": MINER},
              {"aggregateGn": "3000", "capGflopsPerSec": 50})
    assert g["gnpt"][MH] == pytest.approx(10 * 0.5 + 30 * 0.5) and ms[fd._mkey(MINER)]["cap"] == 50.0


def test_learning_ignores_bad_numbers():
    g, ms = {}, {}
    fd._learn(g, ms, {"model_hash": MH, "ptok": 0, "completion_tokens": None, "miner": MINER},
              {"aggregateGn": "abc", "capGflopsPerSec": "x"})
    assert g == {} and ms == {}


def test_price_from_the_registry_and_override(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "64")
    cli = CLI()
    step({}, cli, prompt="hi there", price_fn=lambda mh: Decimal("0.03"))   # giá x10
    esc_registry = Decimal(cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--max-flop") + 1])
    monkeypatch.setenv("FLOP_DIRECT_PRICE_PER_GN", "0.003")
    cli = CLI()
    step({}, cli, prompt="hi there", price_fn=lambda mh: Decimal("0.03"))   # biến môi trường thắng
    esc_env = Decimal(cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--max-flop") + 1])
    assert esc_registry == pytest.approx(esc_env * 10, rel=0.01)


def test_capacity_lookup_failure_uses_the_safe_default(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")

    def boom(miner):
        raise RuntimeError("explorer down")

    cli = CLI()
    assert step({}, cli, prompt=LONG, miner_cap_fn=boom)["outcome"] == "opened"
    run = cli.sessions()[0]["cmd"]
    assert int(run[run.index("--max-tokens") + 1]) == int(10 * 300 / 28.0) - len(LONG) // 4


# --- lỗi rõ ràng trước khi mở kênh không được "ăn" trần ngày -------------------------------------------------

def test_a_clean_refusal_before_any_channel_releases_the_daily_reservation(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "0.12")
    err = json.dumps({"ok": False, "code": "INSUFFICIENT_FUNDS", "message": "insufficient balance"})
    st = {}
    r = step(st, CLI(session=(1, "", err)))
    assert r["outcome"] == "error" and st[fd.KEY]["day"]["escrow"] == 0.0


@pytest.mark.parametrize("session", [
    (1, "", json.dumps({"ok": False, "message": "miner acknowledgement timed out", "channel": CH2})),  # có kênh
    (1, "", json.dumps({"ok": False, "message": "session outcome unknown"})),                        # mơ hồ
    (1, "", "Segmentation fault"),                                                                    # không JSON
    (None, "", ""),                                                                                   # quá giờ
])
def test_ambiguous_or_channel_failures_keep_the_daily_reservation(session):
    st = {}
    step(st, CLI(session=session))
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(0.05)


# --- trải đều trong ngày (đường cộng dồn, đuổi kịp khi lượt lỗi) -----------------------------------------------

DAY_START = NOW - NOW % 86400                                                  # NOW = 08:00 UTC


def _pcfg(**kw):
    base = {"per_day": 2000.0, "pace": True, "pace_window": 20.0, "pace_jitter": 0.0}
    base.update(kw)
    return base


def test_pace_limit_is_a_cumulative_line_reaching_the_full_cap_before_day_end():
    assert fd.pace_limit(_pcfg(), DAY_START) == (pytest.approx(100.0), True)            # 00:00 -> 1/20
    assert fd.pace_limit(_pcfg(), DAY_START + 8 * 3600) == (pytest.approx(900.0), True)
    assert fd.pace_limit(_pcfg(), DAY_START + 19 * 3600) == (2000.0, False)             # hết cửa sổ: cả trần
    assert fd.pace_limit(_pcfg(), DAY_START + 23 * 3600 + 3599) == (2000.0, False)
    assert fd.pace_limit(_pcfg(pace=False), DAY_START) == (2000.0, False)
    assert fd.pace_limit(_pcfg(per_day=0.0), DAY_START) == (0.0, False)


def test_pace_jitter_is_bounded_and_stable_within_the_hour():
    ratios = {round(fd.pace_limit(_pcfg(pace_jitter=0.2), DAY_START + 8 * 3600 + s, salt="w")[0]
                    / fd.pace_limit(_pcfg(), DAY_START + 8 * 3600 + s)[0], 9) for s in (0, 900, 3599)}
    assert len(ratios) == 1 and 0.8 - 1e-9 <= ratios.pop() <= 1.2 + 1e-9                # cùng hệ số cả giờ
    other_hours = {round(fd.pace_limit(_pcfg(pace_jitter=0.2), DAY_START + h * 3600, salt="w")[0]
                         / ((h + 1) / 20 * 2000), 6) for h in range(15)}
    assert len(other_hours) > 1                                                         # thật sự lệch theo giờ


def test_pace_is_on_by_default(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_PACE")
    cfg, errs = fd.config()
    assert errs == [] and cfg["pace"] is True and cfg["pace_window"] == 20 and cfg["pace_jitter"] == 0.2


@pytest.fixture
def paced_big(monkeypatch):
    for k, v in {"FLOP_DIRECT_PACE": "on", "FLOP_DIRECT_PACE_JITTER_PCT": "0", "FLOP_DIRECT_MAX_PER_DAY": "2000",
                 "FLOP_DIRECT_MAX_TOKENS": "1024", "FLOP_DIRECT_MODEL": "Qwen/Qwen3-14B",
                 "FLOP_DIRECT_MAX_PER_RUN": "10"}.items():
        monkeypatch.setenv(k, v)


def _day_state(escrow):
    return {fd.KEY: {"day": {"day": time.strftime("%Y-%m-%d", time.gmtime(NOW)), "escrow": escrow}}}


def test_behind_schedule_catches_up_within_the_run(paced_big):
    cli = MultiCLI()
    st = _day_state(300.0)                                                              # 08:00: được 900
    r = step(st, cli, prompt=LONG, miner_cap_fn=lambda m: 130.0)
    assert r["opened"] == 6 and st[fd.KEY]["day"]["escrow"] == pytest.approx(900.0, abs=1)


def test_on_schedule_waits_and_says_why(paced_big):
    cli = MultiCLI()
    r = step(_day_state(860.0), cli, prompt=LONG, miner_cap_fn=lambda m: 130.0)        # còn 40 < phần giờ 83
    assert r["outcome"] == "paced" and cli.sessions() == [] and "trải đều" in r["reason"]


def test_after_the_window_the_remainder_is_spent_even_in_a_small_session(paced_big):
    cli = MultiCLI()
    st = _day_state(1960.0)
    r = step(st, cli, prompt=LONG, miner_cap_fn=lambda m: 130.0, now=DAY_START + 20 * 3600)
    assert r["opened"] == 1 and st[fd.KEY]["day"]["escrow"] == pytest.approx(2000.0, abs=0.5)


def test_failed_runs_lose_nothing_over_a_day(paced_big):
    """Mô phỏng 1 ngày, lượt 5 phút; hỏng 6 giờ liền (02:00–08:00) + cứ 3 lượt hỏng 1 -> vẫn đủ 2000."""
    class Settled:                                                                      # mọi kênh settle kịp
        def get(self, cid):
            return paid()

    st, opened, cli = {}, 0, MultiCLI()
    for i in range(288):
        t = DAY_START + i * 300
        hour = (t - DAY_START) // 3600
        if 2 <= hour < 8 or i % 3 == 0:
            continue
        r = step(st, cli, explorer=Settled(), prompt=LONG, miner_cap_fn=lambda m: 130.0, now=t)
        opened += r.get("opened", 0)
        assert st[fd.KEY]["day"]["escrow"] <= fd.pace_limit(fd.config()[0], t)[0] + 1e-6
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(2000.0, abs=0.5) and opened <= 30


# --- audit 2026-11-13: 6 mục -------------------------------------------------------------------------------------

def test_learning_skips_gflops_per_token_without_completion_tokens():
    g, ms = {"gnpt": {MH: 28.0}}, {}
    fd._learn(g, ms, {"model_hash": MH, "ptok": 80, "miner": MINER},             # CLI không trả completion_tokens
              {"aggregateGn": str(28 * 1080), "capGflopsPerSec": 90})
    assert g["gnpt"][MH] == 28.0 and ms[fd._mkey(MINER)]["cap"] == 90.0          # công suất vẫn học


def test_missing_completion_tokens_does_not_stop_later_sessions(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    st = {}
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH}), "")), prompt=LONG,
         miner_cap_fn=lambda m: 130.0)
    info = {**paid(), "aggregateGn": str(28 * (len(LONG) // 4 + 1000)), "capGflopsPerSec": 130}
    nxt = CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), ""))
    r = step(st, nxt, prompt=LONG, explorer={CH: info}, now=NOW + 300, miner_cap_fn=lambda m: 130.0)
    run = nxt.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and int(run[run.index("--max-tokens") + 1]) > 800


def test_zero_min_escrow_offer_is_usable():
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=0)])
    run = cli.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and Decimal(run[run.index("--max-flop") + 1]) > 0


def test_docker_containers_are_named_per_call():
    cli = CLI()
    step({}, cli)
    names = [c["cmd"][c["cmd"].index("--name") + 1] for c in cli.calls]
    assert len(names) == 2 and len(set(names)) == 2 and all(n.startswith("flop-direct-") for n in names)
    for c in cli.calls:                                                       # tên nằm TRƯỚC image
        assert c["cmd"].index("--name") < c["cmd"].index(fd.DEFAULT_IMAGE)


def test_timeout_kills_the_named_container(monkeypatch):
    calls = []

    def fake_run(cmd, **kw):
        calls.append(list(cmd))
        if cmd[:2] == ["docker", "run"]:
            raise fd.subprocess.TimeoutExpired(cmd, kw.get("timeout"))
        return fd.subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(fd.subprocess, "run", fake_run)
    cmd = ["docker", "run", "--rm", "--name", "flop-direct-abc", "img", "session", "run"]
    assert fd._run(cmd, {}, 5) == (None, "", "")
    assert calls[-1] == ["docker", "kill", "flop-direct-abc"]
    calls.clear()
    assert fd._run(["node", "cli.js"], {}, 5) == (0, "", "")                  # lệnh cục bộ: không gọi docker kill
    assert ["docker", "kill"] not in [c[:2] for c in calls]


def test_balance_shrinks_the_session_to_what_the_wallet_holds(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    cli = CLI()
    r = step({}, cli, prompt=LONG, miner_cap_fn=lambda m: 130.0, balance_fn=lambda a: Decimal("40.5"))
    run = cli.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and Decimal(run[run.index("--max-flop") + 1]) <= Decimal(40)
    assert Decimal(run[run.index("--max-flop") + 1]) > Decimal(38)


def test_low_balance_stops_without_calling_the_cli_or_backing_off():
    cli, st = CLI(), {}
    r = step(st, cli, balance_fn=lambda a: Decimal("0.3"))                   # < phí chừa 0.5
    assert r["outcome"] == "low_balance" and cli.calls == [] and not mst(st).get("wait_until")
    r = step(st, CLI(), balance_fn=lambda a: Decimal("0.52"), offers=[offer(min_escrow=5 * 10 ** 16)])
    assert r["outcome"] == "low_balance"                                       # còn 0.02 < minEscrow 0.05


def test_balance_is_drawn_down_across_sessions_in_one_run(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "10")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.2")
    cli = MultiCLI()
    r = step({}, cli, balance_fn=lambda a: Decimal("1.15"))                    # 0.65 khả dụng -> 3 phiên 0.2
    assert r["opened"] == 3 and r["outcome"] == "opened" and "số dư" in r["reason"]


def test_balance_read_failure_keeps_the_old_behaviour():
    def boom(addr):
        raise RuntimeError("explorer down")

    cli = CLI()
    assert step({}, cli, balance_fn=boom)["outcome"] == "opened"


def test_fee_reserve_is_configurable(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "0")
    assert step({}, CLI(), balance_fn=lambda a: Decimal("0.3"))["outcome"] == "opened"
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "-1")
    assert step({}, CLI())["outcome"] == "unconfigured"


def _rich_state(n_ok=30, n_err=3):
    pend = [{"channel": "0x" + f"{i:064x}", "ts": NOW, "network": "testnet", "miner": MINER, "model": "m",
             "model_hash": MH, "ptok": 10, "completion_tokens": 100, "max_flop": "99.5", "settle_tx": "0x" + "ab" * 32}
            for i in range(n_ok)]
    pend += [{"channel": "0x" + f"{1000 + i:064x}", "ts": NOW, "network": "testnet", "miner": M2,
              "error": "miner acknowledgement timed out " * 5} for i in range(n_err)]
    return {fd.KEY: {"day": {"day": "2027-01-15", "escrow": 900.0}, "unknown_until": NOW + 99,
                     "miners": {fd._mkey(MINER): {"wait_until": NOW + 5, "cap": 130.0, "learned_junk": 1}},
                     "gnpt": {MH: 28.0}, "stats": {"paid": 4}, "pending": pend, "last_outcome": "opened"}}


def test_durable_view_round_trips_the_safety_state():
    st = _rich_state(3, 1)
    view = fd.durable_view(st[fd.KEY])
    new = {}
    assert fd.restore(new, json.loads(json.dumps(view)))
    g = new[fd.KEY]
    assert g["day"]["escrow"] == 900.0 and g["unknown_until"] == NOW + 99 and g["gnpt"] == {MH: 28.0}
    assert g["miners"][fd._mkey(MINER)] == {"wait_until": NOW + 5, "cap": 130.0}
    assert [p["channel"] for p in g["pending"]] == [p["channel"] for p in st[fd.KEY]["pending"]]
    assert "settle_tx" not in g["pending"][0] and g["pending"][-1]["error"]


def test_restore_never_overrides_local_state():
    st = {fd.KEY: {"day": {"day": "x", "escrow": 1.0}}}
    assert not fd.restore(st, {"day": {"day": "x", "escrow": 999.0}}) and st[fd.KEY]["day"]["escrow"] == 1.0
    assert not fd.restore({}, "garbage")


def test_backup_drops_dead_channels_before_sessions_just_opened(monkeypatch):
    """27/12: 31 kênh bỏ dở từ lâu + vài phiên vừa mở. Bản KV cũ bỏ đúng các phiên vừa mở và giữ đủ 31 kênh kia."""
    now = int(time.time())
    ch = lambda i: "0x" + hashlib.sha256(str(i).encode()).hexdigest()
    row = lambda i, ts, **k: {"channel": ch(i), "ts": ts, "network": "testnet", "miner": fd.fg.ss58_encode(hashlib.sha256(b"m%d" % i).digest()),
                              "model": "qwen/qwen3-14b", "max_flop": "1.25", **k}
    old_ok = [row(i, now - 5 * 86400 + i) for i in range(4)]
    dead = [row(100 + i, now - 9 * 86400 + i, error=fd.MT_ORPHAN_ERR, mt=True) for i in range(31)]
    fin = [row(200, now - 9 * 86400, error="x", force=True)]
    new = [row(300 + i, now - 60 + i, mt=True) for i in range(4)]
    g = {"pending": old_ok + dead + fin + new, "miners": {}}
    ids = lambda rows: {p["channel"] for p in rows}
    for lv in (0, 1, fd._SLIM_LEVEL, fd._SLIM_LEVEL + 1):                       # rút gọn trường trước, chưa bỏ kênh nào
        assert ids(fd.durable_view(g, lv, now)["pending"]) == ids(g["pending"])
    left = ids(fd.durable_view(g, fd._SLIM_LEVEL + 3, now)["pending"])          # bỏ 6: 4 kênh cũ không lỗi + 2 kênh lỗi cũ nhất
    assert left == ids(dead[2:] + fin + new)
    last = [ids(fd.durable_view(g, lv, now)["pending"]) for lv in range(fd.durable_levels(g))]
    assert all(ids(new) <= x for x in last if x & ids(dead)) and last[-1] == ids(fin)
    # Trọn đường sao lưu với trạng thái nặng như thật: phiên vừa mở luôn có trong KV.
    kv = {}
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, key, val: kv.update({key: val}) or True)
    g["miners"] = {hashlib.sha256(b"w%d" % i).hexdigest(): {"wait_until": now + 1500, "wait_why": "session failed", "offer_min": "6",
                                                            "offer_ts": now - i} for i in range(120)}
    assert ac.direct_kv_persist({fd.KEY: g}, KEY)
    body = ac.direct_kv_unpack(ac._kv_open(kv[ac.DIRECT_KV_KEY], KEY))
    assert ids(new + fin) <= ids(body["pending"])


def test_agent_persists_direct_state_to_its_own_kv_key_within_the_limit(monkeypatch):
    writes = []
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, key, val: writes.append((key, val)) or True)
    st = _rich_state(40, 3)
    assert ac.direct_kv_persist(st, KEY)
    assert len(writes) == 1 and writes[0][0] == ac.DIRECT_KV_KEY and len(writes[0][1]) <= ac.KV_VALUE_MAX
    body = ac.direct_kv_unpack(ac._kv_open(writes[0][1], KEY))
    assert body["day"]["escrow"] == 900.0 and sum(1 for p in body["pending"] if p.get("error")) == 3
    assert ac.direct_kv_persist(st, KEY) and len(writes) == 1                # không đổi -> không ghi lại
    st[fd.KEY]["day"]["escrow"] = 1000.0
    assert ac.direct_kv_persist(st, KEY) and len(writes) == 2


def test_failed_kv_write_is_retried_next_run(monkeypatch):
    ok = [False]
    monkeypatch.setattr(ac, "kv_set", lambda *a: ok[0])
    st = _rich_state(2, 0)
    assert not ac.direct_kv_persist(st, KEY) and ac.DIRECT_KV_HASH not in st
    ok[0] = True
    assert ac.direct_kv_persist(st, KEY) and st.get(ac.DIRECT_KV_HASH)


def test_agent_restores_direct_state_from_kv_after_cache_loss(monkeypatch):
    sealed = ac._kv_seal(KEY, fd.durable_view(_rich_state(2, 1)[fd.KEY]), ac.DIRECT_KV_KEY)
    monkeypatch.setattr(ac, "kv_get", lambda key: sealed if key == ac.DIRECT_KV_KEY else None)
    st = {}
    assert ac.direct_kv_hydrate(st, KEY) and st[fd.KEY]["day"]["escrow"] == 900.0
    assert len(st[fd.KEY]["pending"]) == 3
    other = Ed25519PrivateKey.from_private_bytes(bytes([1]) * 32)           # bản ký bằng khoá khác -> bỏ
    monkeypatch.setattr(ac, "kv_get", lambda key: ac._kv_seal(other, {"day": {"day": "x", "escrow": 0.0}}))
    st2 = {}
    assert not ac.direct_kv_hydrate(st2, KEY) and fd.KEY not in st2
    monkeypatch.setattr(ac, "kv_get", lambda key: (_ for _ in ()).throw(RuntimeError("down")))
    assert not ac.direct_kv_hydrate({}, KEY)


def test_agent_miner_capacity_matches_other_ss58_prefixes(monkeypatch):
    monkeypatch.setenv("FLOP_GATEWAY_PROMPTS", "Explain optimistic versus pessimistic locking in distributed databases.")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    cli = CLI()
    monkeypatch.setattr(fd, "_run", cli)
    other_prefix = fg.ss58_encode(bytes([7]) * 32, prefix=0)                  # cùng ví MINER, prefix khác

    class _R:
        status_code = 200
        text = ""

        def __init__(self, data):
            self._d = data

        def json(self):
            return self._d

        def raise_for_status(self):
            return None

    def get(url, **k):
        if "/api/session-offers" in url:
            return _R({"data": [offer()]})
        if url.endswith("/api/compute-channels"):
            return _R({"data": [{"miner": other_prefix, "capGflopsPerSec": 130}]})
        if "/api/models" in url:
            return _R({"models": []})
        if "/api/accounts/" in url:
            return _R({"balance": str(10 ** 21)})
        return _R({})

    monkeypatch.setattr(ac.requests, "get", get)
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    monkeypatch.setattr(ac, "_telegram_send", lambda m: True)
    assert ac.direct_session_step({}, KEY, NOW) == "opened"
    run = cli.sessions()[0]["cmd"]
    ptok = len(run[run.index("--prompt") + 1]) // 4
    assert int(run[run.index("--max-tokens") + 1]) > int(10 * 300 / 28.0) - ptok    # đã dùng cap 130, không phải 10


# --- audit vòng 2 (2026-11-13): CLI 0.4.4 trong image ------------------------------------------------------------

def _dur_offer(seconds, **kw):
    o = offer(**kw)
    o["offer"]["maxDuration"] = str(seconds)
    return o


def test_cli_gets_the_indexer_url_for_offer_discovery():
    cli = CLI()
    step({}, cli, indexer_url="https://testnet.flopscan.io/")
    run = cli.sessions()[0]
    assert run["env"]["FLOP_INDEXER_URL"] == "https://testnet.flopscan.io"
    assert run["cmd"][run["cmd"].index("FLOP_INDEXER_URL") - 1] == "-e"              # chỉ TÊN trên dòng lệnh
    cli2 = CLI()
    step({}, cli2)
    assert "FLOP_INDEXER_URL" not in cli2.sessions()[0]["env"]


def test_session_timeout_covers_the_channel_max_duration():
    cli = CLI()
    step({}, cli, offers=[_dur_offer(600)])
    assert cli.sessions()[0]["timeout"] == 600 + fd.MAXDUR_MARGIN_SEC + fd.DEFAULT_RPC_TIMEOUT_MS // 1000
    cli = CLI()
    step({}, cli, offers=[_dur_offer(120)])
    assert cli.sessions()[0]["timeout"] == fd.DEFAULT_TIMEOUT_SEC + fd.DEFAULT_RPC_TIMEOUT_MS // 1000                  # không thấp hơn cấu hình


def test_a_session_that_cannot_outlive_its_channel_is_not_started():
    cli = CLI()
    r = step({}, cli, offers=[_dur_offer(900)], deadline=NOW + 900.0, clock=lambda: float(NOW))
    assert r["outcome"] == "run_budget" and cli.sessions() == [] and str(900 + fd.MAXDUR_MARGIN_SEC + fd.DEFAULT_RPC_TIMEOUT_MS // 1000) in r["reason"]


def test_a_long_offer_is_skipped_for_a_miner_that_fits(monkeypatch, three_miners):
    def offers_fn(miner, mh):
        return [_dur_offer(900 if miner == MINER else 200, miner=miner, model_hash=mh or MH)]

    cli = MultiCLI()
    r = step({}, cli, offers_fn=offers_fn, deadline=NOW + 900.0, clock=lambda: float(NOW))
    assert MINER not in cli.miners() and r["opened"] >= 1


def test_sizing_uses_the_shortest_offer_duration(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "Qwen/Qwen3-14B")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    cli = CLI()
    step({}, cli, prompt=LONG, offers=[_dur_offer(600), _dur_offer(60)], miner_cap_fn=lambda m: 130.0)
    run = cli.sessions()[0]
    assert int(run["cmd"][run["cmd"].index("--max-tokens") + 1]) == int(130 * 60 / 28.0) - len(LONG) // 4
    assert run["timeout"] == 600 + fd.MAXDUR_MARGIN_SEC + fd.DEFAULT_RPC_TIMEOUT_MS // 1000                                 # chờ theo offer DÀI nhất


def test_escrow_fits_every_precision_the_miner_offers():
    lo, hi = offer(min_escrow=5 * 10 ** 16), offer(min_escrow=2 * 10 ** 17)
    lo["offer"]["precision"], hi["offer"]["precision"] = 0, 1
    esc, why, mh = fd.choose_escrow([lo, hi], MINER, None, Decimal(100))
    assert esc == "0.2" and mh == MH
    same = offer(min_escrow=2 * 10 ** 17)
    same["offer"]["precision"] = 0
    assert fd.choose_escrow([lo, same], MINER, None, Decimal(100))[0] == "0.05"      # cùng precision: thấp nhất


def test_cli_timeout_marks_the_run_for_orphan_discovery_and_finds_the_channel():
    st, alerts = {}, []
    step(st, CLI(session=(None, "", "")), alerts=alerts)
    assert st[fd.KEY]["orphan_since"] == NOW and mst(st)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "openedAt": (NOW + 5) * 1000},
            {"channelId": CH2, "agent": OTHER, "miner": MINER, "openedAt": (NOW + 5) * 1000},          # ví khác
            {"channelId": "0x" + "ef" * 32, "agent": ADDR, "miner": MINER, "openedAt": (NOW - 3600) * 1000}]  # cũ
    r = step(st, CLI(), now=NOW + 300, own_channels_fn=lambda a: rows, alerts=alerts)
    pend = st[fd.KEY]["pending"]
    assert [p["channel"] for p in pend] == [CH] and pend[0]["error"] and any("mồ côi" in a or "CLI không báo id" in a
                                                                             for a in alerts)
    assert r["outcome"] in ("pending", "hold_unknown")                                 # miner bị chặn tới khi kênh xong
    step(st, CLI(), explorer={CH: paid()}, now=NOW + 600, own_channels_fn=lambda a: rows)
    # Kênh mồ côi đã xong (gỡ luôn khoản giữ của phiên -> miner mở phiên mới ngay; CLI giả trả lại cùng id CH).
    assert [p for p in st[fd.KEY]["pending"] if p.get("error")] == [] and fd._short(CH) in st[fd.KEY]["done"]
    assert tm.load_ledger()["session_cumulative"]["FLOP"] == "0.021"                 # kênh mồ côi PAID -> ghi sổ
    step(st, CLI(), explorer={CH: paid()}, now=NOW + 900, own_channels_fn=lambda a: rows)
    assert [p for p in st[fd.KEY]["pending"] if p.get("error")] == []                # không thêm lại kênh đã xong


def test_orphan_search_stops_after_its_window():
    st = {fd.KEY: {"orphan_since": NOW}}
    seen = []
    step(st, CLI(), now=NOW + fd.ORPHAN_WINDOW_SEC + 1, own_channels_fn=lambda a: seen.append(a) or [])
    assert seen == [] and "orphan_since" not in st[fd.KEY]


def test_orphan_lookup_failure_is_harmless():
    def boom(addr):
        raise RuntimeError("explorer down")

    st = {fd.KEY: {"orphan_since": NOW}}
    assert step(st, CLI(), now=NOW + 300, own_channels_fn=boom)["outcome"] == "opened"


def test_unknown_outcome_message_without_channel_also_starts_orphan_discovery():
    err = json.dumps({"ok": False, "message": "settlement outcome unknown"})
    st = {}
    step(st, CLI(session=(1, "", err)))
    assert st[fd.KEY]["orphan_since"] == NOW


def test_ledger_write_failure_keeps_the_channel_pending(monkeypatch):
    st = {}
    step(st, CLI())
    real, broken = tm._save_ledger, [True]
    monkeypatch.setattr(tm, "_save_ledger", lambda state, path=None: False if broken[0] else real(state, path))
    other = (0, json.dumps({"ok": True, "channel": CH2}), "")
    r = step(st, CLI(session=other), explorer={CH: paid()}, now=NOW + 300)
    assert r["booked"] == 0 and any(p["channel"] == CH for p in st[fd.KEY]["pending"])
    broken[0] = False
    step(st, CLI(session=other), explorer={CH: paid()}, now=NOW + 600)
    assert all(p["channel"] != CH for p in st[fd.KEY]["pending"])


def test_record_direct_spend_reports_a_failed_save(monkeypatch):
    monkeypatch.setattr(tm, "_save_ledger", lambda state, path=None: False)
    assert tm.record_direct_spend("1.5", "m", CH)["outcome"] == "save_failed"


def test_channels_missing_from_the_explorer_for_two_days_are_dropped_with_an_alert():
    st, alerts = {}, []
    step(st, CLI())
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), now=NOW + 3600)  # 404 một giờ: vẫn giữ
    assert any(p["channel"] == CH for p in st[fd.KEY]["pending"])
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), now=NOW + fd.MISSING_DROP_SEC + 1,
         alerts=alerts)
    assert all(p["channel"] != CH for p in st[fd.KEY]["pending"])
    assert st[fd.KEY]["stats"]["missing"] == 1 and any("không có trên explorer" in a for a in alerts)


def test_open_channels_are_never_dropped_by_age():
    st = {}
    step(st, CLI())
    still_open = {"agent": ADDR, "status": "open", "paymentStatus": "LOCKED", "observationHead": "finalized"}
    step(st, CLI(), explorer={CH: still_open}, now=NOW + fd.MISSING_DROP_SEC + 1)
    assert any(p["channel"] == CH for p in st[fd.KEY]["pending"])


def test_direct_deadline_defaults_and_clamps(monkeypatch):
    monkeypatch.setattr(ac, "_RUN_STARTED", 1000.0)
    monkeypatch.delenv("FLOP_DIRECT_RUN_BUDGET_SEC", raising=False)
    assert ac.direct_deadline() == 4700.0
    monkeypatch.setenv("FLOP_DIRECT_RUN_BUDGET_SEC", "9000")
    assert ac.direct_deadline() == 6600.0
    monkeypatch.setattr(ac, "_RUN_STARTED", None)
    assert ac.direct_deadline() == float("inf")


def test_agent_filters_expired_offers_and_passes_the_indexer(monkeypatch):
    monkeypatch.setenv("FLOP_GATEWAY_PROMPTS", "q1")
    cli = CLI()
    monkeypatch.setattr(fd, "_run", cli)
    seen = []
    expired = offer(min_escrow=1)
    expired["offer"]["expiry"] = "100"
    live = offer(min_escrow=5 * 10 ** 16)
    live["offer"]["expiry"] = "99999999"

    class _R:
        status_code = 200
        text = ""

        def __init__(self, data):
            self._d = data

        def json(self):
            return self._d

        def raise_for_status(self):
            return None

    def get(url, **k):
        seen.append((url, dict(k.get("params") or {})))
        if url.endswith("/api/stats"):
            return _R({"latestBlockNumber": 5000})
        if "/api/session-offers" in url:
            return _R({"data": [expired, live]})
        return _R({})

    monkeypatch.setattr(ac.requests, "get", get)
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    monkeypatch.setattr(ac, "_telegram_send", lambda m: True)
    assert ac.direct_session_step({}, KEY, NOW) == "opened"
    offer_q = [p for u, p in seen if "/api/session-offers" in u][0]
    assert offer_q["minExpiry"] == "5001"
    run = cli.sessions()[0]
    assert Decimal(run["cmd"][run["cmd"].index("--max-flop") + 1]) >= Decimal("0.05")  # không theo offer hết hạn
    assert run["env"]["FLOP_INDEXER_URL"] == "https://testnet.flopscan.io"


# --- audit vòng 3: settle cưỡng bức, đối soát khi tắt, đổi mạng -----------------------------------------------------

class FinCLI(CLI):
    """CLI giả có lệnh `channel finalize`."""

    def __init__(self, fin=(0, json.dumps({"ok": True, "channel_id": CH, "tx_hash": "0x" + "aa" * 32}), ""), **kw):
        super().__init__(**kw)
        self.fin = fin

    def __call__(self, cmd, env, timeout):
        if "finalize" in cmd:
            self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
            return self.fin
        return super().__call__(cmd, env, timeout)

    def finalizes(self):
        return [c for c in self.calls if "finalize" in c["cmd"]]


FORCED = (0, json.dumps({"ok": True, "channel": CH, "cooperative": False, "completion_tokens": "2"}), "")
OTHER_SESSION = (0, json.dumps({"ok": True, "channel": CH2}), "")
STILL_OPEN = {"agent": ADDR, "status": "open", "paymentStatus": "LOCKED", "observationHead": "finalized"}


def test_force_settled_session_is_finalized_after_the_challenge_window():
    st, alerts = {}, []
    step(st, CLI(session=FORCED))
    assert st[fd.KEY]["pending"][0]["force"] is True
    cli = FinCLI(session=OTHER_SESSION)
    step(st, cli, explorer={CH: STILL_OPEN}, now=NOW + 7 * 3600, alerts=alerts)
    assert cli.finalizes() == [] and not any(CH[:18] in a for a in alerts)            # chờ 7 ngày là bình thường
    cli = FinCLI(session=OTHER_SESSION)
    t = NOW + fd.FINALIZE_AFTER_SEC + 1
    step(st, cli, explorer={CH: STILL_OPEN}, now=t)
    fin = cli.finalizes()
    c = fin[0]["cmd"]
    assert len(fin) == 1 and c[-1] == CH and c[len(c) - 1 - c[::-1].index("--network") + 1] == "testnet"
    rec = [p for p in st[fd.KEY]["pending"] if p["channel"] == CH][0]
    assert rec["fin_tries"] == 1 and rec["fin_tx"].startswith("0xaa")
    cli = FinCLI(session=OTHER_SESSION)
    step(st, cli, explorer={CH: STILL_OPEN}, now=t + 3600)
    assert cli.finalizes() == []                                                        # mỗi ngày một lần
    step(st, FinCLI(session=OTHER_SESSION), explorer={CH: paid()}, now=t + 7200)
    assert all(p["channel"] != CH for p in st[fd.KEY]["pending"])
    assert tm.load_ledger()["session_cumulative"]["FLOP"] == "0.021"                    # PAID sau finalize -> ghi sổ


def test_finalize_gives_up_after_max_failures_with_an_alert():
    st, alerts = {}, []
    step(st, CLI(session=FORCED))
    bad = (1, "", json.dumps({"ok": False, "message": "ChallengeWindowOpen"}))
    t = NOW + fd.FINALIZE_AFTER_SEC + 1
    n = fd.FINALIZE_MAX_TRIES
    assert n >= 10                                   # cửa sổ 604800 block ở ~2 s/block: tới ~14-17 ngày
    for i in range(n + 1):
        cli = FinCLI(fin=bad, session=OTHER_SESSION)
        step(st, cli, explorer={CH: STILL_OPEN}, now=t + i * fd.FINALIZE_RETRY_SEC, alerts=alerts)
        assert len(cli.finalizes()) == (1 if i < n else 0)
    assert sum(1 for a in alerts if "finalize" in a) == 1


def test_disabled_agent_still_books_channels_left_pending(monkeypatch):
    st = {}
    step(st, CLI())
    monkeypatch.setenv("FLOP_DIRECT_ENABLED", "off")
    cli = CLI()
    r = step(st, cli, explorer={CH: paid()}, now=NOW + 300)
    assert r["outcome"] == "off" and r["booked"] == 1 and cli.calls == [] and st[fd.KEY]["pending"] == []
    assert step(st, CLI(), now=NOW + 600)["outcome"] == "off"


def test_bad_config_or_denied_miners_still_reconcile(monkeypatch):
    st = {}
    step(st, CLI())
    monkeypatch.setenv("FLOP_DIRECT_VIA", "nonsense")
    r = step(st, CLI(), explorer={CH: paid()}, now=NOW + 300)
    assert r["outcome"] == "unconfigured" and r["booked"] == 1
    monkeypatch.setenv("FLOP_DIRECT_VIA", "offer")
    st2 = {}
    step(st2, CLI(session=OTHER_SESSION))
    monkeypatch.setenv("FLOP_DIRECT_DENY_MINERS", MINER)
    r = step(st2, CLI(), explorer={CH2: paid()}, now=NOW + 300)
    assert r["outcome"] == "refused" and r["booked"] == 1


def test_channels_of_the_other_network_are_dropped_without_lookup():
    st = {}
    step(st, CLI(), network="devnet")
    seen = []
    explorer = type("E", (), {"get": lambda self, c: seen.append(c) or None})()
    step(st, CLI(session=OTHER_SESSION), explorer=explorer, now=NOW + 300)
    assert CH not in seen and all(p["channel"] != CH for p in st[fd.KEY]["pending"])
    assert st[fd.KEY]["stats"]["other_network"] == 1


def test_learned_capacity_survives_an_early_stop():
    st = {}
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH, "completion_tokens": "2"}), "")))
    st[fd.KEY]["wait_until"] = NOW + 99999                                              # chốt chung dừng sớm
    step(st, CLI(), explorer={CH: {**paid(), "capGflopsPerSec": 77}}, now=NOW + 300)
    assert mst(st)["cap"] == 77.0


def test_agent_reconciles_while_disabled(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_ENABLED", "off")
    called = []
    monkeypatch.setattr(fd, "run_step", lambda state, **kw: called.append(1) or {"outcome": "off", "opened": 0})
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    assert ac.direct_session_step({}, KEY, NOW) == "off" and called == []
    assert ac.direct_session_step({fd.KEY: {"pending": [{"channel": CH}]}}, KEY, NOW) == "off" and called == [1]


# --- audit vòng 4: "settled mà chưa PAID" không phải hoàn tiền; finalize không gọi lại ---------------------------------

POSTED = {"agent": ADDR, "status": "settled", "paymentStatus": "LOCKED", "observationHead": "finalized"}


@pytest.mark.parametrize("info,kind", [
    ({"agent": ADDR, "status": "timedout", "paymentStatus": "REFUNDED", "observationHead": "finalized"}, "refunded"),
    ({"agent": ADDR, "status": "settled", "paymentStatus": "REFUNDED", "observationHead": "finalized"}, "refunded"),
    ({"agent": ADDR, "status": "expired", "paymentStatus": "LOCKED", "observationHead": "finalized"}, "refunded"),
    (POSTED, "posted"),
    ({**POSTED, "status": "closed"}, "posted"),
    ({**POSTED, "observationHead": "best"}, "open"),
    ({"agent": ADDR, "status": "open", "paymentStatus": "LOCKED", "observationHead": "finalized"}, "open"),
])
def test_only_explicit_refunds_are_refunds(info, kind):
    assert fd.classify_channel(info, ADDR)[0] == kind


def test_settled_but_unpaid_channel_is_kept_and_finalized_later():
    st, alerts = {}, []
    step(st, CLI())                                                               # phiên thường (không cờ cưỡng bức)
    step(st, CLI(session=OTHER_SESSION), explorer={CH: POSTED}, now=NOW + 7 * 3600, alerts=alerts)
    rec = [p for p in st[fd.KEY]["pending"] if p["channel"] == CH][0]
    assert rec["force"] is True and "refunded" not in (st[fd.KEY].get("stats") or {})
    assert not any(CH[:18] in a for a in alerts)                                  # không báo "kẹt" sau 6 giờ
    cli = FinCLI(session=OTHER_SESSION)
    step(st, cli, explorer={CH: POSTED}, now=NOW + fd.FINALIZE_AFTER_SEC + 1)
    assert len(cli.finalizes()) == 1


def test_successful_finalize_is_not_repeated_and_a_slow_explorer_alerts_once():
    st, alerts = {}, []
    step(st, CLI(session=FORCED))
    t = NOW + fd.FINALIZE_AFTER_SEC + 1
    step(st, FinCLI(session=OTHER_SESSION), explorer={CH: POSTED}, now=t)
    calls = 0
    for i in range(1, 6):
        cli = FinCLI(session=OTHER_SESSION)
        step(st, cli, explorer={CH: POSTED}, now=t + i * fd.FINALIZE_RETRY_SEC, alerts=alerts)
        calls += len(cli.finalizes())
    assert calls == 0                                                              # đã có tx: không gọi lại
    assert sum(1 for a in alerts if "đã finalize" in a) == 1
    assert not any("thất bại" in a for a in alerts)


def test_finalize_tx_survives_the_kv_round_trip():
    g = {"pending": [{"channel": CH, "ts": NOW, "network": "testnet", "miner": MINER, "force": True,
                      "fin_tries": 1, "fin_at": NOW, "fin_tx": "0x" + "aa" * 32, "fin_alerted": NOW}]}
    new = {}
    assert fd.restore(new, json.loads(json.dumps(fd.durable_view(g, level=1))))
    p = new[fd.KEY]["pending"][0]
    assert p["fin_tx"] == "0x" + "aa" * 32 and p["force"] is True and p["fin_alerted"] == NOW


# --- số dư: ví mất CẢ escrow (1% phí kiểm toán không về ví) ---------------------------------------------------------

def test_cooperative_settlement_deducts_the_whole_escrow_from_the_balance():
    tm.credit("100")
    st = {}
    step(st, CLI())
    info = {**paid(miner_paid=99 * 10 ** 15, burned=0), "escrow": str(10 ** 17), "cooperative": True}
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), explorer={CH: info}, now=NOW + 300)
    led = tm.load_ledger()
    assert led["balances"]["FLOP"] == "99.9"                    # trừ escrow 0.1, không phải 0.099
    assert led["session_cumulative"]["FLOP"] == "0.099"         # thước đo airdrop = số chain ghi cho ví
    assert led["direct_count"]["FLOP"] == 1 and led["entries"][-1]["escrow"] == "0.1"


def test_force_settlement_deducts_only_what_was_paid():
    tm.credit("100")
    st = {}
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH, "cooperative": False}), "")))
    info = {**paid(miner_paid=3 * 10 ** 15, burned=0), "escrow": str(10 ** 17), "cooperative": False}
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), explorer={CH: info}, now=NOW + 300)
    assert tm.load_ledger()["balances"]["FLOP"] == "99.997"


def test_record_direct_spend_without_escrow_keeps_the_old_behaviour():
    tm.credit("10")
    tm.record_direct_spend("1.5", "inference-session direct m", CH)
    assert tm.load_ledger()["balances"]["FLOP"] == "8.5"


def test_balance_line_accounts_for_pending_direct_escrow():
    st = {fd.KEY: {"pending": [{"channel": CH, "network": "testnet", "max_flop": "100"}]}}
    assert "⚠️" not in ac.balance_line(st, Decimal("900"), "1000")                   # 100 đang khoá trong kênh
    assert "100 escrow" in ac.balance_line(st, Decimal("900"), "1000")
    assert "⚠️ lệch 25" in ac.balance_line(st, Decimal("925"), "1000")              # faucet nạp mà sổ thiếu
    assert "⚠️" in ac.balance_line({}, Decimal("998.5"), "1000")
    assert "⚠️" not in ac.balance_line({}, Decimal("998.5"), "1000", direct_count=200)   # phí mở 200 kênh


# --- bộ canh chi thật cho mua trực tiếp ------------------------------------------------------------------------------

def test_settled_counts_paid_channels_even_without_booking():
    st = {}
    step(st, CLI(), network="devnet", book=False)
    r = step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), explorer={CH: paid()},
             network="devnet", book=False, now=NOW + 300)
    assert r["settled"] == 1 and r["booked"] == 0


def test_agent_alerts_when_direct_buying_stalls(monkeypatch):
    sent = []
    monkeypatch.setattr(ac, "_telegram_send", lambda m: sent.append(m) or True)
    st = {}
    for i in range(6):
        ac._DIRECT_LAST = ({"outcome": "low_balance", "settled": 0, "reason": "hết FLOP", "balance": 0.2},
                           "testnet", "https://testnet.flopscan.io")
        ac.direct_watchdog_step(st, NOW + i * 300)
    assert len(sent) == 1 and "MUA TRỰC TIẾP (testnet)" in sent[0] and ac._DIRECT_LAST is None
    ac.direct_watchdog_step(st, NOW + 9999)                                 # lượt không chạy bước direct: bỏ qua
    assert len(sent) == 1


def test_agent_direct_watchdog_is_quiet_when_disabled(monkeypatch):
    sent = []
    monkeypatch.setattr(ac, "_telegram_send", lambda m: sent.append(m) or True)
    monkeypatch.setenv("FLOP_DIRECT_ENABLED", "off")
    st = {}
    for i in range(10):
        ac._DIRECT_LAST = ({"outcome": "off"}, "testnet", "")
        ac.direct_watchdog_step(st, NOW + i * 300)
    assert sent == [] and not st.get("real_spend_watch_direct")


def test_direct_session_step_hands_its_result_to_the_watchdog(monkeypatch):
    monkeypatch.setattr(fd, "run_step", lambda state, **kw: {"outcome": "no_offer", "opened": 0, "settled": 0})
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    monkeypatch.setattr(ac, "kv_get", lambda *a, **k: None)
    ac._DIRECT_LAST = None
    ac.direct_session_step({}, KEY, NOW)
    assert ac._DIRECT_LAST and ac._DIRECT_LAST[0]["outcome"] == "no_offer" and ac._DIRECT_LAST[1] == "testnet"


# --- kênh mồ côi: giữ escrow cho cổng gateway tới khi tìm ra kênh ----------------------------------------------------

def test_cli_timeout_holds_escrow_until_the_orphan_is_found():
    st = {}
    step(st, CLI(session=(None, "", "")))
    held = st[fd.KEY]["unknown_escrow"]
    assert len(held) == 1 and held[0][1] == "testnet" and Decimal(held[0][2]) > 0
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "openedAt": (NOW + 5) * 1000, "escrow": str(4 * 10 ** 16)}]
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), now=NOW + 300,
         own_channels_fn=lambda a: rows)
    rec = [p for p in st[fd.KEY]["pending"] if p["channel"] == CH][0]
    assert rec["max_flop"] == "0.04" and st[fd.KEY]["unknown_escrow"] == []   # escrow thật thay khoản giữ


def test_orphan_hold_is_dropped_with_the_search_window():
    st = {}
    step(st, CLI(session=(None, "", "")))
    step(st, CLI(), now=NOW + fd.ORPHAN_WINDOW_SEC + 1, own_channels_fn=lambda a: [])
    assert "unknown_escrow" not in st[fd.KEY] and "orphan_since" not in st[fd.KEY]


# --- kênh bị hoàn trả phần giữ trong trần ngày ------------------------------------------------------------------------

REFUNDED = {"agent": ADDR, "status": "timedout", "paymentStatus": "REFUNDED", "observationHead": "finalized",
            "minerPaid": "0", "burned": "0"}
REFUND_ERR = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "channel": CH,
                                 "message": "channel refunded: verified work cannot settle within its calibrated lifetime"}))


def test_refunded_channel_gives_its_escrow_back_to_the_daily_cap(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "0.12")
    st = {}
    step(st, CLI(session=REFUND_ERR))
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(0.05)
    assert [p.get("max_flop") for p in st[fd.KEY]["pending"]] == ["0.05"]       # bản ghi lỗi giữ escrow
    for v in st[fd.KEY]["miners"].values():
        v["wait_until"] = 0
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), explorer={CH: REFUNDED}, now=NOW + 300)
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(0.05)                   # trả 0.05 của kênh hoàn, giữ 0.05 mới


def test_twenty_refunds_no_longer_burn_the_day(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "0.2")
    st, opened, t = {}, 0, NOW
    for i in range(20):
        cid = "0x" + f"{i + 1:064x}"
        err = (1, "", json.dumps({"ok": False, "channel": cid, "message": "channel refunded: verified work"}))
        prev = "0x" + f"{i:064x}"
        for v in (st.get(fd.KEY) or {}).get("miners", {}).values():
            v["wait_until"] = 0
        r = step(st, CLI(session=err), explorer={prev: REFUNDED}, now=t)
        opened += 1 if r["outcome"] == "error" else 0
        t += 300
    assert opened == 20                                                          # trước: dừng sau 4 lần (0.2 / 0.05)


def test_refund_of_a_channel_opened_yesterday_does_not_touch_today(monkeypatch):
    st = {}
    step(st, CLI(session=REFUND_ERR))
    st[fd.KEY]["day"] = {"day": "x", "escrow": 0.05}
    tomorrow = NOW + 86400
    for v in st[fd.KEY]["miners"].values():
        v["wait_until"] = 0
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), explorer={CH: REFUNDED}, now=tomorrow)
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(0.05)                   # chỉ phiên mới hôm nay


def test_pending_escrow_survives_the_trimmed_kv_view():
    g = {"pending": [{"channel": CH, "ts": NOW, "network": "testnet", "miner": MINER, "max_flop": "99.5",
                      "model_hash": MH, "ptok": 10}]}
    v = fd.durable_view(g, level=1)
    assert v["pending"][0]["max_flop"] == "99.5" and "model_hash" not in v["pending"][0]


# --- gửi Telegram lỗi thì lượt sau báo lại -------------------------------------------------------------------------

def test_failed_alert_is_retried_next_run(monkeypatch):
    sent, ok = [], [False]
    monkeypatch.setattr(ac, "_telegram_send", lambda m: sent.append(m) or ok[0])
    st = {}

    def run(i):
        ac._DIRECT_LAST = ({"outcome": "low_balance", "settled": 0, "reason": "hết FLOP"}, "testnet", "")
        ac.direct_watchdog_step(st, NOW + i * 300)

    for i in range(6):
        run(i)
    assert len(sent) == 1 and not st["real_spend_watch_direct"].get("alerted_ts")   # gửi lỗi: chưa coi là đã báo
    ok[0] = True
    run(6)
    assert len(sent) == 2 and st["real_spend_watch_direct"]["alerted_ts"] == NOW + 6 * 300
    run(7)
    assert len(sent) == 2                                                             # đã báo: chờ realert


def test_unmark_alert_restores_the_previous_mark():
    import flop_watchdog as wd
    st = {wd.DIRECT_KEY: {"misses": 9, "alerted_ts": 500}}
    wd.unmark_alert(st, wd.DIRECT_KEY, 100)
    assert st[wd.DIRECT_KEY] == {"misses": 9, "alerted_ts": 100}
    wd.unmark_alert(st, wd.DIRECT_KEY, None)
    assert "alerted_ts" not in st[wd.DIRECT_KEY]


# --- cửa sổ tìm kênh mồ côi gia hạn theo lần ngắt GẦN NHẤT ------------------------------------------------------------

def test_a_later_cli_cut_extends_the_orphan_search():
    st = {}
    step(st, CLI(session=(None, "", "")))                                      # ngắt lần 1 (t0)
    for v in st[fd.KEY]["miners"].values():
        v["unknown_until"] = 0
    later = NOW + fd.ORPHAN_WINDOW_SEC - 3600
    step(st, CLI(session=(None, "", "")), now=later, own_channels_fn=lambda a: [])   # ngắt lần 2, gần hết cửa sổ
    assert len(st[fd.KEY]["unknown_escrow"]) == 2
    t = NOW + fd.ORPHAN_WINDOW_SEC + 3600                                      # cửa sổ của lần 1 đã qua
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "openedAt": later * 1000, "escrow": str(5 * 10 ** 16)}]
    for v in st[fd.KEY]["miners"].values():
        v["unknown_until"] = 0
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": CH2}), "")), now=t, own_channels_fn=lambda a: rows)
    g = st[fd.KEY]
    assert any(p["channel"] == CH for p in g["pending"])                       # kênh của lần ngắt 2 vẫn được tìm ra
    assert g.get("orphan_since") and len(g["unknown_escrow"]) == 0             # khoản giữ lần 1 hết hạn; lần 2 đã khớp


def test_an_unfound_hold_expires_with_an_alert():
    st, alerts = {}, []
    step(st, CLI(session=(None, "", "")))
    step(st, CLI(), now=NOW + fd.ORPHAN_WINDOW_SEC + 1, own_channels_fn=lambda a: [], alerts=alerts)
    assert not st[fd.KEY].get("unknown_escrow") and "orphan_since" not in st[fd.KEY]
    assert any("không tìm thấy kênh" in a for a in alerts)


# --- H1: lượt bị giết GIỮA phiên không được quên kênh / trần ngày ------------------------------------------------------

class SeqCLI(CLI):
    """CLI giả trả lần lượt từng kết quả phiên; một phần tử là ngoại lệ thì NÉM nó (runner chết giữa phiên)."""

    def __init__(self, results):
        super().__init__()
        self.results = list(results)

    def __call__(self, cmd, env, timeout):
        if "keys" in cmd and "import" in cmd:
            return super().__call__(cmd, env, timeout)
        self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
        r = self.results.pop(0)
        if isinstance(r, BaseException):
            raise r
        return r


def test_checkpoint_runs_before_every_cli_session_with_the_attempt_mark(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    st, snaps = {}, []
    ok1 = (0, json.dumps({"ok": True, "channel": CH}), "")
    ok2 = (0, json.dumps({"ok": True, "channel": CH2}), "")
    step(st, SeqCLI([ok1, ok2]), checkpoint=lambda: snaps.append(json.loads(json.dumps(st[fd.KEY]))))
    before = [s for s in snaps if s.get("attempt")]
    assert len(before) == 2                                                     # một mốc trước MỖI phiên
    assert before[0]["attempt"]["miner"] == MINER and before[0]["day"]["escrow"] == pytest.approx(0.05)
    assert [p["channel"] for p in before[1]["pending"]] == [CH]                 # kênh phiên 1 đã xuống đĩa trước phiên 2
    assert "attempt" not in st[fd.KEY]                                          # phiên xong: không còn mốc


def test_a_run_killed_mid_session_is_recovered_as_an_unknown_outcome(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    st, snaps = {}, []
    ok1 = (0, json.dumps({"ok": True, "channel": CH}), "")
    with pytest.raises(RuntimeError):
        step(st, SeqCLI([ok1, RuntimeError("runner chết giữa phiên 2")]),
             checkpoint=lambda: snaps.append(json.loads(json.dumps(st[fd.KEY]))))
    disk = snaps[-1]                                                            # thứ duy nhất còn lại trên đĩa
    assert [p["channel"] for p in disk["pending"]] == [CH]                      # phiên 1 không bị quên
    assert disk["day"]["escrow"] == pytest.approx(0.1)                          # trần ngày giữ cả phiên 2
    assert fd.durable_view(disk)["attempt"]["escrow"] == "0.05"                 # đi cả lên KV
    a_ts = disk["attempt"]["ts"]
    rows = [{"channelId": CH2, "agent": ADDR, "miner": MINER, "openedAt": (a_ts + 8) * 1000,
             "escrow": str(5 * 10 ** 16)}]
    st2, alerts, cli = {fd.KEY: disk}, [], CLI()
    step(st2, cli, now=NOW + 300, own_channels_fn=lambda a: rows, alerts=alerts)
    g = st2[fd.KEY]
    assert "attempt" not in g and any("NGẮT giữa phiên" in a for a in alerts)
    assert {p["channel"] for p in g["pending"]} == {CH, CH2}                    # kênh của phiên bị ngắt được tìm ra
    assert g["unknown_escrow"] == [] and mst(st2)["unknown_until"] == a_ts + fd.UNKNOWN_HOLD_SEC
    assert cli.sessions() == []                                                 # miner đó bị giữ, không mua tiếp


def test_agent_saves_direct_state_when_the_step_raises(monkeypatch):
    sent = {}
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, k, v: sent.update({k: v}) or True)
    monkeypatch.setattr(ac, "kv_get", lambda *a, **k: None)

    def dying(state, **kw):
        state[fd.KEY] = {"attempt": {"ts": NOW, "miner": MINER, "escrow": "1", "network": "testnet"}}
        kw["checkpoint"]()
        raise RuntimeError("boom")

    monkeypatch.setattr(fd, "run_step", dying)
    assert ac.direct_session_step({}, KEY, NOW) == "error"
    assert ac.load_state()[fd.KEY]["attempt"]["miner"] == MINER
    assert ac._kv_open(sent[ac.DIRECT_KV_KEY], KEY)["attempt"]["escrow"] == "1"  # checkpoint đẩy cả KV


# --- H4: CLI thoát lỗi KHÔNG kèm JSON = không rõ kết quả ----------------------------------------------------------------

@pytest.mark.parametrize("session", [(137, "", "Killed"), (1, "", "Segmentation fault"), (1, "", "")])
def test_non_json_failure_starts_orphan_discovery(session):
    st, alerts = {}, []
    r = step(st, CLI(session=session), alerts=alerts)
    g = st[fd.KEY]
    assert r["outcome"] == "unknown_outcome" and g["orphan_since"] == NOW
    assert len(g["unknown_escrow"]) == 1 and g["unknown_escrow"][0][3] == MINER
    assert mst(st)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC and alerts
    assert g["day"]["escrow"] == pytest.approx(0.05)                            # không trả lại phần giữ


def test_docker_that_never_started_the_container_is_a_clean_refusal():
    st = {}
    r = step(st, CLI(session=(125, "", "docker: Error response from daemon: Conflict.")))
    g = st[fd.KEY]
    assert r["outcome"] == "error" and "orphan_since" not in g and not g.get("unknown_escrow")
    assert g["day"]["escrow"] == 0.0


def test_unknown_option_without_json_is_still_unsupported():
    st = {}
    r = step(st, CLI(session=(1, "", "error: unknown option '--via'")))
    assert r["outcome"] == "unsupported" and "orphan_since" not in st[fd.KEY]
    assert st[fd.KEY]["day"]["escrow"] == 0.0


# --- H2: không nhặt lại kênh đã ghi sổ, không ghi sổ hai lần -----------------------------------------------------------

def _ch(i):
    import hashlib
    return "0x" + hashlib.sha256(f"ch-{i}".encode()).hexdigest()


def test_orphan_search_only_adopts_the_cut_sessions_channel():
    st = {}
    step(st, CLI(session=(None, "", "")))                                       # ngắt lúc NOW, miner MINER
    later = [{"channelId": _ch(i), "agent": ADDR, "miner": MINER, "openedAt": (NOW + 7 * 3600 + i * 300) * 1000}
             for i in range(60)]                                                 # phiên SAU đó (đã ghi sổ, rời `done`)
    other = [{"channelId": _ch(100), "agent": ADDR, "miner": OTHER, "openedAt": (NOW + 10) * 1000}]
    alerts = []
    step(st, CLI(), now=NOW + 12 * 3600, own_channels_fn=lambda a: later + other, alerts=alerts)
    def orphans():
        return [p["channel"] for p in st[fd.KEY].get("pending") or [] if "mồ côi" in str(p.get("error"))]

    assert orphans() == [] and len(st[fd.KEY]["unknown_escrow"]) == 1
    assert not any("tìm thấy kênh" in a for a in alerts)
    mine = [{"channelId": _ch(200), "agent": ADDR, "miner": MINER, "openedAt": (NOW + 15) * 1000}]
    step(st, CLI(), now=NOW + 12 * 3600 + 300, own_channels_fn=lambda a: later + other + mine)
    assert orphans() == [_ch(200)] and st[fd.KEY]["unknown_escrow"] == []


def test_legacy_three_field_hold_still_matches_near_its_run():
    st = {fd.KEY: {"orphan_since": NOW, "orphan_last": NOW, "unknown_escrow": [[NOW, "testnet", "0.05"]]}}
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "openedAt": (NOW + 600) * 1000},
            {"channelId": CH2, "agent": ADDR, "miner": MINER, "openedAt": (NOW + 6 * 3600) * 1000}]
    step(st, CLI(session=(0, json.dumps({"ok": True, "channel": "0x" + "99" * 32}), "")), now=NOW + 300,
         own_channels_fn=lambda a: rows)
    chans = [p["channel"] for p in st[fd.KEY]["pending"]]
    assert CH in chans and CH2 not in chans


def test_direct_dedupe_survives_heavy_gateway_traffic():
    assert tm.record_direct_spend("1", "m", CH)["outcome"] == "direct_settled"
    for j in range(tm.GATEWAY_REFS_KEEP + 50):                                  # biên nhận gateway xen giữa
        tm.record_gateway_spend("0.5", "inference-session gateway m", f"req-{j}", log=lambda m: None)
    assert tm.record_direct_spend("1", "m", CH)["outcome"] == "duplicate"
    assert tm.record_direct_spend("1", "m", "0x" + CH[2:].upper())["outcome"] == "duplicate"   # hoa/thường


def test_direct_dedupe_still_reads_hashes_written_by_older_ledgers():
    import hashlib
    old = hashlib.sha256(f"direct:{CH}".encode()).hexdigest()[:16]
    tm.save_ledger({"balances": {"FLOP": "5"}, "entries": [], "gateway_refs": [old]})
    assert tm.record_direct_spend("1", "m", CH)["outcome"] == "duplicate"


def test_direct_refs_fit_the_signed_kv_ledger(monkeypatch):
    for i in range(tm.DIRECT_REFS_KEEP + 20):
        tm.record_direct_spend("1", "inference-session direct some/model-name-14B", _ch(i), escrow="1.01",
                               log=lambda m: None)
    for j in range(tm.GATEWAY_REFS_KEEP + 20):
        tm.record_gateway_spend("0.5", "inference-session gateway some/model", f"req-{j}", log=lambda m: None)
    sent = {}
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, k, v: sent.update({k: v}) or True)
    ac.persist_ledger_to_kv(KEY, "did")
    raw = sent["token_ledger_testnet"]
    body = ac._kv_open(raw, KEY)
    assert len(raw) <= ac.KV_VALUE_MAX
    assert len(body["direct_refs"]) == tm.DIRECT_REFS_KEEP and len(body["gateway_refs"]) == tm.GATEWAY_REFS_KEEP


# --- H3: bản KV MỚI hơn thắng state.json cũ (lưu cache lỗi một lượt) ---------------------------------------------------

def _kv(monkeypatch):
    kv = {}
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, k, v: kv.update({k: v}) or True)
    monkeypatch.setattr(ac, "kv_get", lambda k: kv.get(k))
    return kv


def test_kv_persist_bumps_rev_only_when_the_content_changes(monkeypatch):
    kv = _kv(monkeypatch)
    st = {fd.KEY: {"day": {"day": "d", "escrow": 1.0}, "pending": []}}
    assert ac.direct_kv_persist(st, KEY) and st[fd.KEY]["rev"] == 1
    writes = dict(kv)
    assert ac.direct_kv_persist(st, KEY) and st[fd.KEY]["rev"] == 1 and kv == writes   # không đổi: không ghi lại
    st[fd.KEY]["day"] = {"day": "d", "escrow": 2.0}
    ac.direct_kv_persist(st, KEY)
    assert st[fd.KEY]["rev"] == 2 and ac._kv_open(kv[ac.DIRECT_KV_KEY], KEY)["rev"] == 2


def test_newer_kv_copy_beats_a_stale_state_json(monkeypatch):
    _kv(monkeypatch)
    newer = {fd.KEY: {"rev": 7, "day": {"day": "d", "escrow": 9.0}, "done": [fd._short(CH2)],
                      "pending": [{"channel": CH, "ts": NOW, "network": "testnet", "miner": MINER}],
                      "attempt": {"ts": NOW, "miner": MINER, "escrow": "1", "network": "testnet"}}}
    ac.direct_kv_persist(newer, KEY)                               # lượt N: KV ghi được (rev 8), cache thì lỗi
    gone = "0x" + "77" * 32
    stale = {fd.KEY: {"rev": 5, "day": {"day": "d", "escrow": 1.0},
                      "pending": [{"channel": CH2, "ts": NOW}, {"channel": gone, "ts": NOW}]}}   # cache lượt N-1
    assert ac.direct_kv_hydrate(stale, KEY)
    g = stale[fd.KEY]
    assert g["rev"] == 8 and g["day"]["escrow"] == 9.0 and g["attempt"]["miner"] == MINER
    assert [p["channel"] for p in g["pending"]] == [CH, gone]       # CH2 đã xong ở lượt N; `gone` KV không có -> giữ
    older = {fd.KEY: {"rev": 99, "day": {"day": "d", "escrow": 3.0}, "pending": []}}
    assert not ac.direct_kv_hydrate(older, KEY) and older[fd.KEY]["day"]["escrow"] == 3.0   # local mới hơn: giữ


def test_newer_gateway_inflight_blob_beats_the_local_one(monkeypatch):
    kv = _kv(monkeypatch)
    kv[ac.STATE_KV_KEY] = ac._kv_seal(KEY, {"gateway_inflight": {"at": NOW, "inflight": {"key": "new"}}},
                                         ac.STATE_KV_KEY)
    monkeypatch.setattr(ac.time, "time", lambda: NOW + 60)
    st = {"gateway_inflight": {"at": NOW - 300, "inflight": {"key": "old"}}}
    ac.hydrate_durable_from_kv(st, KEY)
    assert st["gateway_inflight"]["inflight"]["key"] == "new"
    st2 = {"gateway_inflight": {"at": NOW + 5, "inflight": {"key": "local"}}}
    ac.hydrate_durable_from_kv(st2, KEY)
    assert st2["gateway_inflight"]["inflight"]["key"] == "local"


def _gateway_seen(monkeypatch, state):
    import flop_gateway as gw
    seen = {}

    def fake_run(state, **kw):
        seen.update(json.loads(json.dumps(state.get(gw.KEY))))
        state[gw.KEY] = dict(state.get(gw.KEY) or {}, last_run=kw["now"])
        return {"outcome": "pace_wait", "calls": 0}

    monkeypatch.setattr(gw, "run_step", fake_run)
    monkeypatch.setenv("FLOP_GATEWAY_PROMPTS", "Q one|Q two")
    monkeypatch.setattr(ac, "build_market_context", lambda *a, **k: "")
    monkeypatch.setattr(ac, "_telegram_send", lambda m: True)
    ac.gateway_session_step(state, KEY, NOW)
    return seen


def test_gateway_step_takes_the_newer_durable_inflight_and_the_higher_day_count(monkeypatch):
    import flop_gateway as gw
    day = time.strftime("%Y-%m-%d", time.gmtime(NOW))
    prof = gw.profile_of("testnet")
    st = {gw.KEY: {"profile": prof, "last_run": NOW - 600, "inflight": {"key": "old", "ts": NOW - 600},
                   "day_spent": {"day": day, "spent": 5.0}},
          "gateway_inflight": {"at": NOW - 300, "profile": prof, "inflight": None,
                               "day_spent": {"day": day, "spent": 9.0}}}
    seen = _gateway_seen(monkeypatch, st)
    assert seen.get("inflight") is None and seen["day_spent"]["spent"] == 9.0   # lượt N đã đối soát + chi thêm
    st = {gw.KEY: {"profile": prof, "last_run": NOW - 600, "day_spent": {"day": day, "spent": 5.0}},
          "gateway_inflight": {"at": NOW - 300, "profile": prof, "inflight": {"key": "new", "ts": NOW - 300},
                               "day_spent": {"day": day, "spent": 2.0}}}
    seen = _gateway_seen(monkeypatch, st)
    assert seen["inflight"]["key"] == "new" and seen["day_spent"]["spent"] == 5.0   # trần ngày: số lớn hơn


# --- M1: offer quá đắt so với việc thật ------------------------------------------------------------------------------

def test_plan_refuses_an_offer_far_above_the_work():
    kw = dict(prompt="q" * 40, max_tokens=64, gn_per_token=2.0, cap_gfs=10.0, price=Decimal("0.003"),
              escrow_cap=Decimal(100), settle_target=300, margin=0.2)
    plan, why = fd.plan_session(min_escrow=Decimal(50), max_overpay=3.0, overpay_min=Decimal(1), **kw)
    assert plan is None and "quá đắt" in why
    assert fd.plan_session(min_escrow=Decimal(50), **kw)[0]["escrow"] == "50"            # tắt kiểm tra: như cũ
    assert fd.plan_session(min_escrow=Decimal("0.5"), max_overpay=3.0, overpay_min=Decimal(1), **kw)[0]  # dư < 1 FLOP


def test_overpriced_miner_is_skipped_with_one_alert(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")         # trần ngày 25 mặc định sẽ chặn trước (daily_cap)
    st, alerts, cli = {}, [], CLI()
    r = step(st, cli, offers=[offer(min_escrow=50 * 10 ** 18)], alerts=alerts)
    assert r["outcome"] == "no_offer" and "quá đắt" in r["reason"] and cli.sessions() == []
    assert mst(st)["wait_why"] == "offer overpriced" and sum("quá đắt" in a for a in alerts) == 1
    step(st, CLI(), offers=[offer(min_escrow=50 * 10 ** 18)], alerts=alerts, now=NOW + 2 * 3600)
    assert sum("quá đắt" in a for a in alerts) == 1                                   # không báo lặp
    step(st, CLI(), alerts=alerts, now=NOW + 4 * 3600)                                   # miner hạ giá
    assert "overpay_alerted" not in mst(st)


# --- M7: trần chung cả hai đường ---------------------------------------------------------------------------------------

def test_combined_room_stops_direct_purchases(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    cli = CLI()
    r = step({}, cli, spend_room=lambda: 0.07)                      # đủ 1 phiên 0.05, không đủ phiên thứ 2
    assert len(cli.sessions()) == 1 and "FLOP_MAX_SPEND_PER_DAY" in (r.get("reason") or "")
    cli = CLI()
    r = step({}, cli, spend_room=lambda: 0)
    assert r["outcome"] == "daily_cap" and cli.sessions() == []


def test_combined_spend_room_sums_both_paths(monkeypatch):
    import flop_gateway as gw
    day = time.strftime("%Y-%m-%d", time.gmtime(NOW))
    st = {gw.KEY: {"day_spent": {"day": day, "spent": 1000.0}}, fd.KEY: {"day": {"day": day, "escrow": 1400.0}}}
    assert ac.combined_spend_room(st, NOW) == pytest.approx(100.0)              # mặc định 2500
    monkeypatch.setenv("FLOP_MAX_SPEND_PER_DAY", "2000")
    assert ac.combined_spend_room(st, NOW) == 0.0
    assert ac.combined_spend_room(st, NOW + 86400) == 2000.0                     # sang ngày mới: đếm lại
    monkeypatch.setenv("FLOP_MAX_SPEND_PER_DAY", "0")
    assert ac.combined_spend_room(st, NOW) is None
    monkeypatch.setenv("FLOP_MAX_SPEND_PER_DAY", "nan")
    assert ac.combined_spend_room(st, NOW) == pytest.approx(100.0)               # rác -> mặc định, không tắt trần


def test_nan_direct_daily_cap_falls_back_to_the_default(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "nan")
    assert fd.config()[0]["per_day"] == fd.DEFAULT_MAX_PER_DAY


# --- M5: bản niêm phong KV gắn đích (ns/khoá) + giờ --------------------------------------------------------------------

def test_sealed_record_cannot_be_moved_to_another_key():
    raw = ac._kv_seal(KEY, {"rev": 1, "day": {"day": "d", "escrow": 0.0}}, ac.STATE_KV_KEY)
    assert ac._kv_open(raw, KEY, ac.STATE_KV_KEY)["rev"] == 1
    assert ac._kv_open(raw, KEY, ac.DIRECT_KV_KEY) is None                     # chép sang khoá khác: bỏ
    forged = json.loads(raw)
    forged["k"] = ac._kv_target(ac.DIRECT_KV_KEY)                               # sửa đích: chữ ký hỏng
    assert ac._kv_open(json.dumps(forged), KEY, ac.DIRECT_KV_KEY) is None
    assert ac._kv_seal_time(raw) is not None


def test_legacy_seals_are_accepted_only_until_the_cutoff(monkeypatch):
    raw = ac._kv_seal(KEY, {"x": 1})                                            # bản cũ: chỉ ký thân
    monkeypatch.setattr(ac.time, "time", lambda: ac.KV_LEGACY_SEAL_UNTIL - 60)
    assert ac._kv_open(raw, KEY, ac.STATE_KV_KEY) == {"x": 1}
    monkeypatch.setattr(ac.time, "time", lambda: ac.KV_LEGACY_SEAL_UNTIL + 60)
    assert ac._kv_open(raw, KEY, ac.STATE_KV_KEY) is None


def test_restoring_direct_state_from_an_old_kv_copy_alerts(monkeypatch):
    kv = _kv(monkeypatch)
    sent = []
    monkeypatch.setattr(ac, "_telegram_send", lambda m: sent.append(m) or True)
    monkeypatch.setattr(ac.time, "time", lambda: NOW)
    kv[ac.DIRECT_KV_KEY] = ac._kv_seal(KEY, {"rev": 3, "pending": []}, ac.DIRECT_KV_KEY)
    monkeypatch.setattr(ac.time, "time", lambda: NOW + ac.DIRECT_KV_STALE_SEC + 60)
    st = {}
    assert ac.direct_kv_hydrate(st, KEY) and st[fd.KEY]["rev"] == 3 and any("niêm phong" in m for m in sent)


# --- M2: phiên trả escrow mà không có câu trả lời ---------------------------------------------------------------------

def test_three_empty_sessions_in_a_row_hold_the_miner(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "4")
    empty = [(0, json.dumps({"ok": True, "channel": "0x" + f"{i:064x}", "reply": "", "completion_tokens": "0"}), "")
             for i in range(1, 5)]
    st, alerts, cli = {}, [], SeqCLI(empty)
    r = step(st, cli, alerts=alerts)
    assert len(cli.sessions()) == 3 and r["empty_sessions"] == 3                # dừng sau phiên rỗng thứ 3
    assert mst(st)["wait_why"] == "empty answers" and mst(st)["wait_until"] == NOW + fd.EMPTY_HOLD_SEC
    assert any("không trả lời" in a for a in alerts)
    assert all(p.get("empty") for p in st[fd.KEY]["pending"])


def test_a_real_answer_resets_the_empty_streak(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    seq = [(0, json.dumps({"ok": True, "channel": "0x" + f"{i:064x}", "reply": r, "completion_tokens": t}), "")
           for i, (r, t) in enumerate([("", "0"), ("", "0"), ("OK", "12")], 1)]
    st = {}
    step(st, SeqCLI(seq))
    assert "empty_streak" not in mst(st) and not mst(st).get("wait_until")


# --- M4: cô lập CLI nhận khoá ví ------------------------------------------------------------------------------------

def test_unpinned_image_override_is_refused(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_IMAGE", "ghcr.io/flop-labs/flop-core/cli:latest")
    cli = CLI()
    r = step({}, cli)
    assert r["outcome"] == "unconfigured" and "sha256" in r["reason"] and cli.calls == []


def test_pinned_image_override_is_used(monkeypatch):
    img = "ghcr.io/flop-labs/flop-core/cli:v9@sha256:" + "ab" * 32
    monkeypatch.setenv("FLOP_DIRECT_IMAGE", img)
    cli = CLI()
    step({}, cli)
    assert all(img in c["cmd"] for c in cli.calls) and cli.calls


def test_cli_command_never_uses_an_unpinned_image(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_IMAGE", "evil/cli:latest")
    cmd, _ = fd.cli_command("/tmp/w", [])
    assert cmd[-1] == fd.DEFAULT_IMAGE                                          # chốt thứ hai, ngoài config()


def test_container_uses_the_bridge_network_by_default(monkeypatch):
    cmd, _ = fd.cli_command("/tmp/w", [])
    assert cmd[cmd.index("--network") + 1] == "bridge"
    monkeypatch.setenv("FLOP_DIRECT_DOCKER_NETWORK", "host")
    cmd, _ = fd.cli_command("/tmp/w", [])
    assert cmd[cmd.index("--network") + 1] == "host"
    monkeypatch.setenv("FLOP_DIRECT_DOCKER_NETWORK", "macvlan")
    assert any("FLOP_DIRECT_DOCKER_NETWORK" in e for e in fd.config()[1])


def test_cli_process_does_not_inherit_the_agents_secrets(monkeypatch):
    for k in ("AGENT_PRIVATE_KEY", "FLOP_WALLET_SEED_HEX", "GEMINI_API_KEY", "TELEGRAM_BOT_TOKEN", "GITHUB_TOKEN"):
        monkeypatch.setenv(k, "secret-" + k)
    monkeypatch.setenv("PATH", "/usr/bin")
    seen = {}

    class P:
        returncode, stdout, stderr = 0, "{}", ""

    monkeypatch.setattr(fd.subprocess, "run", lambda cmd, env=None, **k: seen.update(env) or P())
    fd._run(["node", "cli.js"], {fd.PASSWORD_ENV: "pw"}, 5)
    assert seen.get("PATH") == "/usr/bin" and seen[fd.PASSWORD_ENV] == "pw"
    assert not [k for k, v in seen.items() if str(v).startswith("secret-")]


# --- L1: đề xoay cả khi phiên không rõ kết quả ---------------------------------------------------------------------

def test_prompt_rotates_after_an_unknown_outcome():
    st, cli = {}, CLI(session=(None, "", ""))
    step(st, cli, prompts=["Q-one", "Q-two"])
    for v in st[fd.KEY]["miners"].values():
        v["unknown_until"] = 0
    cli2 = CLI()
    step(st, cli2, prompts=["Q-one", "Q-two"], now=NOW + 300)
    sent = [c["cmd"][c["cmd"].index("--prompt") + 1] for c in cli.sessions() + cli2.sessions()]
    assert sent == ["Q-one", "Q-two"]                                       # trước: gửi lại "Q-one"


# --- L2: finalize kênh settle cưỡng bức cả khi mua trực tiếp đã tắt -------------------------------------------------

def test_force_settled_channel_is_finalized_even_when_direct_buying_is_off(monkeypatch):
    st = {}
    step(st, CLI(session=FORCED))
    monkeypatch.setenv("FLOP_DIRECT_ENABLED", "off")
    cli = FinCLI()
    r = step(st, cli, explorer={CH: STILL_OPEN}, now=NOW + fd.FINALIZE_AFTER_SEC + 1)
    assert r["outcome"] == "off" and len(cli.finalizes()) == 1 and cli.sessions() == []
    assert [p for p in st[fd.KEY]["pending"] if p["channel"] == CH][0]["fin_tx"].startswith("0xaa")


def test_force_settled_channel_is_finalized_even_with_a_config_error(monkeypatch):
    st = {}
    step(st, CLI(session=FORCED))
    monkeypatch.setenv("FLOP_DIRECT_VIA", "nonsense")
    cli = FinCLI()
    r = step(st, cli, explorer={CH: STILL_OPEN}, now=NOW + fd.FINALIZE_AFTER_SEC + 1)
    assert r["outcome"] == "unconfigured" and len(cli.finalizes()) == 1


# --- L3: phản hồi explorer thiếu trường không được ghi sổ ------------------------------------------------------------

@pytest.mark.parametrize("drop", ["agent", "observationHead"])
def test_paid_channel_missing_a_field_is_not_booked(drop):
    info = {k: v for k, v in paid().items() if k != drop}
    assert fd.classify_channel(info, ADDR)[0] == "open"
    assert fd.classify_channel(paid(), ADDR)[0] == "paid"


# --- L4: did:key trong danh sách chặn được đổi sang ví SS58 của nó ---------------------------------------------------

def test_did_entries_in_the_deny_list_block_that_dids_wallet(monkeypatch):
    sibling = Ed25519PrivateKey.from_private_bytes(bytes([42]) * 32)
    sibling_did = ac.did_of(sibling)
    sibling_wallet = fg.wallet_address(sibling)
    assert ac.did_key_ss58(sibling_did) == sibling_wallet
    monkeypatch.setenv("FLOP_DIRECT_MINER", sibling_wallet)
    cli = CLI()
    r = step({}, cli, offers=[offer(miner=sibling_wallet)], deny=ac.direct_deny_list([sibling_did]))
    assert r["outcome"] == "refused" and cli.calls == []
    assert ac.direct_deny_list(["did:key:zNOTVALID", " ", sibling_wallet]) == [sibling_wallet]


# --- L7: rail x402 kiểm số tiền đã khoá -------------------------------------------------------------------------------

def test_value_rail_lock_must_cover_the_deal_amount():
    import flop_rail_x402 as x
    st = {"funded": True, "withdrawn": False, "refunded": False, "hashlock": "0x" + "ab" * 32,
          "timelock_ms": 1788399477208, "payee": "0x" + "11" * 20, "amount": "1000"}
    args = (st, "0x" + "ab" * 32, 1788399477208, "0x" + "11" * 20)
    assert x.verify_lock_state(*args) and x.verify_lock_state(*args, min_amount="1000")
    assert not x.verify_lock_state(*args, min_amount="1001")
    assert not x.verify_lock_state(*args, min_amount="1.5")                      # không đọc được: đóng
    assert not x.verify_lock_state({**st, "amount": None}, *args[1:], min_amount="1")


# --- L8: preimage tclk mã hoá trong state.json -------------------------------------------------------------------------

def test_tclk_preimages_are_sealed_and_legacy_ones_migrated():
    import flop_tclk
    seal, open_ = ac._tclk_vault(KEY)
    stored = flop_tclk._store_preimage("0x" + "cd" * 32, seal)
    assert "preimage" not in stored and "cd" * 8 not in json.dumps(stored)
    assert flop_tclk._load_preimage(stored, open_) == "0x" + "cd" * 32
    assert flop_tclk._load_preimage(stored, ac._tclk_vault(Ed25519PrivateKey.generate())[1]) is None   # khoá khác
    st = {"tclk_secrets": {"c1": {"preimage": "0x" + "ef" * 32, "statement": "0x" + "00" * 32, "rails": ["paper"],
                                  "claimByMs": 10 ** 15, "refundAfterMs": 10 ** 15 + 1, "offer_id": "o",
                                  "payer_did": "did:key:zX"}}}
    flop_tclk.run_tclk_complete(lambda room: {"messages": []}, lambda ns, k: None, lambda room, t: True, None, st,
                                my_did="did:key:zMe", now_ms=10 ** 12, seal_fn=seal, open_fn=open_, log=lambda m: None)
    meta = st["tclk_secrets"]["c1"]
    assert "preimage" not in meta and open_(meta["preimage_enc"]) == "0x" + "ef" * 32


# --- mua trực tiếp TẮT + mất state.json: kênh chờ / phiên dở trên KV vẫn được đối soát ------------------------------

def _direct_off_env(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_ENABLED", "off")
    kv, gets = {}, []
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, k, v: kv.update({k: v}) or True)
    monkeypatch.setattr(ac, "kv_get", lambda k: gets.append(k) or kv.get(k))
    ran = []
    monkeypatch.setattr(fd, "run_step", lambda state, **kw: ran.append(json.loads(json.dumps(state.get(fd.KEY))))
                        or {"outcome": "off", "settled": 0})
    return kv, gets, ran


def test_direct_off_after_cache_loss_reconciles_pending_channels_from_kv(monkeypatch):
    kv, gets, ran = _direct_off_env(monkeypatch)
    kv[ac.DIRECT_KV_KEY] = ac._kv_seal(KEY, {"rev": 4, "pending": [{"channel": CH, "ts": NOW, "network": "testnet"}]},
                                       ac.DIRECT_KV_KEY)
    st = {}                                                                     # state.json vừa mất
    ac.direct_session_step(st, KEY, NOW)
    assert ran and ran[0]["pending"][0]["channel"] == CH


def test_direct_off_with_nothing_on_kv_checks_at_most_every_six_hours(monkeypatch):
    kv, gets, ran = _direct_off_env(monkeypatch)
    st = {}
    assert ac.direct_session_step(st, KEY, NOW) == "off" and gets == [ac.DIRECT_KV_KEY] and not ran
    assert fd.KEY not in st
    ac.direct_session_step(st, KEY, NOW + 300)
    assert gets == [ac.DIRECT_KV_KEY]                                           # chưa tới hạn đọc lại
    ac.direct_session_step(st, KEY, NOW + ac.DIRECT_KV_OFF_CHECK_SEC + 1)
    assert len(gets) == 2


def test_direct_off_still_recovers_an_unfinished_session_mark(monkeypatch):
    kv, gets, ran = _direct_off_env(monkeypatch)
    st = {fd.KEY: {"attempt": {"ts": NOW, "miner": MINER, "escrow": "1", "network": "testnet"}}}
    ac.direct_session_step(st, KEY, NOW)
    assert ran and ran[0]["attempt"]["miner"] == MINER                          # trước: trả "off", mốc bị bỏ quên


def test_direct_off_with_intact_cache_makes_no_kv_read(monkeypatch):
    kv, gets, ran = _direct_off_env(monkeypatch)
    st = {fd.KEY: {"pending": [], "day": {"day": "d", "escrow": 0.0}}}
    assert ac.direct_session_step(st, KEY, NOW) == "off" and gets == [] and not ran



def test_direct_off_does_not_repeat_a_stale_alert_for_finished_kv_state(monkeypatch):
    kv, gets, ran = _direct_off_env(monkeypatch)
    sent = []
    monkeypatch.setattr(ac, "_telegram_send", lambda m: sent.append(m) or True)
    monkeypatch.setattr(ac.time, "time", lambda: NOW)
    kv[ac.DIRECT_KV_KEY] = ac._kv_seal(KEY, {"rev": 9, "pending": [], "done": [fd._short(CH)]}, ac.DIRECT_KV_KEY)
    st = {}
    for i in range(4):                                                          # bản KV đã cũ, không còn việc dở
        t = NOW + 7 * 3600 + i * (ac.DIRECT_KV_OFF_CHECK_SEC + 1)
        monkeypatch.setattr(ac.time, "time", lambda t=t: t)
        assert ac.direct_session_step(st, KEY, t) == "off"
    assert len(gets) == 4 and sent == [] and not ran and fd.KEY not in st


def test_direct_off_alerts_once_when_a_stale_kv_copy_has_unfinished_work(monkeypatch):
    kv, gets, ran = _direct_off_env(monkeypatch)
    sent = []
    monkeypatch.setattr(ac, "_telegram_send", lambda m: sent.append(m) or True)
    monkeypatch.setattr(ac.time, "time", lambda: NOW)
    kv[ac.DIRECT_KV_KEY] = ac._kv_seal(KEY, {"rev": 2, "pending": [{"channel": CH, "ts": NOW, "network": "testnet"}]},
                                       ac.DIRECT_KV_KEY)
    t = NOW + 7 * 3600
    monkeypatch.setattr(ac.time, "time", lambda: t)
    st = {}
    ac.direct_session_step(st, KEY, t)
    assert ran and sum("niêm phong" in m for m in sent) == 1


# --- các chốt chặn tiền ở đường escrow CỐ ĐỊNH (FLOP_DIRECT_MAX_FLOP) — trước đây chưa có test chạy qua ----------------

def _two_ok():
    return SeqCLI([(0, json.dumps({"ok": True, "channel": "0x" + f"{i:064x}"}), "") for i in (1, 2, 3)])


def test_fixed_escrow_respects_the_daily_cap(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.05")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "0.08")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    st, cli = {}, _two_ok()
    r = step(st, cli)
    assert len(cli.sessions()) == 1 and st[fd.KEY]["day"]["escrow"] == pytest.approx(0.05)
    assert "trần" in (r.get("reason") or "")


def test_fixed_escrow_respects_the_combined_cap(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.05")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "2000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    st, cli = {}, _two_ok()
    r = step(st, cli, spend_room=lambda: 0.07)
    assert len(cli.sessions()) == 1 and "FLOP_MAX_SPEND_PER_DAY" in (r.get("reason") or "")


def test_clean_refusal_gives_the_escrow_back_to_this_runs_balance(monkeypatch):
    m2 = fg.ss58_encode(bytes([8]) * 32)
    monkeypatch.delenv("FLOP_DIRECT_MINER")
    monkeypatch.delenv("FLOP_DIRECT_ENDPOINT")
    monkeypatch.setenv("FLOP_DIRECT_MINERS", f"{MINER} https://a.example;{m2} https://b.example")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "0")
    refused = (1, "", json.dumps({"ok": False, "code": "MINER_BUSY", "message": "miner busy"}))
    ok = (0, json.dumps({"ok": True, "channel": CH}), "")
    cli = SeqCLI([refused, ok])
    offers = {MINER: [offer(miner=MINER)], m2: [offer(miner=m2)]}
    r = step({}, cli, balance_fn=lambda a: Decimal("0.06"), offers_fn=lambda mi, mh: offers[mi])
    assert len(cli.sessions()) == 2 and r["opened"] == 1          # không trả lại: còn 0.01 -> low_balance, 1 phiên


# --- kênh MẤT DẤU: ghi KV lỗi + cache cũ -> state lẫn KV quên kênh CLI đã báo id ------------------------------------

def _lost_state():
    """State cũ: biết phiên trước (last_attempt) với MINER, không biết kênh mở sau đó."""
    return {fd.KEY: {"last_attempt": NOW - 3600, "miners": {fd._mkey(MINER): {"sessions": 1}}}}


def _row(cid, miner=MINER, opened=NOW - 1800, status="PAID", agent=ADDR):
    return {"channelId": cid, "agent": agent, "miner": miner, "openedAt": opened * 1000, "paymentStatus": status,
            "escrow": str(5 * 10 ** 16)}


def test_lost_channel_opened_after_the_last_known_session_is_tracked_and_booked():
    st, alerts = _lost_state(), []
    step(st, CLI(), explorer={CH: paid()}, own_channels_fn=lambda a: [_row(CH)], alerts=alerts)
    led = tm.load_ledger()
    assert any(e.get("ref") == CH for e in led.get("entries", []))              # PAID -> ghi sổ đúng một lần
    assert any("mất dấu" in a or "state.json/KV cũ" in a for a in alerts)


def test_lost_channel_sweep_ignores_what_it_cannot_attribute():
    rows = [_row(CH, opened=NOW - 7200),                                        # trước phiên state biết: đã xử lý
            _row(CH2, miner=OTHER),                                             # miner chưa từng mua trực tiếp
            _row("0x" + "ef" * 32, status="REFUNDED"),                          # escrow đã về ví
            _row("0x" + "12" * 32, agent=OTHER)]                                # ví khác
    st = _lost_state()
    step(st, CLI(session=(1, "", json.dumps({"ok": False, "message": "insufficient balance"}))),
         own_channels_fn=lambda a: rows)
    assert [p for p in st[fd.KEY].get("pending") or [] if "mất dấu" in str(p.get("error"))] == []


def test_lost_channel_sweep_needs_a_known_previous_session():
    seen = []
    st = {fd.KEY: {"miners": {fd._mkey(MINER): {"sessions": 1}}}}             # không có last_attempt
    step(st, CLI(session=(1, "", json.dumps({"ok": False, "message": "insufficient balance"}))),
         own_channels_fn=lambda a: seen.append(a) or [_row(CH)])
    assert not any("mất dấu" in str(p.get("error")) for p in st[fd.KEY].get("pending") or [])


def test_done_channel_the_ledger_lost_is_booked_again():
    """Sổ token ghi KV lỗi rồi cache cũ tua sổ về trước lần ghi, còn trạng thái mua trực tiếp (KV khác) vẫn nói kênh đã
    xong -> kênh PAID không bao giờ vào sổ (fuzz seed 128). Sổ chưa có -> đưa lại vào chờ; sổ có rồi -> bỏ qua."""
    st, alerts = _lost_state(), []
    st[fd.KEY]["done"] = [fd._short(CH)]
    step(st, CLI(session=(1, "", json.dumps({"ok": False, "message": "insufficient balance"}))),
         explorer={CH: paid()}, own_channels_fn=lambda a: [_row(CH, opened=NOW - 7200)],
         booked_fn=lambda cid: tm.direct_booked(cid), alerts=alerts)
    assert sum(1 for e in tm.load_ledger().get("entries", []) if e.get("ref") == CH) == 1
    st2 = _lost_state()
    st2[fd.KEY]["done"] = [fd._short(CH)]
    step(st2, CLI(session=(1, "", json.dumps({"ok": False, "message": "insufficient balance"}))),
         explorer={CH: paid()}, own_channels_fn=lambda a: [_row(CH, opened=NOW - 7200)],
         booked_fn=lambda cid: tm.direct_booked(cid))
    assert sum(1 for e in tm.load_ledger().get("entries", []) if e.get("ref") == CH) == 1   # không ghi lần hai


def test_agent_ignores_a_non_live_explorer_balance(monkeypatch):
    # FLOPScan trả "balance":"0","liveBalance":false khi chỉ có số trong cache: KHÔNG được đọc thành ví rỗng (low_balance).
    monkeypatch.setenv("FLOP_GATEWAY_PROMPTS", "Explain optimistic versus pessimistic locking in distributed databases.")
    monkeypatch.setenv("FLOP_DIRECT_VIA", "force")
    monkeypatch.setenv("FLOP_DIRECT_ALLOW_FORCE", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.005")
    cli = CLI()
    monkeypatch.setattr(fd, "_run", cli)

    class _R:
        status_code = 200
        text = ""

        def __init__(self, data):
            self._d = data

        def json(self):
            return self._d

        def raise_for_status(self):
            return None

    def get(url, **k):
        if "/api/accounts/" in url:
            return _R({"balance": "0", "nonce": 0, "liveBalance": False})
        return _R({})

    monkeypatch.setattr(ac.requests, "get", get)
    monkeypatch.setattr(ac, "kv_set", lambda *a, **k: True)
    monkeypatch.setattr(ac, "_telegram_send", lambda m: True)
    assert ac.direct_session_step({}, KEY, NOW) == "opened"


# --- khoản giữ "không rõ kết quả" gỡ sớm theo nonce ví (testnet 27/11) ---------------------------------------------

_UNKNOWN = (1, "", json.dumps({"ok": False, "code": "SUBMISSION_UNKNOWN",
                               "message": "open submission outcome unknown; retain the original intent and reconcile "
                                          "before retrying"}))


def _force(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_VIA", "force")
    monkeypatch.setenv("FLOP_DIRECT_ALLOW_FORCE", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.5")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "9")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")


def test_outcome_unknown_stops_the_run_and_holds_only_that_miner(monkeypatch, three_miners):
    _force(monkeypatch)
    first = fd.config()[0]["miners"][0]["miner"]
    cli, st = MultiCLI(by_miner={first: _UNKNOWN}), {}
    r = step(st, cli, nonce_fn=lambda a: 4)
    assert r["outcome"] == "unknown_outcome" and cli.miners() == [first]     # không thử miner kế: lỗi RPC/chain chung
    h = mst(st, first)
    assert h["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC and h["unknown_nonce"] == 4
    assert h["unknown_escrow"] == "0.5" and st[fd.KEY]["day"]["escrow"] == 0.5
    others = [k for k in st[fd.KEY].get("miners", {}) if k != fd._mkey(first)]
    assert all(not st[fd.KEY]["miners"][k].get("unknown_until") for k in others)


def test_unchanged_nonce_releases_the_hold_and_the_day_escrow(monkeypatch, three_miners):
    _force(monkeypatch)
    first = fd.config()[0]["miners"][0]["miner"]
    st = {}
    step(st, MultiCLI(by_miner={first: _UNKNOWN}), nonce_fn=lambda a: 4)
    assert st[fd.KEY]["unknown_escrow"]
    cli = MultiCLI()                                       # chưa đủ NONCE_RELEASE_SEC: vẫn giữ miner đó
    step(st, cli, nonce_fn=lambda a: 4, now=NOW + 300)
    assert first not in cli.miners() and mst(st, first).get("unknown_until")
    logs = []
    cli = MultiCLI()
    before = st[fd.KEY]["day"]["escrow"]
    r = fd.run_step(st, agent_key=KEY, now=NOW + fd.NONCE_RELEASE_SEC + 10, prompt="What is 2+2?", network="testnet",
                    fetch_channel=lambda cid: None, runner=cli, alert=lambda m: None, log=logs.append,
                    nonce_fn=lambda a: 4)
    assert not mst(st, first).get("unknown_until") and "unknown_nonce" not in mst(st, first)
    assert not any(len(h) >= 4 and fd._mkey(h[3]) == fd._mkey(first) for h in st[fd.KEY].get("unknown_escrow") or [])
    assert any("gỡ khoản giữ" in x for x in logs) and r["opened"] >= 1
    assert first in cli.miners()
    # trần ngày: 0.5 của phiên không gửi được đã trả lại, cộng phần của các phiên mới mở
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(before - 0.5 + 0.5 * r["opened"])


@pytest.mark.parametrize("later", [5, None])
def test_advanced_or_unreadable_nonce_keeps_the_hold(monkeypatch, three_miners, later):
    _force(monkeypatch)
    first = fd.config()[0]["miners"][0]["miner"]
    st = {}
    step(st, MultiCLI(by_miner={first: _UNKNOWN}), nonce_fn=lambda a: 4)
    cli = MultiCLI()
    step(st, cli, nonce_fn=lambda a: later, now=NOW + fd.NONCE_RELEASE_SEC + 10)
    assert first not in cli.miners() and mst(st, first)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC
    assert st[fd.KEY]["unknown_escrow"]


def test_no_nonce_reader_keeps_the_old_six_hour_hold(monkeypatch, three_miners):
    _force(monkeypatch)
    first = fd.config()[0]["miners"][0]["miner"]
    st = {}
    step(st, MultiCLI(by_miner={first: _UNKNOWN}))
    assert "unknown_nonce" not in mst(st, first)
    cli = MultiCLI()
    step(st, cli, now=NOW + fd.NONCE_RELEASE_SEC + 10)
    assert first not in cli.miners()


def test_an_interrupted_attempt_is_released_by_nonce_too(monkeypatch):
    _force(monkeypatch)
    st = {fd.KEY: {"attempt": {"ts": NOW, "network": "testnet", "miner": MINER, "escrow": "0.5", "nonce": 7},
                   "day": {"day": __import__("time").strftime("%Y-%m-%d", __import__("time").gmtime(NOW)),
                           "escrow": 0.5}}}
    cli = MultiCLI()
    step(st, cli, nonce_fn=lambda a: 7, now=NOW + 60)       # lượt sau ngay: giữ (chưa đủ thời gian)
    assert MINER not in cli.miners() and mst(st)["unknown_nonce"] == 7
    cli = MultiCLI()
    step(st, cli, nonce_fn=lambda a: 7, now=NOW + fd.NONCE_RELEASE_SEC + 5)
    assert cli.miners() and set(cli.miners()) == {MINER} and not mst(st).get("unknown_until")


def test_hold_nonce_survives_the_kv_backup():
    g = {"miners": {"k": {"unknown_until": 9, "unknown_nonce": 4, "unknown_since": 1, "unknown_escrow": "0.5",
                          "unknown_day": "2026-11-27"}}}
    assert fd.durable_view(g)["miners"]["k"]["unknown_nonce"] == 4


# --- FLOP_DIRECT_FORGET: operator bỏ kênh lỗi "ma" (explorer 404) --------------------------------------------------

def _ghost_state(day_escrow=1.02):
    import time as _t
    ts = NOW - 2700
    ghost = "0x60fbb0a36138ef4e5dfd7e8bd538316981bfdbdea706a9f16f3a51b03d8586c9"
    return ghost, {fd.KEY: {
        "day": {"day": _t.strftime("%Y-%m-%d", _t.gmtime(NOW)), "escrow": day_escrow},
        "miners": {fd._mkey(MINER): {"unknown_until": ts + fd.UNKNOWN_HOLD_SEC, "cap": 50.0}},
        "pending": [{"channel": ghost, "ts": ts, "network": "testnet", "miner": MINER, "max_flop": "0.5",
                     "error": "open submission outcome unknown; retain the original intent "}],
        "unknown_escrow": [[ts, "testnet", "0.5", MINER, ts - 60, ts + 840]], "orphan_since": ts, "orphan_last": ts}}


def test_forget_drops_a_ghost_channel_and_unblocks_its_miner(monkeypatch):
    ghost, st = _ghost_state()
    monkeypatch.setenv("FLOP_DIRECT_FORGET", ghost[:14] + ", 0xzz")
    cli = MultiCLI()
    r = step(st, cli, explorer={})                      # explorer: kênh không có (404 -> None)
    assert not any(p.get("channel") == ghost for p in st[fd.KEY]["pending"])
    assert MINER in cli.miners() and r.get("forgotten")
    assert not st[fd.KEY].get("unknown_escrow")
    assert st[fd.KEY]["day"]["escrow"] == pytest.approx(1.02 - 0.5 + 0.01 * r["opened"], abs=0.05)


def test_forget_keeps_a_channel_the_explorer_knows(monkeypatch):
    ghost, st = _ghost_state()
    monkeypatch.setenv("FLOP_DIRECT_FORGET", ghost)
    info = {"agent": ADDR, "status": "open", "paymentStatus": "LOCKED", "observationHead": "finalized"}
    cli = MultiCLI()
    step(st, cli, explorer={ghost: info})
    assert any(p.get("channel") == ghost for p in st[fd.KEY]["pending"]) and MINER not in cli.miners()


def test_forget_ignores_short_prefixes_and_healthy_channels(monkeypatch):
    ghost, st = _ghost_state()
    monkeypatch.setenv("FLOP_DIRECT_FORGET", "0x60fb")          # < 12 hex: bỏ qua
    cli = MultiCLI()
    step(st, cli, explorer={})
    assert any(p.get("channel") == ghost for p in st[fd.KEY]["pending"]) and MINER not in cli.miners()


# --- force-open hết hạn: explorer 404 nhưng ví đã expireForceOpen -------------------------------

def _expire_tx(cid, method="expireForceOpen", success=True, section="computeChannel"):
    return {"method": method, "section": section, "sender": ADDR, "params": [cid], "success": success}


def test_refunded_channel_ids_only_successful_own_refund_calls():
    txs = [_expire_tx(CH), _expire_tx(CH2, success=False), _expire_tx("0x" + "ee" * 32, method="forceOpen"),
           _expire_tx("0x" + "ff" * 32, method="timeout"), _expire_tx("0x12", method="timeout"),
           _expire_tx("0x" + "11" * 32, section="balances"), "junk", {"method": "timeout", "success": True}]
    assert fd.refunded_channel_ids(txs) == {CH, "0x" + "ff" * 32}
    assert fd.refunded_channel_ids(None) == set()


def _failed_ack(st, logs=None):
    err = json.dumps({"ok": False, "message": "miner acknowledgement timed out", "channel": CH2})
    step(st, CLI(session=(1, "", err)), log=(logs.append if logs is not None else (lambda m: None)))
    st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_until"] = 0        # bỏ nghỉ 1 giờ: chỉ xét chặn do kênh lỗi
    return st


def test_expired_force_open_frees_the_miner_next_run():
    logs = []
    st = _failed_ack({}, logs)
    assert any("thất bại" in m and "acknowledgement" in m and CH2[:12] in m.lower() for m in logs)
    held = st[fd.KEY]["day"]["escrow"]
    assert held > 0
    cli = CLI()
    r = step(st, cli, now=NOW + 900, own_txs_fn=lambda a: [_expire_tx(CH2)])
    assert r["opened"] == 1 and len(cli.sessions()) == 1          # miner được dùng lại ngay, không chờ 48 giờ
    assert not any(p.get("error") for p in st[fd.KEY]["pending"])
    assert st[fd.KEY]["stats"]["refunded"] == 1


def test_errored_channel_without_refund_tx_still_blocks():
    st = _failed_ack({})
    cli = CLI()
    r = step(st, cli, now=NOW + 900, own_txs_fn=lambda a: [_expire_tx(CH2, success=False)])
    assert r["outcome"] == "pending" and cli.sessions() == []


def test_wallet_tx_read_error_keeps_the_block():
    st = _failed_ack({})

    def boom(a):
        raise RuntimeError("explorer down")
    cli = CLI()
    r = step(st, cli, now=NOW + 900, own_txs_fn=boom)
    assert r["outcome"] == "pending" and cli.sessions() == []


# --- sức khoẻ miner (FLOP_DIRECT_HEALTH) -----------------------------------------------------------

def _hch(ago, status="PAID"):
    return {"openedAt": (NOW - ago) * 1000, "paymentStatus": status, "agent": OTHER}


def test_miner_health_labels():
    assert fd.miner_health([], NOW) == ("new", 0, None)
    assert fd.miner_health([_hch(600), _hch(900), _hch(1200, "REFUNDED")], NOW) == ("ok", 2, NOW - 600)
    old = fd.HEALTH_STALE_SEC + 60
    assert fd.miner_health([_hch(300, "LOCKED"), _hch(old)], NOW) == ("stale", 0, NOW - old)
    assert fd.miner_health([_hch(300, "REFUNDED")], NOW)[0] == "stale"
    assert fd.miner_health(["junk", {"openedAt": "x"}], NOW)[0] == "new"


def _health_fn(table):
    return lambda miner: table.get(miner, [])


def test_paying_miner_is_tried_first(monkeypatch, three_miners):
    stale = [_hch(fd.HEALTH_STALE_SEC + 600)]
    table = {MINER: stale, M2: [_hch(200, "REFUNDED"), _hch(900)], M3: [_hch(300), _hch(700), _hch(800)]}
    cli = MultiCLI()
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    assert r["opened"] == 1 and cli.miners() == [M3]


def test_most_recently_paying_miner_beats_a_busier_one_that_just_stopped(monkeypatch, three_miners):
    # M2: nhiều PAID nhưng PAID cuối đã 2 giờ trước (vừa hỏng); M3: ít PAID nhưng vừa trả 5 phút trước.
    busy_dead = [_hch(fd.HEALTH_LOCKED_SEC + 600, "LOCKED")] + [_hch(7200 + 60 * i) for i in range(20)]
    table = {MINER: [_hch(fd.HEALTH_STALE_SEC + 600)], M2: busy_dead, M3: [_hch(300), _hch(900)]}
    cli = MultiCLI()
    step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    assert cli.miners() == [M3]


def test_stale_miner_is_probed_at_most_every_probe_window(monkeypatch):
    table = {MINER: [_hch(fd.HEALTH_STALE_SEC + 600)]}
    logs, st = [], {}
    cli = CLI()
    step(st, cli, miner_channels_fn=_health_fn(table), log=logs.append)
    assert len(cli.sessions()) == 1 and any("thăm dò" in m for m in logs)       # thăm dò một lần
    cli2 = CLI()
    r = step(st, cli2, now=NOW + 1800, miner_channels_fn=_health_fn(table))
    assert r["outcome"] == "stale" and cli2.sessions() == []
    cli3 = CLI()
    step(st, cli3, now=NOW + fd.STALE_PROBE_SEC + 60, miner_channels_fn=_health_fn(table))
    assert len(cli3.sessions()) == 1


def test_new_miner_without_history_is_not_skipped():
    cli = CLI()
    assert step({}, cli, miner_channels_fn=lambda m: [])["opened"] == 1


def test_health_read_error_or_off_keeps_old_behaviour(monkeypatch):
    def boom(m):
        raise RuntimeError("explorer down")
    cli = CLI()
    assert step({}, cli, miner_channels_fn=boom)["opened"] == 1
    monkeypatch.setenv("FLOP_DIRECT_HEALTH", "off")
    cli2 = CLI()
    assert step({}, cli2, miner_channels_fn=_health_fn({MINER: [_hch(fd.HEALTH_STALE_SEC + 600)]}))["opened"] == 1


def test_repeated_failures_back_off_exponentially():
    err = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "no answer"}))
    st, t = {}, NOW
    waits = []
    for _ in range(5):
        step(st, CLI(session=err), now=t)
        w = mst(st)["wait_until"] - t
        waits.append(w)
        t += w + 1
    assert waits == [3600, 7200, 14400, 28800, 28800]
    step(st, CLI(), now=t)                                                    # thành công -> hết chuỗi lỗi
    assert "fail_streak" not in mst(st)


def test_stale_probe_is_not_spent_when_the_run_stops_before_the_session():
    table = {MINER: [_hch(fd.HEALTH_STALE_SEC + 600)]}
    st, cli = {}, CLI()
    r = step(st, cli, miner_channels_fn=_health_fn(table), rpc_ready_fn=lambda: "RPC lệch 3000s")
    assert r["outcome"] == "rpc_down" and cli.sessions() == []
    assert "probe_at" not in mst(st)                                           # chưa thăm dò thật
    cli2 = CLI()
    step(st, cli2, now=NOW + fd.RPC_BACKOFF_SEC + 60, miner_channels_fn=_health_fn(table))
    assert len(cli2.sessions()) == 1 and mst(st)["probe_at"] == NOW + fd.RPC_BACKOFF_SEC + 60


# --- lấy lại escrow kênh kẹt (flop_recover.mjs) ------------------------------------------------------------------

class RecoverCLI(CLI):
    """CLI giả + script lấy lại escrow: lệnh có `--entrypoint node` trả các dòng JSON trong `recover`."""

    def __init__(self, recover=None, **kw):
        super().__init__(**kw)
        self.recover = recover or {}
        self.recover_calls = []

    def __call__(self, cmd, env, timeout):
        if "--entrypoint" in cmd:
            self.recover_calls.append({"cmd": list(cmd), "env": dict(env)})
            ids = env.get("FLOP_RECOVER_CHANNELS", "").split(",")
            lines = [json.dumps({"channel": c, **self.recover[c]}) for c in ids if c in self.recover]
            return 0, "\n".join(lines + [json.dumps({"done": True})]), ""
        return super().__call__(cmd, env, timeout)


def _locked(agent=ADDR):
    return {"agent": agent, "status": "open", "paymentStatus": "LOCKED", "observationHead": "finalized"}


def _settle_unknown(st):
    err = json.dumps({"ok": False, "message": "cooperative settlement outcome unknown; inspect finalized history",
                      "channel": CH2})
    step(st, CLI(session=(1, "", err)))
    assert mst(st)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC and st[fd.KEY]["pending"][0]["error"]
    return st


def test_recover_command_runs_node_in_the_pinned_image_without_secrets_on_argv():
    cli = RecoverCLI(recover={CH: {"state": "open", "action": "timeout", "ok": True, "tx": "0xt1", "refunded": "1"}})
    st = _settle_unknown({})
    st[fd.KEY]["pending"][0]["channel"] = CH
    st[fd.KEY]["pending"][0]["ts"] = NOW
    step(st, cli, explorer={CH: _locked()}, now=NOW + fd.RECOVER_AFTER_SEC + 60)
    c = cli.recover_calls[0]
    assert c["cmd"][:2] == ["docker", "run"] and "-w" in c["cmd"] and c["cmd"][c["cmd"].index("-w") + 1] == "/app"
    assert c["cmd"][c["cmd"].index("--entrypoint") + 1] == "node" and fd.DEFAULT_IMAGE in c["cmd"]
    secret = c["env"]["FLOP_RECOVER_SECRET"]
    assert secret.startswith("0x") and len(secret) == 66 and not any(secret in a for a in c["cmd"])
    assert c["env"]["FLOP_RECOVER_RPC"] == "wss://testnet.flop.network" and c["env"]["FLOP_RECOVER_ADDR"] == ADDR
    assert c["env"]["FLOP_RECOVER_CHANNELS"] == CH and "--input-type=module" in c["cmd"]
    assert st[fd.KEY]["pending"][0]["rec_tx"] == "0xt1"


def test_stuck_channel_is_timed_out_then_refund_frees_the_miner():
    st = _settle_unknown({})
    early = RecoverCLI()
    step(st, early, explorer={CH2: _locked()}, now=NOW + 300)
    assert early.recover_calls == []                                            # chưa tới RECOVER_AFTER_SEC
    cli = RecoverCLI(recover={CH2: {"state": "open", "action": "timeout", "ok": True, "tx": "0xt1", "refunded": "1"}})
    t1 = NOW + fd.RECOVER_AFTER_SEC + 60
    r = step(st, cli, explorer={CH2: _locked()}, now=t1)
    assert len(cli.recover_calls) == 1 and r["outcome"] == "hold_unknown"
    again = RecoverCLI()
    step(st, again, explorer={CH2: _locked()}, now=t1 + fd.RECOVER_RETRY_SEC + 60)
    assert again.recover_calls == []                                            # đã gửi tx: không gửi lại
    refunded = {**_locked(), "status": "timedout", "paymentStatus": "REFUNDED"}
    cli2 = CLI()
    step(st, cli2, explorer={CH2: refunded}, now=t1 + 600)
    assert "unknown_until" not in mst(st) and len(cli2.sessions()) == 1         # hết giữ 6 giờ: miner dùng lại ngay
    assert st[fd.KEY]["stats"]["refunded"] == 1


def test_not_yet_due_on_chain_is_retried_later_without_counting_a_try():
    st = _settle_unknown({})
    cli = RecoverCLI(recover={CH2: {"state": "open", "action": "wait", "deadline": "999"}})
    t1 = NOW + fd.RECOVER_AFTER_SEC + 60
    step(st, cli, explorer={CH2: _locked()}, now=t1)
    p = st[fd.KEY]["pending"][0]
    assert len(cli.recover_calls) == 1 and p["rec_at"] == t1 and not p.get("rec_tries")
    cli2 = RecoverCLI(recover={CH2: {"state": "open", "action": "wait"}})
    step(st, cli2, explorer={CH2: _locked()}, now=t1 + 300)
    assert cli2.recover_calls == []                                             # cách nhau RECOVER_RETRY_SEC


def test_recover_failures_alert_after_max_tries():
    st = _settle_unknown({})
    t, alerts = NOW + fd.RECOVER_AFTER_SEC + 60, []
    for _ in range(fd.RECOVER_MAX_TRIES + 1):
        cli = RecoverCLI(recover={CH2: {"state": "open", "action": "timeout", "ok": False, "error": "boom"}})
        step(st, cli, explorer={CH2: _locked()}, now=t, alerts=alerts)
        t += fd.RECOVER_RETRY_SEC + 60
    assert st[fd.KEY]["pending"][0]["rec_tries"] == fd.RECOVER_MAX_TRIES
    assert sum("lấy lại escrow" in a for a in alerts) == 1


def test_recover_waits_for_a_fresh_rpc_and_skips_local_cli(monkeypatch):
    st = _settle_unknown({})
    cli = RecoverCLI(recover={CH2: {"state": "open", "action": "timeout", "ok": True, "tx": "0xt"}})
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    step(st, cli, explorer={CH2: _locked()}, now=NOW + fd.RECOVER_AFTER_SEC + 60, rpc_ready_fn=lambda: "lệch 40s")
    assert cli.recover_calls == []
    monkeypatch.setenv("FLOP_DIRECT_CLI", "node /x/cli.js")
    logs = []
    assert fd.recover_channels([CH2], wkey=None, addr=ADDR, network="testnet", runner=cli, log=logs.append) == {}
    assert cli.recover_calls == [] and logs


def test_an_approved_refund_waits_out_a_slightly_late_block(monkeypatch):
    """31/12: block chốt lệch 18 s, chưa tới 2 s quá ngưỡng, mà bỏ luôn việc lấy cọc của lượt."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    late = "block finalized của RPC lệch 18s so với giờ máy (SDK chỉ ký khi <= 16s)"
    for only, sent in ((CH2, 1), ("", 0)):
        monkeypatch.delenv("FLOP_DIRECT_RECOVER", raising=False)
        monkeypatch.setenv("FLOP_DIRECT_RECOVER_ONLY", only)
        st, whys = _settle_unknown({}), [late, late]
        cli = RecoverCLI(recover={CH2: {"state": "open", "action": "timeout", "ok": True, "tx": "0xt"}})
        step(st, cli, explorer={CH2: _locked()}, now=NOW + fd.RECOVER_AFTER_SEC + 60,
             rpc_ready_fn=lambda: whys.pop(0) if whys else "")
        assert len(cli.recover_calls) == sent, only


def test_recover_script_is_shipped_and_only_calls_refund_extrinsics():
    src = open(fd.RECOVER_SCRIPT, encoding="utf-8").read()
    assert "client.timeout(id)" in src and "client.expireForceOpen(id)" in src
    assert "secret is not the agent wallet" in src and '"foreign"' in src
    for bad in ("forceSettle", "openChannel", "transfer", "settle(", "finalize("):
        assert bad not in src


def test_legacy_errored_channel_without_hold_mark_still_releases_its_session_hold():
    st = _settle_unknown({})
    st[fd.KEY]["pending"][0].pop("hold")                                        # bản ghi trước bản sửa
    refunded = {**_locked(), "status": "timedout", "paymentStatus": "REFUNDED"}
    cli = CLI()
    step(st, cli, explorer={CH2: refunded}, now=NOW + 900)
    assert "unknown_until" not in mst(st) and len(cli.sessions()) == 1


# --- che seed trong log GitHub Actions ------------------------------------------------------------------------

def test_seed_variants_cover_every_case_and_prefix():
    h = "ab" * 31 + "Cd"
    v = fd.seed_variants(h)
    for x in (h, h.lower(), h.upper(), "0x" + h.lower(), "0x" + h.upper(), "0X" + h.lower()):
        assert x in v
    assert set(fd.seed_variants("0X" + h.upper())) >= {h.lower(), h.upper(), "0x" + h.lower()}  # mọi cách viết
    assert fd.seed_variants("") == [] and fd.seed_variants("not-hex-secret") == ["not-hex-secret"]


def test_actions_mask_prints_only_inside_github_actions(monkeypatch, capsys):
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    fd.actions_mask("supersecretvalue")
    assert capsys.readouterr().out == ""                                          # cục bộ: in ra là lộ
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    fd.actions_mask("supersecretvalue", "", "short", "two" + chr(10) + "lines-secret")
    assert capsys.readouterr().out.splitlines() == ["::add-mask::supersecretvalue"]


def test_main_masks_seed_variants_before_anything_else(monkeypatch, capsys):
    import agent_cron as ac
    seed = "0F" * 32
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("AGENT_PRIVATE_KEY", seed)
    monkeypatch.setenv("FLOP_WALLET_SEED_HEX", "")
    ac.mask_seed_secrets()
    masked = {l.split("::add-mask::", 1)[1] for l in capsys.readouterr().out.splitlines()}
    assert {"0x" + seed.lower(), seed.lower(), seed, "0x" + seed} <= masked
    src = open(ac.__file__, encoding="utf-8").read()
    body = src[src.index("def main():"):]
    assert body.index("mask_seed_secrets()") < body.index("print(")


def test_keystore_password_is_masked(monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    cli = CLI()
    step({}, cli)
    pw = cli.calls[0]["env"][fd.PASSWORD_ENV]
    assert f"::add-mask::{pw}" in capsys.readouterr().out


def test_miner_with_recent_failures_counts_as_degraded():
    # Còn PAID trong 3 giờ nhưng 3 kênh có kết cục gần nhất đều hỏng (hoàn tiền / khoá quá lâu) -> chỉ thăm dò.
    rows = [_hch(fd.HEALTH_LOCKED_SEC + 60, "LOCKED"), _hch(2000, "REFUNDED"), _hch(2400, "REFUNDED"),
            _hch(3000), _hch(3600)]
    assert fd.miner_health(rows, NOW)[0] == "stale"
    # Kênh còn khoá nhưng mới mở (chưa quá HEALTH_LOCKED_SEC) chưa tính là hỏng.
    fresh = [_hch(300, "LOCKED"), _hch(2000, "REFUNDED"), _hch(2400, "REFUNDED"), _hch(3000)]
    assert fd.miner_health(fresh, NOW)[0] == "ok"
    # Có một kênh PAID mới nhất -> hồi lại ngay.
    back = [_hch(100)] + rows
    assert fd.miner_health(back, NOW)[0] == "ok"


def test_fresh_paying_miners_take_turns_and_beat_older_ones(monkeypatch, three_miners):
    # M2 và M3: kết cục gần nhất là PAID -> lần lượt; MINER còn "ok" nhưng kênh gần nhất bị hoàn tiền -> xếp sau.
    table = {MINER: [_hch(600, "REFUNDED"), _hch(4000)], M2: [_hch(120)], M3: [_hch(300)]}
    st, used = {}, []
    for k in range(4):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), now=NOW + 600 * k)
        used += cli.miners()
    assert set(used[:2]) == {M2, M3} and used[2:] == used[:2] and MINER not in used
    assert mst(st, M2)["last_used"] and mst(st, M3)["last_used"]


def test_paced_run_stops_before_reading_miner_health(monkeypatch, three_miners):
    # Đã cam kết đủ phần được phép tới giờ này -> dừng "paced"/"daily_cap" mà KHÔNG đọc explorer cho từng miner.
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", "1")
    seen = []
    day = __import__("time").strftime("%Y-%m-%d", __import__("time").gmtime(NOW))
    st = {fd.KEY: {"day": {"day": day, "escrow": 1.0}}}
    cli = MultiCLI()
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=lambda m: seen.append(m) or [])
    assert r["outcome"] in ("paced", "daily_cap") and seen == [] and cli.sessions() == []


def test_quiet_but_healthy_miners_join_the_rotation(monkeypatch, three_miners):
    # Cả ba: PAID cuối 2 giờ trước, không lỗi nào sau đó (ít khách, không hỏng) -> đều được luân phiên.
    table = {MINER: [_hch(7000)], M2: [_hch(7100)], M3: [_hch(7200)]}
    st, used = {}, []
    for k in range(3):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), now=NOW + 600 * k)
        used += cli.miners()
    assert sorted(used) == sorted([MINER, M2, M3])


def test_own_failure_streak_takes_a_miner_out_of_the_rotation(monkeypatch, three_miners):
    table = {MINER: [_hch(7000)], M2: [_hch(100)], M3: [_hch(200)]}
    st = {fd.KEY: {"miners": {fd._mkey(M2): {"fail_streak": 1}}}}
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    assert cli.miners() and cli.miners()[0] != M2


def _hce(ago, status="PAID", escrow=2.0):
    return dict(_hch(ago, status), escrow=str(int(escrow * 10 ** 18)))


def test_miner_paid_rate_counts_outcomes_in_window_and_escrow_band():
    rows = [_hce(600), _hce(900), _hce(1200, "REFUNDED"), _hce(fd.HEALTH_LOCKED_SEC + 60, "LOCKED"),
            _hce(300, "LOCKED"),                                   # còn mới: chưa có kết cục
            _hce(fd.HEALTH_RATE_SEC + 60)]                         # ngoài cửa sổ
    assert fd.miner_paid_rate(rows, NOW) == (2, 4)
    assert fd.miner_paid_rate(rows, NOW, 2.0) == (2, 4)
    # Miner đặt escrow tối thiểu: trả đều kênh 3.5 nhưng hỏng mọi kênh <= 2.0 của ví.
    big = [_hce(600 + 60 * i, escrow=3.5) for i in range(10)]
    small = [_hce(4000 + 60 * i, "REFUNDED", escrow=2.0) for i in range(4)]
    assert fd.miner_paid_rate(big + small, NOW) == (10, 14)
    assert fd.miner_paid_rate(big + small, NOW, 2.0) == (0, 4)
    # Quá ít kết cục cỡ của ví -> đếm mọi kênh.
    assert fd.miner_paid_rate(big + small[:2], NOW, 2.0) == (10, 12)
    assert fd.miner_paid_rate([], NOW, 2.0) == (0, 0)
    # Kênh "bụi" (< 0.25 x trần) không tính vào tỉ lệ cỡ của ví.
    dust = [_hce(700 + 60 * i, "REFUNDED", escrow=0.02) for i in range(8)]
    ok4 = [_hce(5000 + 60 * i, escrow=1.0) for i in range(4)]
    assert fd.miner_paid_rate(dust + ok4, NOW, 2.0) == (4, 4)


def test_rate_tier():
    assert fd.rate_tier((0, 0)) == 5 and fd.rate_tier(None) == 5 and fd.rate_tier((5, 3)) == 5
    assert fd.rate_tier((1, 1)) == 6                                # 1/1 không nhảy lên đầu
    assert fd.rate_tier((20, 20)) == 9 and fd.rate_tier((9, 20)) == 4 and fd.rate_tier((0, 10)) == 0


def test_healthy_miner_with_higher_paid_rate_goes_first(monkeypatch, three_miners):
    # Cả ba "ok", kết cục gần nhất PAID; M3 trả 9/10, M2 4/10, MINER 5/10 -> M3 trước dù xoay vòng bắt đầu từ MINER.
    def mk(paid, fail):
        return [_hce(100 + 60 * i) for i in range(paid)] + [_hce(2000 + 60 * i, "REFUNDED") for i in range(fail)]
    table = {MINER: mk(5, 5), M2: mk(4, 6), M3: mk(9, 1)}
    st, used = {}, []
    for k in range(3):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), now=NOW + 600 * k)
        used += cli.miners()
    assert used[0] == M3 and used.count(M3) == 3                     # bậc cao nhất luôn được chọn
    assert mst(st, M3)["rate"][:2] == [9, 10]
    # Miner tốt nhất lỗi với ví -> rời nhóm khoẻ, miner kế tiếp theo tỉ lệ được dùng.
    st[fd.KEY]["miners"][fd._mkey(M3)]["fail_streak"] = 1
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), now=NOW + 3000)
    assert cli.miners()[0] == MINER


def test_saved_paid_rate_orders_miners_while_explorer_is_down(monkeypatch, three_miners):
    # Explorer sập, không có sức khoẻ đã lưu, cả ba vừa xong với ví -> tỉ lệ PAID đã lưu (còn hạn) quyết định thứ tự.
    ok_t = NOW - 600
    st = {fd.KEY: {"miners": {fd._mkey(MINER): {"own_ok": ok_t, "rate": [2, 10, NOW - 600]},
                              fd._mkey(M2): {"own_ok": ok_t, "rate": [9, 10, NOW - 600]},
                              fd._mkey(M3): {"own_ok": ok_t, "rate": [9, 10, NOW - fd.HEALTH_CACHE_SEC - 60]}}}}

    def boom(m):
        raise RuntimeError("Era-T reader unavailable")
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=boom)
    assert cli.miners()[0] == M2                                     # M3: tỉ lệ đã hết hạn -> trung tính


def test_durable_view_keeps_rate_only_at_level_zero():
    g = {"miners": {"k": {"rate": [1, 2, NOW], "health": ["ok", 1, NOW, True, NOW], "cap": 1}}}
    assert fd.durable_view(g)["miners"]["k"]["rate"] == [1, 2, NOW]
    assert "rate" not in fd.durable_view(g, 1)["miners"]["k"]


def test_latest_outcome_paid():
    assert fd.latest_outcome_paid([], NOW) is None
    assert fd.latest_outcome_paid([_hch(300, "LOCKED")], NOW) is None                 # còn mới, chưa có kết cục
    assert fd.latest_outcome_paid([_hch(300, "REFUNDED"), _hch(900)], NOW) is False
    assert fd.latest_outcome_paid([_hch(300), _hch(900, "REFUNDED")], NOW) is True
    assert fd.latest_outcome_paid([_hch(fd.HEALTH_LOCKED_SEC + 60, "LOCKED"), _hch(4000)], NOW) is False


# --- explorer sập: dùng sức khoẻ đã lưu (HEALTH_CACHE_SEC) -----------------------------------------------------

def test_explorer_outage_reuses_saved_health_and_skips_further_reads(monkeypatch, three_miners):
    dead = [_hch(fd.HEALTH_STALE_SEC + 600)]
    table = {MINER: dead, M2: [_hch(300)], M3: [_hch(400)]}
    st = {}
    step(st, MultiCLI(), offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    assert mst(st)["health"][0] == "stale" and mst(st)["health"][-1] == NOW     # lưu kèm giờ đọc
    calls, logs = [], []

    def boom(m):
        calls.append(m)
        raise RuntimeError("Era-T reader unavailable")
    for k in range(2):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=boom, log=logs.append,
             now=NOW + 900 * (k + 1))
        assert cli.miners() and MINER not in cli.miners()            # miner chết vẫn bị xếp cuối khi explorer sập
    assert len(calls) == 2                                            # mỗi lượt chỉ một lần gọi hỏng
    assert any("dùng sức khoẻ đã lưu: ok" in m for m in logs)


def test_saved_health_expires_after_the_cache_window(monkeypatch, three_miners):
    table = {MINER: [_hch(fd.HEALTH_STALE_SEC + 600)], M2: [_hch(300)], M3: [_hch(400)]}
    st = {}
    step(st, MultiCLI(), offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    late = NOW + fd.HEALTH_CACHE_SEC + 60
    assert fd.cached_health(mst(st)["health"], late) == ("unknown", 0, None, None)

    def boom(m):
        raise RuntimeError("down")
    cli = MultiCLI()
    assert step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=boom, now=late)["opened"] == 1


def test_cached_health_downgrades_and_rejects_junk():
    assert fd.cached_health(["ok", 3, NOW - 600, True, NOW - 60], NOW) == ("ok", 3, NOW - 600, True)
    old_paid = NOW - fd.HEALTH_STALE_SEC - 60
    assert fd.cached_health(["ok", 1, old_paid, True, NOW - 60], NOW)[0] == "stale"
    for junk in (None, [], "ok", ["ok", 1], ["weird", 0, None, None, NOW], ["ok", "x", None, None, NOW],
                 ["ok", 1, NOW, True, NOW + 999]):
        assert fd.cached_health(junk, NOW) == ("unknown", 0, None, None)


def test_saved_health_is_durable_but_dropped_first_when_kv_is_tight():
    g = {"miners": {"m1": {"health": ["ok", 1, NOW, True, NOW], "fail_streak": 1}, "m2": {"health": ["new", 0, None, None, NOW]}}}
    assert fd.durable_view(g)["miners"]["m1"]["health"][0] == "ok"
    tight = fd.durable_view(g, level=1)["miners"]
    assert tight == {"m1": {"fail_streak": 1}}


# --- explorer sập, không có sức khoẻ đã lưu: xếp theo lịch sử phiên của chính ví -------------------------------

def _down(m):
    raise RuntimeError("Era-T reader unavailable")


def test_own_history_rank():
    assert fd.own_history_rank({}, NOW) == 1
    assert fd.own_history_rank({"own_ok": NOW - 600}, NOW) == 0
    assert fd.own_history_rank({"own_ok": NOW - 600, "own_fail": NOW - 60}, NOW) == 2
    assert fd.own_history_rank({"own_ok": NOW - 60, "own_fail": NOW - 600}, NOW) == 0
    assert fd.own_history_rank({"own_ok": NOW - 60, "fail_streak": 1}, NOW) == 2
    old = NOW - fd.OWN_HISTORY_SEC - 60
    assert fd.own_history_rank({"own_ok": old}, NOW) == 1 and fd.own_history_rank({"own_fail": old}, NOW) == 1


def test_explorer_down_without_saved_health_prefers_miners_that_just_worked_for_us(monkeypatch, three_miners):
    # Vòng xoay bắt đầu ở MINER (vừa lỗi với ví) -> trước đây bị thử trước; nay M3 (vừa xong) lên đầu, M2 (chưa rõ) kế.
    st = {fd.KEY: {"miner_idx": 0, "miners": {fd._mkey(MINER): {"own_fail": NOW - 1800},
                                              fd._mkey(M3): {"own_ok": NOW - 3600}}}}
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_down)
    assert cli.miners() == [M3]
    assert mst(st, M3)["own_ok"] == NOW and "own_fail" not in mst(st, M3)


def test_own_failure_and_unknown_outcome_are_recorded():
    err = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "no answer"}))
    st = {}
    step(st, CLI(session=err))
    assert mst(st)["own_fail"] == NOW and fd.own_history_rank(mst(st), NOW) == 2
    st2 = {}
    step(st2, CLI(session=(137, "", "")))                 # container bị giết, không JSON: không rõ kết quả
    assert mst(st2)["own_fail"] == NOW and mst(st2)["unknown_until"] > NOW


# --- explorer sập: đọc thẳng chain (flop_chainscan.mjs) ---------------------------------------------------------

class _ExplorerDown:
    def get(self, cid):
        raise RuntimeError("503 Era-T reader unavailable")


def _boom(addr):
    raise RuntimeError("503")


def _expired(cid, back=5 * 10 ** 17):
    return {cid: {"state": "pendingAck", "action": "expire", "ok": True, "tx": "0xe1", "refunded": str(back)}}


def test_explorer_down_orphan_is_found_on_chain_then_expired_and_frees_the_daily_cap():
    st = {}
    step(st, CLI(session=(None, "", "")))                                      # CLI bị ngắt: không biết id kênh
    day0 = st[fd.KEY]["day"]["escrow"]
    seen = []
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "escrow": str(5 * 10 ** 16), "openedAt": (NOW + 5) * 1000},
            {"channelId": CH2, "agent": OTHER, "miner": MINER, "escrow": "1", "openedAt": (NOW + 5) * 1000}]

    def chain(addr, wins):
        seen.append((addr, wins))
        return rows
    step(st, RecoverCLI(), explorer=_ExplorerDown(), now=NOW + 300, own_channels_fn=_boom, chain_channels_fn=chain)
    pend = st[fd.KEY]["pending"]
    assert seen and seen[0][0] == ADDR and any(a <= NOW + 5 <= b for a, b in seen[0][1])   # khung của phiên bị ngắt
    assert [p["channel"] for p in pend] == [CH] and "chain" in pend[0]["error"] and pend[0]["max_flop"] == "0.05"
    t1 = NOW + fd.RECOVER_AFTER_SEC + 60
    cli = RecoverCLI(recover=_expired(CH, 5 * 10 ** 16))
    step(st, cli, explorer=_ExplorerDown(), now=t1, own_channels_fn=_boom, chain_channels_fn=chain)
    reopened = len(cli.sessions())                                            # miner được gỡ giữ -> mở phiên mới ngay
    assert len(seen) == 1                                                     # đọc chain có nhịp riêng (CHAIN_SCAN_SEC)
    assert len(cli.recover_calls) == 1 and cli.recover_calls[0]["env"]["FLOP_RECOVER_CHANNELS"] == CH
    assert [p for p in st[fd.KEY]["pending"] if p.get("error")] == [] and fd._short(CH) in st[fd.KEY]["done"]
    assert st[fd.KEY]["stats"]["refunded"] == 1
    assert day0 > 0 and st[fd.KEY]["day"]["escrow"] == pytest.approx(day0 - 0.05 + 0.05 * reopened)  # cọc về -> trả trần


def test_explorer_down_known_failed_channel_is_still_recovered_only_with_the_chain_fallback():
    st = _settle_unknown({})
    t1 = NOW + fd.RECOVER_AFTER_SEC + 60
    old = RecoverCLI(recover=_expired(CH2))
    step(st, old, explorer=_ExplorerDown(), now=t1)
    assert old.recover_calls == [] and st[fd.KEY]["pending"]                  # không có fallback: như cũ, chờ explorer
    cli = RecoverCLI(recover=_expired(CH2))
    step(st, cli, explorer=_ExplorerDown(), now=t1, chain_channels_fn=lambda a, s: [])
    assert len(cli.recover_calls) == 1 and CH2 not in [p["channel"] for p in st[fd.KEY]["pending"]]
    assert fd._short(CH2) in st[fd.KEY]["done"] and st[fd.KEY]["stats"]["refunded"] == 1                                     # gỡ khoản giữ 6 giờ của đúng phiên đó


def test_explorer_down_closed_on_chain_is_left_to_the_explorer_and_not_reread():
    st = _settle_unknown({})
    t1 = NOW + fd.RECOVER_AFTER_SEC + 60
    cli = RecoverCLI(recover={CH2: {"state": "closed", "action": "closed"}})
    step(st, cli, explorer=_ExplorerDown(), now=t1, chain_channels_fn=lambda a, s: [])
    p = st[fd.KEY]["pending"][0]
    assert len(cli.recover_calls) == 1 and p["chain_final"] == t1 and "refunded" not in (st[fd.KEY].get("stats") or {})
    again = RecoverCLI(recover={CH2: {"state": "closed", "action": "closed"}})
    step(st, again, explorer=_ExplorerDown(), now=t1 + fd.RECOVER_RETRY_SEC + 60, chain_channels_fn=lambda a, s: [])
    assert again.recover_calls == []


def test_timeout_refund_still_waits_for_the_explorer():
    st = _settle_unknown({})
    cli = RecoverCLI(recover={CH2: {"state": "open", "action": "timeout", "ok": True, "tx": "0xt", "refunded": "7"}})
    step(st, cli, explorer=_ExplorerDown(), now=NOW + fd.RECOVER_AFTER_SEC + 60, chain_channels_fn=lambda a, s: [])
    assert st[fd.KEY]["pending"][0]["rec_tx"] == "0xt"                         # kênh Open: miner có thể đã làm một phần


def test_chain_own_channels_runs_the_scan_without_a_seed_and_needs_the_done_line(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_CLI", raising=False)
    seen = {}

    def runner(cmd, env, timeout):
        seen.update(cmd=cmd, env=env)
        lines = [{"channelId": CH, "agent": ADDR, "miner": MINER, "escrow": "5", "openedAt": 1000, "block": 9},
                 {"channelId": CH2, "agent": OTHER, "miner": MINER, "escrow": "5", "openedAt": 1000},
                 {"channelId": "nope", "agent": ADDR}, {"done": True, "scanned": 3}]
        return 0, "\n".join(json.dumps(x) for x in lines), ""
    rows = fd.chain_own_channels(ADDR, [(1_000, 1_900)], network="testnet", runner=runner)
    assert rows == [{"channelId": CH, "agent": ADDR, "miner": MINER, "escrow": "5", "openedAt": 1000}]
    assert seen["cmd"][:2] == ["docker", "run"] and fd.DEFAULT_IMAGE in seen["cmd"]
    assert json.loads(seen["env"]["FLOP_SCAN_WINDOWS"]) == [[1000, 1900]] and seen["env"]["FLOP_SCAN_ADDR"] == ADDR
    assert fd.chain_own_channels(ADDR, [], network="testnet", runner=runner) == []
    assert not any(k.startswith("FLOP_RECOVER") for k in seen["env"])         # chỉ đọc: không seed
    with pytest.raises(RuntimeError):
        fd.chain_own_channels(ADDR, [(1_000, 1_900)], network="testnet",
                              runner=lambda c, e, t: (1, json.dumps({"ok": False, "error": "rpc"}), ""))


def test_explorer_down_every_own_chain_channel_goes_to_recovery_even_without_a_matching_hold():
    # Lượt 30/11 06:28Z: chain liệt kê 14 kênh của ví nhưng 7 kênh PendingAck quá hạn không khớp khoản giữ -> không ai
    # gửi expireForceOpen. Giờ mọi kênh ví chain liệt kê (chưa xong) đều đi lấy lại escrow; script tự kiểm hạn trên chain.
    st = {}
    step(st, CLI(session=(None, "", "")))                                      # có khoản giữ -> có quét chain
    third = "0x" + "ef" * 32
    rows = [{"channelId": CH2, "agent": ADDR, "miner": OTHER, "escrow": str(5 * 10 ** 16), "openedAt": (NOW - 7200) * 1000},
            {"channelId": third, "agent": ADDR, "miner": OTHER, "escrow": str(5 * 10 ** 16), "openedAt": (NOW - 7000) * 1000}]
    cli = RecoverCLI(recover={**_expired(CH2, 5 * 10 ** 16), third: {"state": "closed", "action": "closed"}})
    step(st, cli, explorer=_ExplorerDown(), now=NOW + 300, own_channels_fn=_boom, chain_channels_fn=lambda a, w: rows)
    assert set(cli.recover_calls[0]["env"]["FLOP_RECOVER_CHANNELS"].split(",")) == {CH2, third}
    g = st[fd.KEY]
    assert fd._short(CH2) in g["done"] and g["stats"]["refunded"] == 1          # đã hoàn: xong
    assert fd._short(third) in g["chain_closed"] and fd._short(third) not in g["done"]   # đã đóng: để explorer phân xử
    again = RecoverCLI()
    step(st, again, explorer=_ExplorerDown(), now=NOW + 300 + fd.CHAIN_SCAN_SEC, own_channels_fn=_boom,
         chain_channels_fn=lambda a, w: rows)
    assert again.recover_calls == []                                          # không gửi lại kênh đã xong / đã đóng


def test_explorer_down_tracked_channel_out_of_tries_is_retried_when_the_chain_lists_it():
    st = _settle_unknown({})
    st[fd.KEY]["pending"][0].update(rec_tries=fd.RECOVER_MAX_TRIES, rec_at=NOW)
    st[fd.KEY]["orphan_since"] = NOW
    st[fd.KEY]["unknown_escrow"] = [[NOW, "testnet", "0.05", MINER, NOW, NOW + 900]]
    rows = [{"channelId": CH2, "agent": ADDR, "miner": MINER, "escrow": str(5 * 10 ** 16), "openedAt": (NOW - 50) * 1000}]
    cli = RecoverCLI(recover=_expired(CH2, 5 * 10 ** 16))
    t1 = NOW + fd.RECOVER_RETRY_SEC + 60
    step(st, cli, explorer=_ExplorerDown(), now=t1, own_channels_fn=_boom, chain_channels_fn=lambda a, w: rows)
    assert len(cli.recover_calls) == 1 and CH2 not in [p["channel"] for p in st[fd.KEY]["pending"]]


def test_recovery_batch_fits_the_time_left_in_the_run_instead_of_all_or_nothing():
    # 30/11: điều kiện tính cho cả 8 kênh (870 s) khi lượt đã đi ~380/1020 s -> không lấy lại kênh nào, không log.
    st = {}
    step(st, CLI(session=(None, "", "")))
    ids = ["0x" + f"{i:02x}" * 32 for i in range(1, 8)]
    rows = [{"channelId": c, "agent": ADDR, "miner": OTHER, "escrow": str(5 * 10 ** 16), "openedAt": (NOW - 7200) * 1000}
            for c in ids]
    cli = RecoverCLI(recover={c: _expired(c, 5 * 10 ** 16)[c] for c in ids})
    logs = []
    t = [0.0]
    step(st, cli, explorer=_ExplorerDown(), now=NOW + 300, own_channels_fn=_boom, chain_channels_fn=lambda a, w: rows,
         deadline=150 + 90 * 3 + 30, clock=lambda: t[0], log=logs.append)
    sent = cli.recover_calls[0]["env"]["FLOP_RECOVER_CHANNELS"].split(",")
    assert len(sent) == 3 and set(sent) <= set(ids) and any("3/7" in m for m in logs)
    assert len([c for c in ids if fd._short(c) in st[fd.KEY]["done"]]) == 3


def test_miners_benched_for_our_runtime_incompatibility_are_released():
    st = {fd.KEY: {"miners": {fd._mkey(MINER): {"wait_until": NOW + 4 * 3600, "wait_why": "RUNTIME_INCOMPATIBLE",
                                                  "fail_streak": 3, "own_fail": NOW - 60}}}}
    cli = CLI()
    r = step(st, cli, now=NOW + 60)
    assert r["outcome"] == "opened" and len(cli.sessions()) == 1 and not mst(st).get("fail_streak")


def test_orphan_found_and_refunded_releases_the_miner_hold_of_that_session():
    st = {}
    step(st, CLI(session=(None, "", "")))                                      # CLI bị ngắt: giữ miner 6 giờ
    assert mst(st)["unknown_until"] == NOW + fd.UNKNOWN_HOLD_SEC
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "escrow": str(5 * 10 ** 16), "openedAt": (NOW + 5) * 1000}]
    step(st, RecoverCLI(), explorer=_ExplorerDown(), now=NOW + 300, own_channels_fn=_boom, chain_channels_fn=lambda a, w: rows)
    assert st[fd.KEY]["pending"][0]["hold"] == NOW
    cli = RecoverCLI(recover=_expired(CH, 5 * 10 ** 16))
    r = step(st, cli, explorer=_ExplorerDown(), now=NOW + fd.RECOVER_AFTER_SEC + 60, own_channels_fn=_boom,
             chain_channels_fn=lambda a, w: rows)
    assert "unknown_until" not in mst(st) and r["outcome"] == "opened"           # miner dùng lại ngay trong lượt đó


def test_a_new_cli_image_clears_every_miner_failure_once():
    # 30/11: 5 miner nghỉ tới 4h vì client cũ ("session failed"), không phải vì miner.
    st = {fd.KEY: {"mt_cfg_reset": fd.MT_CFG_RESET_TAG, "image": "ghcr.io/x/cli:old@sha256:" + "0" * 64, "wait_until": NOW + 3000, "wait_why": "CLI too old",
                   "miners": {fd._mkey(MINER): {"wait_until": NOW + 4 * 3600, "wait_why": "session failed",
                                                "fail_streak": 3, "own_fail": NOW - 60, "unknown_until": 0}}}}
    logs, cli = [], CLI()
    r = step(st, cli, now=NOW + 60, log=logs.append)
    assert r["outcome"] == "opened" and st[fd.KEY]["image"] == fd.DEFAULT_IMAGE and any("image CLI mới" in m for m in logs)
    st[fd.KEY]["miners"][fd._mkey(MINER)].update(wait_until=NOW + 9999, fail_streak=2)
    assert step(st, CLI(), now=NOW + 120)["outcome"] == "backoff"                    # cùng image: không xoá nữa


def test_channel_absent_on_chain_after_the_grace_is_dropped_and_frees_the_miner():
    # 30/11 09:07Z: "open submission outcome unknown" (kênh 0x940f…) — chain không có kênh -> trước đây chặn miner 48 giờ.
    st = _settle_unknown({})
    t1 = NOW + fd.RECOVER_AFTER_SEC + 60
    cli = RecoverCLI(recover={CH2: {"state": "none", "action": "none"}})
    r = step(st, cli, explorer={}, now=t1)
    g = st[fd.KEY]
    assert len(cli.recover_calls) == 1 and fd._short(CH2) in g["done"] and g["stats"]["never_opened"] == 1
    assert CH2 not in [p["channel"] for p in g["pending"]] and "unknown_until" not in mst(st)
    assert r["outcome"] == "opened"                                            # miner dùng lại ngay


def test_cli_timeout_keeps_and_logs_what_the_cli_printed(monkeypatch):
    # 30/11: mọi phiên "quá 780s" mà agent vứt hết đầu ra CLI -> không chẩn đoán được.
    import subprocess

    def boom(*a, **kw):
        raise subprocess.TimeoutExpired(cmd="flop", timeout=1, output=b"", stderr=b"opening channel\nturn 0 timed out after 60002ms\n")
    monkeypatch.setattr(fd.subprocess, "run", boom)
    rc, so, se = fd._run(["flop", "session", "run"], {}, 1)
    assert rc is None and "turn 0 timed out" in se
    logs = []
    step({}, CLI(session=(None, "", "waiting for miner ack\nturn 0 timed out after 60002ms")), log=logs.append)
    assert any("quá" in m and "turn 0 timed out" in m for m in logs)


# --- kiểm miner sẵn sàng trước phiên (miner_ready) -------------------------------------------------------------

GEN = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800"


def _proof(miner=MINER, ready=True, gen=GEN, model="Qwen/Qwen3-8B"):
    return {"ready": ready, "account_id": "0x" + fg.account_pubkey(miner).hex(), "genesis_hash": gen,
            "model_identity": {"registry_model": model}}


def test_miner_ready_checks_ready_account_network_and_model(monkeypatch):
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    seen = []

    def post(url, body, timeout):
        seen.append((url, json.loads(body)))
        return 200, _proof()
    assert fd.miner_ready("https://m.example", MINER, model="qwen/qwen3-8b", genesis=GEN, post=post) == ""
    assert seen[0][0] == "https://m.example/session/info-proof" and len(seen[0][1]["challenge"]) == 64
    cases = [((200, _proof(ready=False)), "ready"), ((200, _proof(miner=OTHER)), "tài khoản"),
             ((200, _proof(gen="0x" + "11" * 32)), "genesis"), ((200, _proof(model="Qwen/Qwen3-4B")), "Qwen3-4B"),
             ((502, None), "HTTP 502")]
    for ans, why in cases:
        assert why in fd.miner_ready("https://m.example", MINER, model="qwen/qwen3-8b", genesis=GEN,
                                     post=lambda u, b, t, a=ans: a)

    def boom(url, body, timeout):
        raise TimeoutError("slow")
    assert "không trả lời" in fd.miner_ready("https://m.example", MINER, post=boom)


def test_a_miner_that_is_not_ready_is_skipped_without_a_session_or_a_fail_streak(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    cli, logs = MultiCLI(), []
    asked = []

    def ready(m):
        asked.append(m["miner"])
        return "miner báo chưa ready" if m["miner"] == MINER else ""
    st = {}
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), ready_fn=ready, log=logs.append)
    assert r["outcome"] == "opened" and MINER not in cli.miners() and len(cli.sessions()) == 1
    assert asked[0] == MINER and any("bỏ qua miner" in m for m in logs)
    assert mst(st)["wait_why"] == "not ready" and not mst(st).get("fail_streak")


def test_min_escrow_hint_recognises_network_minimum_only():
    assert fd.min_escrow_hint("EscrowBelowMinimum") == (True, None)
    ok, v = fd.min_escrow_hint("session escrow below network minimum 5000000000000000000")
    assert ok and v == 5
    ok, v = fd.min_escrow_hint("Escrow is below the minimum: min 3.5 FLOP")
    assert ok and v == Decimal("3.5")
    assert fd.min_escrow_hint("computeChannel.SessionBelowMinimum")[0]
    # Mức tối thiểu trong offer của MỘT miner: không phải lỗi của cả mạng.
    assert fd.min_escrow_hint("computeChannel.OfferEscrowBelowMinimum") == (False, None)
    assert fd.min_escrow_hint("Unsupported runtime spec version 1014043") == (False, None)
    assert fd.min_escrow_hint("insufficient balance") == (False, None)


def test_network_minimum_escrow_stops_the_run_alerts_once_and_blames_no_miner(monkeypatch, three_miners):
    # Flop Labs 01/12: "a higher minimum session size" sắp tới. Phiên 2.0 bị chain từ chối trước khi mở kênh.
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    err = json.dumps({"ok": False, "message": "computeChannel.EscrowBelowMinimum: session escrow below network minimum "
                                              "5000000000000000000"})
    cli = MultiCLI(by_miner={MINER: (1, "", err)})
    st, alerts = {}, []
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), alerts=alerts)
    g = st[fd.KEY]
    assert r["outcome"] == "escrow_below_min" and cli.miners() == [MINER]          # dừng ngay, miner khác cũng sẽ bị
    assert not mst(st).get("fail_streak") and not mst(st).get("wait_until")         # không chặn miner
    assert g["wait_until"] == NOW + fd.MIN_ESCROW_BACKOFF_SEC and g["day"]["escrow"] == 0
    assert len(alerts) == 1 and "tối thiểu ~5 FLOP" in alerts[0] and "FLOP_DIRECT_MAX_FLOP" in alerts[0]
    assert step(st, MultiCLI(), offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)["outcome"] == "backoff"
    cli2 = MultiCLI(by_miner={MINER: (1, "", err)})
    step(st, cli2, offers_fn=_offers_for(MINER, M2, M3), now=NOW + fd.MIN_ESCROW_BACKOFF_SEC + 60, alerts=alerts)
    assert len(alerts) == 1                                                          # báo một lần mỗi mức escrow
    assert "min_escrow_alerted" in fd.durable_view(g)


def test_one_miners_offer_minimum_is_not_a_network_minimum(monkeypatch, three_miners):
    err = json.dumps({"ok": False, "message": "computeChannel.OfferEscrowBelowMinimum"})
    cli = MultiCLI(by_miner={MINER: (1, "", err)})
    st, alerts = {}, []
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), alerts=alerts)
    assert r["outcome"] != "escrow_below_min" and not st[fd.KEY].get("min_escrow_alerted")


def test_own_history_is_recorded_and_blended_into_the_rate_tier():
    ms = {}
    fd.own_note(ms, M2, False, NOW - 600)
    fd.own_note(ms, M2, False, NOW - 300)
    st = ms[fd._mkey(M2)]
    assert fd.own_rate(st, NOW) == (0, 2)
    assert fd.own_rate(st, NOW + fd.OWN_HISTORY_SEC + 1) == (0, 0)            # quá 24 giờ: không tính
    for i in range(30):
        fd.own_note(ms, M2, True, NOW + i)
    assert len(ms[fd._mkey(M2)]["own_hist"]) == fd.OWN_HIST_KEEP


def test_miner_failing_for_our_wallet_drops_below_an_equal_network_rate(monkeypatch, three_miners):
    # Cả ba cùng tỉ lệ toàn mạng; ví mình vừa hỏng 0/2 với M3 và PAID 2/2 với M2 -> M2 trước, M3 sau MINER.
    def mk(paid, fail):
        return [_hce(100 + 60 * i) for i in range(paid)] + [_hce(2000 + 60 * i, "REFUNDED") for i in range(fail)]
    table = {MINER: mk(7, 3), M2: mk(7, 3), M3: mk(7, 3)}
    st = {fd.KEY: {"miners": {}}}
    ms = st[fd.KEY]["miners"]
    for t in (NOW - 900, NOW - 600):
        fd.own_note(ms, M3, False, t)
        fd.own_note(ms, M2, True, t)
    order = []
    for k in range(3):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), now=NOW + 600 * k)
        order += cli.miners()
    assert order[0] == M2 and M3 not in order[:2]


def test_settled_and_refunded_channels_feed_own_history():
    g, ms = {"pending": [], "day": {}}, {}
    p = {"channel": CH, "miner": M2, "ts": NOW - 100, "max_flop": "2.0"}
    fd._close_refunded(g, ms, p, NOW)
    assert fd.own_rate(ms[fd._mkey(M2)], NOW) == (0, 1)


def test_miner_status_bad_only_flags_clear_failures():
    assert fd.miner_status_bad(None) == ""
    assert fd.miner_status_bad({"availability": "available", "isActive": True, "blacklisted": False}) == ""
    assert fd.miner_status_bad({"availability": "online"}) == ""
    assert fd.miner_status_bad({"availability": "offline"}).startswith("availability")
    assert fd.miner_status_bad({"blacklisted": True}) == "blacklisted"
    assert fd.miner_status_bad({"isActive": False}) == "không active"
    # Phiên bản worker cũ KHÔNG bị phạt (edge-12 tốt nhất chạy 0.1.537).
    assert fd.miner_status_bad({"availability": "available", "workerBuild": {"version": "0.1.537"}}) == ""


def test_offline_miner_on_the_explorer_goes_last(monkeypatch, three_miners):
    table = {MINER: [_hce(100)], M2: [_hce(120)], M3: [_hce(140)]}
    info = {MINER: {"availability": "offline"}, M2: {"availability": "available"}, M3: {"availability": "available"}}
    st, used, logs = {}, [], []
    for k in range(2):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table),
             miner_info_fn=lambda m: info.get(m), now=NOW + 600 * k, log=logs.append)
        used += cli.miners()
    assert MINER not in used and any("availability=offline" in m for m in logs)


def test_orphan_missing_from_a_working_explorer_is_found_on_chain_after_a_while():
    # 01/12 15:35Z: force-open tới edge-12 mà miner không nhận (PendingAck) — explorer CHẠY nhưng 404 kênh này, nên kênh
    # mồ côi không bao giờ được tìm thấy: 2 FLOP khoá và trần ngày bị giữ. Nay: quá ORPHAN_CHAIN_AFTER_SEC thì đọc chain.
    st = {}
    step(st, CLI(session=(None, "", "")))                                      # CLI bị ngắt: không biết id kênh
    seen = []
    rows = [{"channelId": CH, "agent": ADDR, "miner": MINER, "escrow": str(2 * 10 ** 18), "openedAt": (NOW + 5) * 1000}]

    def chain(addr, wins):
        seen.append(wins)
        return rows
    step(st, CLI(), now=NOW + 60, own_channels_fn=lambda a: [], chain_channels_fn=chain)
    assert seen == []                                                          # còn mới: chờ explorer
    logs = []
    step(st, RecoverCLI(), now=NOW + fd.ORPHAN_CHAIN_AFTER_SEC + 60, own_channels_fn=lambda a: [],
         chain_channels_fn=chain, log=logs.append)
    assert len(seen) == 1 and any(a <= NOW + 5 <= b for a, b in seen[0])
    pend = [p for p in st[fd.KEY]["pending"] if p.get("channel") == CH]
    assert pend and "chain" in pend[0]["error"] and pend[0]["max_flop"] == "2"
    assert any("explorer không có kênh của phiên bị ngắt" in m for m in logs)


def test_failed_channel_recovery_starts_right_after_the_ack_deadline():
    # Chain cho expireForceOpen sau 600 block (~10 phút). Trước đây agent chỉ thử từ phút 20, cách 30 phút.
    assert fd.RECOVER_FIRST_SEC < fd.RECOVER_AFTER_SEC and 600 < fd.RECOVER_FIRST_SEC <= 720
    assert fd.RECOVER_RETRY_SEC <= 600
    st = _settle_unknown({})
    early = RecoverCLI(recover=_expired(CH2))
    step(st, early, explorer=_ExplorerDown(), now=NOW + 300, chain_channels_fn=lambda a, s: [])
    assert early.recover_calls == []                                           # trước hạn chót: chưa thử
    cli = RecoverCLI(recover=_expired(CH2))
    step(st, cli, explorer=_ExplorerDown(), now=NOW + fd.RECOVER_FIRST_SEC + 30, chain_channels_fn=lambda a, s: [])
    assert len(cli.recover_calls) == 1 and CH2 not in [p["channel"] for p in st[fd.KEY]["pending"]]


# --- cầu dao toàn ví (02/12: Flop Labs sắp cấm agent tự chọn miner trên testnet) ---------------------------------------

def _refuse_all():
    err = json.dumps({"ok": False, "code": "DIRECT_OPEN_DISABLED", "message": "self-selected miner not allowed"})
    return MultiCLI(by_miner={m: (1, "", err) for m in (MINER, M2, M3)})


def _clear_miner_waits(st):
    for v in st[fd.KEY]["miners"].values():
        v["wait_until"] = 0


def test_consecutive_failures_across_miners_trip_the_breaker(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    offers = _offers_for(MINER, M2, M3)
    st, alerts = {}, []
    cli = _refuse_all()
    step(st, cli, offers_fn=offers, alerts=alerts)
    assert len(cli.sessions()) == 3 and st[fd.KEY]["fail_run"]["n"] == 3 and not alerts    # 3 < 4: chưa ngắt
    _clear_miner_waits(st)
    cli = _refuse_all()
    r = step(st, cli, offers_fn=offers, alerts=alerts, now=NOW + 300)
    g = st[fd.KEY]
    assert r["outcome"] == "fail_breaker" and len(cli.sessions()) == 1                     # ngắt ngay phiên thứ 4
    assert g["wait_why"] == "fail breaker" and g["wait_until"] == NOW + 300 + fd.FAIL_BREAKER_HOLD_SEC
    assert len(alerts) == 1 and "LIỀN thất bại" in alerts[0] and "self-selected" in alerts[0]
    assert "fail_run" in fd.durable_view(g)                                                 # sống qua mất cache
    _clear_miner_waits(st)
    assert step(st, MultiCLI(), offers_fn=offers, now=NOW + 600)["outcome"] == "backoff"   # không mở kênh nào
    # Hết giờ nghỉ: thử MỘT phiên, vẫn lỗi -> ngắt lại, nghỉ gấp đôi, báo lần nữa.
    t = g["wait_until"] + 1
    _clear_miner_waits(st)
    cli = _refuse_all()
    r = step(st, cli, offers_fn=offers, alerts=alerts, now=t)
    assert r["outcome"] == "fail_breaker" and len(cli.sessions()) == 1 and len(alerts) == 2
    assert st[fd.KEY]["wait_until"] == t + 2 * fd.FAIL_BREAKER_HOLD_SEC
    # Lần sau thành công -> gỡ hẳn.
    t = st[fd.KEY]["wait_until"] + 1
    _clear_miner_waits(st)
    r = step(st, MultiCLI(), offers_fn=offers, now=t)
    assert r["outcome"] == "opened" and "fail_run" not in st[fd.KEY]


def test_breaker_ignores_failures_of_a_single_miner():
    err = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "no answer"}))
    st, t, alerts = {}, NOW, []
    for _ in range(6):
        r = step(st, CLI(session=err), now=t, alerts=alerts)
        assert r["outcome"] == "error"
        t = mst(st)["wait_until"] + 1
    assert st[fd.KEY]["fail_run"]["n"] == 6 and st[fd.KEY].get("wait_why") != "fail breaker" and not alerts


def test_breaker_can_be_turned_off(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    monkeypatch.setenv("FLOP_DIRECT_FAIL_BREAKER", "0")
    st = {}
    step(st, _refuse_all(), offers_fn=_offers_for(MINER, M2, M3))
    _clear_miner_waits(st)
    cli = _refuse_all()
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), now=NOW + 300)
    assert len(cli.sessions()) == 3 and r["outcome"] != "fail_breaker" and st[fd.KEY].get("wait_why") != "fail breaker"


def test_a_refunded_session_counts_but_a_failed_channel_is_not_counted_twice():
    g, ms = {"stats": {}}, {}
    fd._close_refunded(g, ms, {"channel": CH, "ts": NOW, "miner": MINER, "max_flop": "2"}, NOW)
    assert g["fail_run"]["n"] == 1
    fd._close_refunded(g, ms, {"channel": CH2, "ts": NOW, "miner": M2, "max_flop": "2", "error": "ack timeout"}, NOW)
    assert g["fail_run"]["n"] == 1


# --- offer miner tự ký (POST /session/offer) qua indexer tạm -----------------------------------------------------

def _get_offers(url, miner, model=""):
    import urllib.parse
    import urllib.request
    q = urllib.parse.urlencode({"miner": miner, **({"model": model} if model else {}), "limit": "100"})
    with urllib.request.urlopen(f"{url}/api/session-offers?{q}", timeout=5) as r:
        return json.load(r)


def test_miner_signed_offer_is_used_when_the_indexer_has_none():
    seen = {}

    class RelayCLI(CLI):
        def __call__(self, cmd, env, timeout):
            if "session" in cmd and "run" in cmd:
                url = env["FLOP_INDEXER_URL"].replace("host.docker.internal", "127.0.0.1")
                seen["rows"] = _get_offers(url, MINER, MH)["data"]
                seen["other"] = _get_offers(url, OTHER if "OTHER" in globals() else ADDR)["data"]
            return super().__call__(cmd, env, timeout)

    asked = []
    cli = RelayCLI()
    r = step({}, cli, offers=[], request_offer_fn=lambda ep: asked.append(ep) or [offer()])
    assert r["outcome"] == "opened" and asked and seen["rows"] == [offer()] and seen["other"] == []
    run = cli.sessions()[0]
    assert run["env"]["FLOP_INDEXER_URL"].startswith("http://host.docker.internal:")
    assert run["cmd"][run["cmd"].index("--add-host") + 1] == "host.docker.internal:host-gateway"


def test_miner_signed_offer_also_covers_an_indexer_error():
    def boom(miner, mh):
        raise RuntimeError("404")
    cli = CLI()
    r = step({}, cli, offers_fn=boom, request_offer_fn=lambda ep: [offer()])
    assert r["outcome"] == "opened"


def test_no_miner_offer_falls_back_to_the_old_paths(monkeypatch):
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    def boom(miner, mh):
        raise RuntimeError("404")
    cli, st = CLI(), {}
    r = step(st, cli, offers_fn=boom, request_offer_fn=lambda ep: [])
    assert r["outcome"] == "offer_lookup_error" and cli.calls == []
    cli = CLI()
    r = step({}, cli, offers=[], request_offer_fn=lambda ep: [])
    assert r["outcome"] == "no_offer" and cli.calls == []


def test_miner_offer_above_the_fixed_escrow_is_not_bought(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.5")
    cli = CLI()
    r = step({}, cli, offers=[], request_offer_fn=lambda ep: [offer(min_escrow=12 * 10 ** 18)])
    assert r["outcome"] == "no_offer" and cli.calls == []


def test_request_offer_reads_only_a_signed_200_answer():
    class R:
        def __init__(self, code, body):
            self.status_code, self._b = code, body
            self.content = json.dumps(body).encode()

        def json(self):
            return self._b
    calls = []
    ok = fd.request_offer("https://m.example/", post=lambda url, **k: calls.append(url) or R(200, offer()))
    assert ok == [offer()] and calls == ["https://m.example/session/offer"]
    assert fd.request_offer("https://m", post=lambda url, **k: R(503, {"error": "no free capacity"})) == []
    assert fd.request_offer("https://m", post=lambda url, **k: R(200, {"offer": {}})) == []


def test_fixed_escrow_fits_tokens_to_a_slow_miner(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.5")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "qwen/qwen3-8b")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: 3.0)
    run = cli.sessions()[0]["cmd"]
    # 16/12: thu theo thời hạn kênh của offer (600 s), an toàn 0.7.
    assert r["outcome"] == "opened" and run[run.index("--max-tokens") + 1] == str(
        fd.fit_tokens("What is 2+2?", 1024, 16.0, 3.0, 600, safety=fd.FIT_LIFETIME_SAFETY))
    assert int(run[run.index("--max-tokens") + 1]) < 128
    monkeypatch.setenv("FLOP_DIRECT_FIT_LIFETIME", "off")                       # cách cũ: mục tiêu settle 300 s x 0.5
    cli = CLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: 3.0)
    run = cli.sessions()[0]["cmd"]
    assert run[run.index("--max-tokens") + 1] == str(
        fd.fit_tokens("What is 2+2?", 1024, 16.0, 3.0, fd.DEFAULT_SETTLE_TARGET_SEC))
    monkeypatch.delenv("FLOP_DIRECT_FIT_LIFETIME")
    cli = CLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: 50000.0)
    run = cli.sessions()[0]["cmd"]
    assert run[run.index("--max-tokens") + 1] == "1024"


def test_fit_tokens():
    assert fd.fit_tokens("x" * 40, 1024, 16.0, 3.0, 300) == 18
    assert fd.fit_tokens("x" * 400, 1024, 16.0, 3.0, 300) == fd.MIN_TOKENS
    assert fd.fit_tokens("x" * 40, 1024, 16.0, 100.0, 300) == int(100 * 300 * 0.5 / 16) - 10
    assert fd.fit_tokens("x" * 40, 8, 16.0, 3.0, 300) == 8


def test_breaker_reset_clears_an_older_failure_run_once(monkeypatch):
    st = {fd.KEY: {"fail_run": {"n": 4, "since": NOW - 3600, "tripped_n": 4, "trips": 1, "miners": ["a", "b"]},
                   "wait_until": NOW + 5 * 3600, "wait_why": "fail breaker"}}
    monkeypatch.setenv("FLOP_DIRECT_BREAKER_RESET_AT", str(NOW - 60))
    cli = CLI()
    assert step(st, cli)["outcome"] == "opened"
    assert st[fd.KEY]["breaker_reset_seen"] == NOW - 60
    st[fd.KEY].update(fail_run={"n": 4, "since": NOW + 10, "miners": ["a", "b"]}, wait_until=NOW + 7200,
                      wait_why="fail breaker")
    cli = CLI()
    assert step(st, cli, now=NOW + 20)["outcome"] != "opened" and cli.sessions() == []


def test_rebind_wallet_legacy_state_is_kept_and_tagged():
    g = {"pending": [{"channel": "0xaa"}], "fail_run": {"since": 1}}
    out = fd.rebind_wallet(g, "5New", log=lambda *_: None)
    assert out["wallet"] == "5New" and out["pending"] and out["fail_run"]


def test_rebind_wallet_new_wallet_drops_old_wallets_channels_and_waits():
    old = fg.wallet_address(KEY)
    new = fg.wallet_address(Ed25519PrivateKey.from_private_bytes(bytes([7]) * 32))
    g = {"wallet": old, "rev": 9, "image": "img", "pending": [{"channel": "0xcf"}], "attempt": {"x": 1},
         "orphan_since": 5, "fail_run": {"since": 1}, "wait_until": 9e9, "wait_why": "fail breaker", "day": {"d": 1},
         "miners": {"m": {"cap": 3.0, "health": "ok", "wait_until": 9e9, "fail_streak": 4, "own_fail": 2,
                          "unknown_escrow": 0.5}}}
    logs = []
    out = fd.rebind_wallet(g, new, log=logs.append)
    assert out == {"wallet": new, "rev": 9, "image": "img", "miners": {"m": {"cap": 3.0, "health": "ok"}}}
    assert "ĐỔI VÍ" in logs[0] and "1 kênh chờ" in logs[0]
    assert "wallet" in fd.durable_view(out)


def test_size_escrow_all_takes_the_smallest_room_rounded_down():
    D = Decimal
    assert fd.size_escrow_all(D(10), D("10.3409"), D("10.5"), None, D("0.5")) == "10"
    assert fd.size_escrow_all(D(10), D("5.04999"), None, None, D("0.5")) == "5.049"
    assert fd.size_escrow_all(D(10), D("9"), D("3"), D("2.5"), None) == "2.5"
    assert fd.size_escrow_all(D(10), D("0.338"), None, None, D("0.5")) == "10"   # dưới minEscrow -> giữ trần
    assert fd.size_escrow_all(D(10), D("-0.1"), None, None, None) == "10"         # số dư âm -> giữ trần
    assert fd.size_escrow_all(D(10), None, None, None, D("0.5")) == "10"          # không đọc được số dư


def _escrow_all(monkeypatch, per_day="10.5"):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "10")
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_ALL", "on")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "0.15")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", per_day)


def test_escrow_all_puts_the_whole_balance_minus_fees_into_one_session(monkeypatch):
    _escrow_all(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_SPLIT", "1")
    monkeypatch.setenv("FLOP_DIRECT_SPLIT_CAP", "10")                   # trần mỗi phiên khi dồn số dư
    for bal, want in (("10.49", "10"), ("5.2", "5.05")):
        cli = CLI()
        r = step({}, cli, balance_fn=lambda a, b=bal: Decimal(b), offers=[offer(min_escrow=5 * 10 ** 17)])
        run = cli.sessions()[0]["cmd"]
        assert r["outcome"] == "opened" and run[run.index("--max-flop") + 1] == want


def test_escrow_all_below_min_escrow_is_low_balance(monkeypatch):
    _escrow_all(monkeypatch)
    cli = CLI()
    r = step({}, cli, balance_fn=lambda a: Decimal("0.49"), offers=[offer(min_escrow=5 * 10 ** 17)])
    assert r["outcome"] == "low_balance" and cli.calls == []


def test_escrow_all_respects_the_daily_cap(monkeypatch):
    _escrow_all(monkeypatch, per_day="3")
    cli = CLI()
    r = step({}, cli, balance_fn=lambda a: Decimal("10.49"), offers=[offer(min_escrow=5 * 10 ** 17)])
    run = cli.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and run[run.index("--max-flop") + 1] == "3"


def test_escrow_all_off_keeps_the_fixed_escrow(monkeypatch):
    _escrow_all(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_ALL", "off")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "0.5")
    cli = CLI()
    step({}, cli, balance_fn=lambda a: Decimal("10.49"), offers=[offer(min_escrow=5 * 10 ** 17)])
    run = cli.sessions()[0]["cmd"]
    assert run[run.index("--max-flop") + 1] == "0.5"


def test_cli_rpc_override(monkeypatch):
    import flop_direct as fd
    monkeypatch.delenv("FLOP_DIRECT_CLI_RPC", raising=False)
    monkeypatch.delenv("FLOP_DIRECT_RECOVER_RPC", raising=False)
    assert fd.cli_rpc_args() == []
    assert fd.recover_rpc("testnet") == "wss://testnet.flop.network"
    monkeypatch.setenv("FLOP_DIRECT_CLI_RPC", "https://not-wss.example")
    assert fd.cli_rpc_args() == []
    monkeypatch.setenv("FLOP_DIRECT_CLI_RPC", "wss://flop-testnet-rpc.publicnode.com")
    assert fd.cli_rpc_args() == ["--rpc", "wss://flop-testnet-rpc.publicnode.com"]
    assert fd.recover_rpc("testnet") == "wss://flop-testnet-rpc.publicnode.com"
    monkeypatch.setenv("FLOP_DIRECT_RECOVER_RPC", "wss://other.example")
    assert fd.recover_rpc("testnet") == "wss://other.example"


def test_a_miner_that_switched_model_is_used_with_its_new_model(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.delenv("FLOP_DIRECT_FOLLOW_MODEL", raising=False)
    cli, logs, asked = MultiCLI(), [], []

    def ready(m):
        asked.append((m["miner"], m["model"]))
        if m["miner"] == MINER and m["model"].lower() != "qwen/qwen3-14b":
            return fd.MODEL_SWITCH_PREFIX + "Qwen/Qwen3-14B"
        return ""
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3), ready_fn=ready, log=logs.append)
    assert r["outcome"] == "opened" and cli.miners() == [MINER]
    assert cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--model") + 1] == "qwen/qwen3-14b"
    assert asked[:2] == [(MINER, asked[0][1]), (MINER, "qwen/qwen3-14b")]        # đúng id trong catalog (CLI phân biệt hoa thường)


def test_follow_model_off_skips_a_miner_that_switched(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setenv("FLOP_DIRECT_FOLLOW_MODEL", "off")
    cli = MultiCLI()

    def ready(m):
        return fd.MODEL_SWITCH_PREFIX + "Qwen/Qwen3-14B" if m["miner"] == MINER else ""
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3), ready_fn=ready, log=lambda *_: None)
    assert r["outcome"] == "opened" and MINER not in cli.miners()


def test_escrow_split_puts_half_the_balance_into_each_of_two_sessions_with_two_miners(monkeypatch, three_miners):
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "4")
    monkeypatch.delenv("FLOP_DIRECT_ESCROW_SPLIT", raising=False)
    cli = MultiCLI()
    r = step({}, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2, M3))
    runs = [c["cmd"] for c in cli.sessions()]
    assert [x[x.index("--max-flop") + 1] for x in runs] == ["20", "20"]
    assert len(set(cli.miners())) == 2 and r["outcome"] in ("opened", "low_balance")


def test_escrow_split_share_below_min_escrow_goes_all_in():
    assert fd.split_share(Decimal("0.8"), 2, Decimal("0.5")) is None
    assert fd.split_share(Decimal("9.99"), 2, Decimal("3.5")) == Decimal("4.995")
    assert fd.split_share(Decimal("10"), 1, None) is None
    assert fd.split_share(None, 2, None) is None


def test_breaker_off_clears_a_leftover_wallet_hold(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_FAIL_BREAKER", "0")
    st = {fd.KEY: {"wait_until": NOW + 6 * 3600, "wait_why": "fail breaker"}}
    cli = CLI()
    r = step(st, cli)
    assert r["outcome"] == "opened" and len(cli.sessions()) == 1
    assert st[fd.KEY].get("wait_why") != "fail breaker"


def test_escrow_split_second_session_in_a_later_run_uses_the_round_share(monkeypatch, three_miners):
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.delenv("FLOP_DIRECT_ESCROW_SPLIT", raising=False)
    st = {}
    cli = MultiCLI()
    step(st, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2, M3))
    cli2 = MultiCLI()
    step(st, cli2, now=NOW + 300, balance_fn=lambda a: Decimal("20.15"), offers_fn=_offers_for(MINER, M2, M3))
    first = cli.sessions()[0]["cmd"]
    second = cli2.sessions()[0]["cmd"]
    assert first[first.index("--max-flop") + 1] == "20" and second[second.index("--max-flop") + 1] == "20"
    # Vòng xong: lượt sau chia đôi số dư mới.
    cli3 = MultiCLI()
    step(st, cli3, now=NOW + 600, balance_fn=lambda a: Decimal("10.5"), offers_fn=_offers_for(MINER, M2, M3))
    third = cli3.sessions()[0]["cmd"]
    assert third[third.index("--max-flop") + 1] == "5.175"


def test_priority_top_tries_the_first_configured_miners_before_the_rest(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setenv("FLOP_DIRECT_PRIORITY_TOP", "1")
    for k in range(3):
        cli = MultiCLI()
        st = {fd.KEY: {"miner_idx": k}}
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3))
        assert cli.miners() == [MINER]


def test_split_round_survives_the_compact_kv_copy():
    g = {"split_round": {"base": "28.7", "n": 2, "left": 1, "ts": NOW}, "rev": 3}
    assert fd.durable_view(g)["split_round"] == g["split_round"]
    st = {}
    assert fd.restore(st, fd.durable_view(g)) and st[fd.KEY]["split_round"]["left"] == 1


def test_high_paid_big_escrow_miner_goes_before_the_priority_top(monkeypatch, three_miners):
    # MINER đứng đầu danh sách (top 1) nhưng chỉ 2/10 PAID; M3 ngoài top trả 9/10 kênh cọc lớn -> M3 trước.
    monkeypatch.setenv("FLOP_DIRECT_PRIORITY_TOP", "1")
    def mk(paid, fail):
        return [_hce(100 + 60 * i) for i in range(paid)] + [_hce(2000 + 60 * i, "REFUNDED") for i in range(fail)]
    table = {MINER: mk(2, 8), M2: mk(4, 6), M3: mk(9, 1)}
    cli = MultiCLI()
    step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    assert cli.miners()[0] == M3


def test_paid_rate_counts_only_big_escrow_channels_when_asked():
    big = [{"openedAt": (NOW - 600) * 1000, "escrow": str(20 * 10 ** 18), "paymentStatus": "PAID"} for _ in range(4)]
    small = [{"openedAt": (NOW - 600) * 1000, "escrow": str(10 ** 17), "paymentStatus": "REFUNDED"} for _ in range(6)]
    assert fd.miner_paid_rate(big + small, NOW, min_escrow=Decimal("5")) == (4, 4)
    assert fd.miner_paid_rate(big + small, NOW) == (4, 10)


def test_escrow_split_ignores_a_zero_round_left_from_an_empty_wallet(monkeypatch, three_miners):
    # 12/12 07:56Z: vòng gốc 0 (ví trống lúc tạo) được dùng tiếp sau khi faucet cấp -> dồn cả 54.878 vào một kênh.
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.delenv("FLOP_DIRECT_ESCROW_SPLIT", raising=False)
    st = {fd.KEY: {"split_round": {"base": "0", "n": 2, "left": 2, "ts": NOW - 600}}}
    cli = MultiCLI()
    step(st, cli, balance_fn=lambda a: Decimal("55.5"), offers_fn=_offers_for(MINER, M2, M3))
    cmd = cli.sessions()[0]["cmd"]
    assert cmd[cmd.index("--max-flop") + 1] == "27.675"
    assert st[fd.KEY]["split_round"]["base"] == "55.35" and st[fd.KEY]["split_round"]["left"] == 1


def test_escrow_split_new_money_starts_a_new_round(monkeypatch, three_miners):
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.delenv("FLOP_DIRECT_ESCROW_SPLIT", raising=False)
    st = {fd.KEY: {"split_round": {"base": "10", "n": 2, "left": 1, "ts": NOW - 600}}}
    cli = MultiCLI()
    step(st, cli, balance_fn=lambda a: Decimal("100.5"), offers_fn=_offers_for(MINER, M2, M3))
    cmd = cli.sessions()[0]["cmd"]
    assert cmd[cmd.index("--max-flop") + 1] == "50.175"


def test_fee_ceiling_defaults_to_80x_and_reaches_the_session_run(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_FEE_PATCH", "fallback")
    monkeypatch.delenv("FLOP_DIRECT_MAX_FEE_MULTIPLIER", raising=False)
    monkeypatch.delenv("FLOP_DIRECT_CLI", raising=False)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    assert fd.max_fee_multiplier() == 80
    msg = "direct session open refused: chain fee multiplier 61.2x exceeds ceiling 50x"
    refused = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": msg}))

    class FeeCLI(MultiCLI):
        def __call__(self, cmd, env, timeout):
            if "session" in cmd and "FLOP_MAX_FEE_MULTIPLIER" not in env:
                self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
                return refused                      # CLI thường (trần 50x) từ chối
            return super().__call__(cmd, env, timeout)
    cli, logs = FeeCLI(), []
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3), log=logs.append)
    first, second = cli.sessions()[0]["env"], cli.sessions()[1]["env"]
    assert "FLOP_MAX_FEE_MULTIPLIER" not in first                       # lần đầu: trần phí 50x như trước
    assert first["FLOP_TURN_TIMEOUT_MS"] == "300000" and second["FLOP_TURN_TIMEOUT_MS"] == "300000"
    assert second["NODE_OPTIONS"] == "--import=/work/" + fd.FEE_HOOK_FILE and second["FLOP_MAX_FEE_MULTIPLIER"] == "80"
    assert r["opened"] == 1 and len(cli.sessions()) == 2 and any("SDK nâng trần" in x for x in logs)
    cmd = cli.sessions()[0]["cmd"]
    if cmd[0] == "docker":
        assert "NODE_OPTIONS" in cmd and "FLOP_MAX_FEE_MULTIPLIER" in cmd


def test_normal_fee_runs_the_cli_without_the_sdk_patch(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_FEE_PATCH", "fallback")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    cli = MultiCLI()
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3))
    env = cli.sessions()[0]["env"]
    assert r["opened"] == 1 and len(cli.sessions()) == 1 and "FLOP_MAX_FEE_MULTIPLIER" not in env
    assert env["FLOP_TURN_TIMEOUT_MS"] == "300000" and env["NODE_OPTIONS"].endswith(fd.FEE_HOOK_FILE)   # mọi phiên: chờ lượt 300 s


def test_every_session_runs_the_patched_sdk_by_default(monkeypatch, three_miners):
    monkeypatch.delenv("FLOP_DIRECT_FEE_PATCH", raising=False)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    cli = MultiCLI()
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3))
    env = cli.sessions()[0]["env"]
    assert r["opened"] == 1 and len(cli.sessions()) == 1
    assert env["FLOP_MAX_FEE_MULTIPLIER"] == "80" and env["FLOP_TURN_TIMEOUT_MS"] == "300000"
    assert env["NODE_OPTIONS"].endswith(fd.FEE_HOOK_FILE)


def test_turn_timeout_off_keeps_the_plain_cli(monkeypatch, three_miners, tmp_path):
    monkeypatch.setenv("FLOP_DIRECT_FEE_PATCH", "fallback")
    monkeypatch.setenv("FLOP_DIRECT_TURN_TIMEOUT_MS", "60000")
    assert fd.turn_timeout_ms() == 0 and fd.turn_timeout_env(str(tmp_path), "/work") == {}
    monkeypatch.setenv("FLOP_DIRECT_TURN_TIMEOUT_MS", "9999999")
    assert fd.turn_timeout_ms() == 600000
    monkeypatch.setenv("FLOP_DIRECT_TURN_TIMEOUT_MS", "0")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    cli = MultiCLI()
    step({}, cli, offers_fn=_offers_for(MINER, M2, M3))
    env = cli.sessions()[0]["env"]
    assert "NODE_OPTIONS" not in env and "FLOP_TURN_TIMEOUT_MS" not in env


def test_fee_ceiling_off_and_clamped(monkeypatch, tmp_path):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FEE_MULTIPLIER", "50")
    assert fd.max_fee_multiplier() == 0 and fd.fee_ceiling_env(str(tmp_path), "/work") == {}
    monkeypatch.setenv("FLOP_DIRECT_MAX_FEE_MULTIPLIER", "500")
    assert fd.max_fee_multiplier() == 100
    monkeypatch.setenv("FLOP_DIRECT_MAX_FEE_MULTIPLIER", "80")
    env = fd.fee_ceiling_env(str(tmp_path), str(tmp_path))
    assert (tmp_path / fd.FEE_HOOK_FILE).exists() and (tmp_path / fd.FEE_HOOK_LOADER).exists()
    assert env["NODE_OPTIONS"] == f"--import={tmp_path}/{fd.FEE_HOOK_FILE}"


def test_fee_multiplier_refusal_pauses_the_wallet_not_the_miner(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_FEE_PATCH", "fallback")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "4")
    msg = "direct session open refused: chain fee multiplier 51.3x exceeds ceiling 50x"
    bad = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": msg}))
    cli = MultiCLI(by_miner={MINER: bad, M2: bad, M3: bad})
    st = {}
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3))
    g = st[fd.KEY]
    assert r["outcome"] == "fee_high" and len(cli.sessions()) == 2          # CLI thường rồi SDK vá trần: cùng từ chối
    assert g["wait_why"] == "chain fee multiplier above ceiling" and g["wait_until"] == NOW + fd.FEE_HIGH_BACKOFF_SEC
    assert not any(int(v.get("wait_until") or 0) > NOW for v in g.get("miners", {}).values())


def test_one_shot_reset_clears_miners_penalized_by_fee_refusals():
    st = {fd.KEY: {"miners": {MINER: {"wait_until": NOW + 3000, "wait_why": "SESSION_FAILED", "fail_streak": 1}}}}
    cli = CLI()
    step(st, cli)
    assert st[fd.KEY][fd.FEE_RESET_TAG] == 1 and len(cli.sessions()) == 1


def test_parallel_runs_two_sessions_at_once_with_two_miners(monkeypatch, three_miners):
    import threading
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    monkeypatch.delenv("FLOP_DIRECT_ESCROW_SPLIT", raising=False)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    both = threading.Barrier(2, timeout=5)        # chỉ qua được khi HAI phiên cùng đang chạy

    class Par(MultiCLI):
        def __call__(self, cmd, env, timeout):
            if "session" in cmd:
                both.wait()
            return super().__call__(cmd, env, timeout)
    cli, logs, st = Par(), [], {}
    r = step(st, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2, M3), log=logs.append,
             prompts=["Q one?", "Q two?"])
    runs = [c["cmd"] for c in cli.sessions()]
    assert r["outcome"] == "opened" and r["opened"] == 2 and len(set(cli.miners())) == 2
    assert sorted(x[x.index("--max-flop") + 1] for x in runs) == ["20", "20"]
    assert "attempt" not in st[fd.KEY] and len(st[fd.KEY]["pending"]) == 2
    assert any("song song phiên 2/2" in x for x in logs)
    prompts = [x[x.index("--prompt") + 1] for x in runs]
    assert len(set(prompts)) == 2


def test_parallel_handles_a_failed_and_an_ok_session(monkeypatch, three_miners):
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    bad = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "miner refused"}))
    cli, st = MultiCLI(by_miner={MINER: bad}), {}
    r = step(st, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2, M3))
    assert len(cli.sessions()) == 3 and r["opened"] == 2           # phiên lỗi -> thử miner thứ ba
    assert int(st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_until"]) > NOW


def test_a_finished_parallel_session_is_handled_while_the_bot_still_watches_for_slots(monkeypatch, three_miners):
    """27/12 11:32Z: lệnh mở kênh hết hạn trong hàng chờ, bot canh chỗ tới hết 8 phút mới xử lý và không hỏi lại miner còn chỗ."""
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "3")
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "300")
    monkeypatch.setattr(fd, "_sleep", lambda s: time.sleep(0.01))
    dropped = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED",
                                  "message": "Transaction outcome unconfirmed (Invalid, 0xab); reconcile finalized state"}))

    class Once(MultiCLI):
        def __call__(self, cmd, env, timeout):
            if "session" in cmd and not self.sessions():
                self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
                return dropped
            return super().__call__(cmd, env, timeout)

    def ask(ep):
        if "m1." in ep:
            return [offer(min_escrow=10 ** 18)]
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    cli, logs, st = Once(), [], {}
    r = step(st, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_no_indexer, request_offer_fn=ask, log=logs.append,
             prompts=["a", "b", "c"])
    text = "\n".join(logs)
    assert cli.miners()[:2] == [MINER, MINER] and r["opened"] >= 1, text           # cùng lượt, cùng miner, lần sau mở được
    assert "hỏi lại miner này trong lượt" in text
    end = text.find("không miner nào có chỗ")
    assert end < 0 or text.find("không kịp vào block") < end, text
    assert not mst(st).get("own_fail") and not mst(st).get("fail_streak")


def test_attempt_list_from_a_killed_parallel_run_marks_both_miners():
    st = {fd.KEY: {"attempt": [{"ts": NOW - 600, "network": "testnet", "miner": MINER, "escrow": "20", "span": 3000},
                               {"ts": NOW - 590, "network": "testnet", "miner": M2, "escrow": "20", "span": 3000}]}}
    alerts = []
    step(st, CLI(), alerts=alerts)
    ms = st[fd.KEY]["miners"]
    assert int(ms[fd._mkey(MINER)]["unknown_until"]) > NOW and int(ms[fd._mkey(M2)]["unknown_until"]) > NOW
    assert sum("NGẮT giữa phiên" in a for a in alerts) == 2


def test_mid_run_does_not_reread_channels_when_recovery_is_off(monkeypatch, three_miners):
    """FLOP_DIRECT_RECOVER=0: giữa lượt không đọc lại kênh treo (không gửi gì được), bước tick (faucet) vẫn chạy."""
    import threading
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_RECOVER", "0")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setattr(fd, "MID_RECOVER_POLL_SEC", 0.01)
    ticks, enough = [], threading.Event()

    def tick():
        ticks.append(1)
        if len(ticks) >= 20:
            enough.set()

    class Par(MultiCLI):
        reads = []

        def __call__(self, cmd, env, timeout):
            if "--entrypoint" in cmd:
                self.reads.append(env.get("FLOP_RECOVER_CHANNELS"))
                return 0, json.dumps({"done": True}), ""
            if "session" in cmd:
                assert enough.wait(5)
            return super().__call__(cmd, env, timeout)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    t = [1000.0]

    def clock():
        t[0] += 60
        return t[0]
    st = {fd.KEY: {"pending": [{"channel": "0x" + "ab" * 32, "ts": NOW - 3000, "network": "testnet", "miner": M3,
                                "max_flop": "12", "error": "quá 2820s", "rec_at": NOW}]}}
    cli = Par()
    r = step(st, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2),
             prompts=["Q one?", "Q two?"], clock=clock, tick_fn=tick)
    assert r["opened"] == 2 and len(ticks) >= 20 and cli.reads == []


def test_parallel_wait_recovers_expired_channel_mid_run(monkeypatch, three_miners):
    """Lượt song song dài không còn giữ cọc kênh treo khác: trong lúc chờ, agent thử timeout kênh đã quá hạn."""
    import threading
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setattr(fd, "MID_RECOVER_POLL_SEC", 0.01)
    recovered = threading.Event()
    old = "0x" + "ab" * 32

    class Par(MultiCLI):
        recover_calls = []

        def __call__(self, cmd, env, timeout):
            if "--entrypoint" in cmd:
                self.recover_calls.append(env.get("FLOP_RECOVER_CHANNELS"))
                recovered.set()
                return 0, "\n".join([json.dumps({"channel": old, "state": "open", "action": "timeout", "ok": True,
                                                 "tx": "0xt9", "refunded": "1"}), json.dumps({"done": True})]), ""
            if "session" in cmd:
                assert recovered.wait(5)                     # phiên chỉ xong SAU khi đã lấy lại cọc kênh cũ
            return super().__call__(cmd, env, timeout)
    t = [1000.0]

    def clock():
        t[0] += 60
        return t[0]
    st = {fd.KEY: {"pending": [{"channel": old, "ts": NOW - 3000, "network": "testnet", "miner": M3,
                                "max_flop": "12", "error": "quá 2820s", "rec_at": NOW}]}}
    logs = []
    cli = Par()
    r = step(st, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2), log=logs.append,
             prompts=["Q one?", "Q two?"], clock=clock)
    assert r["opened"] == 2 and cli.recover_calls == [old]
    p = [x for x in st[fd.KEY]["pending"] if x["channel"] == old][0]
    assert p["rec_tx"] == "0xt9"
    assert any("giữa lượt: thử lấy lại escrow 1 kênh" in x for x in logs)



def test_expected_session_fees_are_held_back_so_wallet_stays_above_reserve(monkeypatch, three_miners):
    """Chừa 5 + phí dự kiến 1/phiên × 2 phiên: ví 40.15 -> mỗi phiên (40.15 - 5 - 2) / 2, sau phí ví vẫn còn >= 5."""
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "5")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_SPLIT", "2")
    cli, logs = MultiCLI(), []
    r = step({}, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2), log=logs.append)
    runs = [c["cmd"] for c in cli.sessions()]
    assert r["opened"] == 2
    assert sorted(x[x.index("--max-flop") + 1] for x in runs) == ["16.575", "16.575"]
    assert any("phí dự kiến 2" in x for x in logs)
    assert fd.config()[0]["fee_session"] == Decimal("1")



def test_preferred_miners_are_tried_before_miners_that_just_paid(monkeypatch, three_miners):
    """FLOP_DIRECT_PREFER_MINERS đứng trước cả miner vừa PAID với ví (nhóm 1)."""
    monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", M3[:8])
    st = {fd.KEY: {"miners": {fd._mkey(MINER): {"last_used": NOW - 100, "own_ok": 3, "last_ok": NOW - 100}}}}
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3))
    assert cli.miners()[0] == M3


def test_failed_parallel_session_is_replaced_while_the_other_still_runs(monkeypatch, three_miners):
    """Phiên song song hỏng ngay -> mở phiên thay thế với miner thứ ba trong lúc phiên kia còn chạy."""
    import threading
    _escrow_all(monkeypatch, per_day="1000")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setattr(fd, "MID_RECOVER_POLL_SEC", 0.01)
    third_started = threading.Event()
    bad = (1, "", json.dumps({"ok": False, "code": "SESSION_FAILED", "message": "miner refused"}))

    class Par(MultiCLI):
        def __call__(self, cmd, env, timeout):
            if "session" in cmd:
                miner = cmd[cmd.index("--miner") + 1]
                if miner == M3:
                    third_started.set()
                elif miner != MINER:
                    assert third_started.wait(5)        # phiên này chỉ xong SAU khi phiên thay thế đã mở
            return super().__call__(cmd, env, timeout)
    cli = Par(by_miner={MINER: bad})
    r = step({}, cli, balance_fn=lambda a: Decimal("40.15"), offers_fn=_offers_for(MINER, M2, M3))
    assert third_started.is_set() and r["opened"] == 2 and len(cli.sessions()) == 3



def test_overloaded_miner_with_recent_refunds_is_skipped(monkeypatch, three_miners):
    table = {MINER: [_hch(300, "REFUNDED"), _hch(600, "REFUNDED"), _hch(900)],     # 2 hoàn tiền > 1 PAID trong 1 giờ
             M2: [_hch(300), _hch(600)], M3: [_hch(400)]}
    cli, logs = MultiCLI(), []
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", MINER[:8])
    step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), log=logs.append)
    assert MINER not in cli.miners() and any("đang quá tải" in x for x in logs)
    monkeypatch.setenv("FLOP_DIRECT_RECENT_FAIL_CHECK", "off")
    cli = MultiCLI()
    step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table))
    assert cli.miners() == [MINER]


def test_slow_info_proof_marks_the_miner_busy(monkeypatch):
    clock = iter([100.0, 107.5])
    monkeypatch.setattr(fd.time, "monotonic", lambda: next(clock))
    why = fd.miner_ready("https://m.example", MINER, model="qwen/qwen3-8b", genesis=GEN,
                         post=lambda u, b, t: (200, _proof()))
    assert "chậm 7.5s" in why
    monkeypatch.setenv("FLOP_DIRECT_READY_SLOW_SEC", "0")
    clock = iter([100.0, 107.5])
    assert fd.miner_ready("https://m.example", MINER, model="qwen/qwen3-8b", genesis=GEN,
                          post=lambda u, b, t: (200, _proof())) == ""


def test_session_info_check_reads_calibration_and_speed():
    def g(d, status=200):
        return lambda url, t: (status, d)
    ok = {"is_ready": True, "calibration": {"ready": True, "currentBlock": 10, "expiresAt": 99, "capGflopsPerSec": 5000}}
    assert fd.miner_info_check("https://m", "qwen/qwen3-32b-fp8", 1024, get=g(ok)) == ""
    assert "is_ready" in fd.miner_info_check("https://m", "", 1024, get=g({"is_ready": False}))
    assert "chưa sẵn sàng" in fd.miner_info_check("https://m", "", 1024,
                                                   get=g({"calibration": {"ready": False, "state": "pending"}}))
    assert "hết hạn" in fd.miner_info_check("https://m", "", 1024,
                                            get=g({"calibration": {"ready": True, "currentBlock": 50, "expiresAt": 40}}))
    slow = {"calibration": {"ready": True, "capGflopsPerSec": 100}}         # 1024 x 64 / 100 = 655 s
    assert "655s" in fd.miner_info_check("https://m", "qwen/qwen3-32b-fp8", 1024, get=g(slow))
    assert fd.miner_info_check("https://m", "", 1024, get=g({}, 401)) == ""   # đòi ký tên: không chặn

    def boom(url, t):
        raise TimeoutError("x")
    assert fd.miner_info_check("https://m", "", 1024, get=boom) == ""


def test_offer_refusal_for_fee_or_capacity_is_a_short_skip():
    assert fd.offer_refusal_wait('HTTP 503 {"error":"fee multiplier 61.57x exceeds offer ceiling 50x"}')[0] == 6 * 3600
    assert fd.offer_refusal_wait('HTTP 503 {"error":"fee multiplier 161x exceeds offer ceiling 150x"}')[0] == 300
    assert fd.offer_refusal_wait('HTTP 503 {"offer_min_escrow": 1.0, "fee_multiplier": 61.6}')[0] == 300
    assert fd.offer_refusal_wait('HTTP 503 {"error":"no free capacity for another offer"}')[0] == 180
    assert fd.offer_refusal_wait('HTTP 503 {"error":"offer headroom guard: 14 free slot(s)"}')[0] == 180
    assert fd.offer_refusal_wait(None)[0] == 900


class _OfferResp:
    def __init__(self, status, body):
        self.status_code, self._b = status, body
        import json as _j
        self.text = _j.dumps(body)
        self.content = self.text.encode()

    def json(self):
        return self._b


def test_request_offer_waits_out_a_short_busy_then_gets_the_offer():
    good = {"offer": {"minEscrow": "1"}, "minerSignature": "0xab"}
    seq = [_OfferResp(503, {"error": "no free capacity for another offer", "retry_after_seconds": 3}),
           _OfferResp(503, {"error": "miner_standby", "code": "miner_onchain_capacity_full", "retry_after_seconds": 5}),
           _OfferResp(200, good)]
    naps = []
    rows = fd.request_offer("https://m.example", post=lambda *a, **k: seq.pop(0), sleep=naps.append)
    assert rows == [good] and naps == [3, 5]


def test_request_offer_does_not_retry_fee_refusals_or_long_waits():
    calls = []

    def post(*a, **k):
        calls.append(1)
        return _OfferResp(503, {"error": "fee multiplier 61.5x exceeds offer ceiling 50x"})
    assert fd.request_offer("https://m1.example", post=post, sleep=lambda s: None) == [] and len(calls) == 1
    calls.clear()

    def post2(*a, **k):
        calls.append(1)
        return _OfferResp(503, {"error": "no free capacity for another offer", "retry_after_seconds": 120})
    assert fd.request_offer("https://m2.example", post=post2, sleep=lambda s: None) == [] and len(calls) == 1


def test_offer_refusal_wait_for_404_and_paused():
    assert fd.offer_refusal_wait('HTTP 404 {"error":"not found"}')[0] == 6 * 3600
    assert fd.offer_refusal_wait('HTTP 503 {"error":"miner_temporarily_paused"}')[0] == 300
    assert fd.offer_refusal_wait('HTTP 503 {"error":"miner_standby","code":"no_legal_capacity"}')[0] == 180


def test_prefer_tiers_split_on_pipe(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", "5AAAAAAA 5BBBBBBB | 5CCCCCCC |  | 5DDDDDDD")
    assert fd.prefer_tiers() == [("5AAAAAAA", "5BBBBBBB"), ("5CCCCCCC",), ("5DDDDDDD",)]
    assert fd.prefer_miners() == ("5AAAAAAA", "5BBBBBBB", "5CCCCCCC", "5DDDDDDD")
    tiers = fd.prefer_tiers()
    assert fd.prefer_tier("5CCCCCCCxyz", tiers) == 1 and fd.prefer_tier("5Zzzzzzz", tiers) == -1



def test_one_session_takes_balance_minus_reserve_and_fees_between_4_and_2000(monkeypatch):
    _escrow_all(monkeypatch, per_day="5000")
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_SPLIT", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "5")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    for bal, want in (("57.3", "51.3"), ("3000", "2000")):
        cli = CLI()
        r = step({}, cli, balance_fn=lambda a, b=bal: Decimal(b), offers=[offer(min_escrow=5 * 10 ** 17)])
        run = cli.sessions()[0]["cmd"]
        assert r["outcome"] == "opened" and run[run.index("--max-flop") + 1] == want
    cli = CLI()                                                        # 9.5 - 6 = 3.5 < tối thiểu 4: chờ faucet
    r = step({}, cli, balance_fn=lambda a: Decimal("9.5"), offers=[offer(min_escrow=5 * 10 ** 17)])
    assert r["outcome"] == "low_balance" and cli.sessions() == []


def test_unlock_min_lets_a_small_session_spend_what_the_faucet_asks(monkeypatch):
    _escrow_all(monkeypatch, per_day="5000")
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_SPLIT", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "5")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    monkeypatch.setenv("FLOP_DIRECT_MIN_SESSION_FLOP", "0.43")      # agent_cron đặt khi faucet báo agent_spend_missing
    cli = CLI()                                                        # 6.88 - 6 = 0.88: phiên mở khoá, ví còn > 5
    r = step({}, cli, balance_fn=lambda a: Decimal("6.88"), offers=[offer(min_escrow=5 * 10 ** 17)])
    run = cli.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and run[run.index("--max-flop") + 1] == "0.88"
    cli = CLI()                                                        # 6.3 - 6 = 0.3 < 0.43: vẫn chờ
    r = step({}, cli, balance_fn=lambda a: Decimal("6.3"), offers=[offer(min_escrow=1 * 10 ** 17)])
    assert r["outcome"] == "low_balance" and cli.sessions() == []


def test_low_fee_ceiling_miner_is_dropped_for_6h_unless_filter_off(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_MIN_MINER_FEE_CEILING", raising=False)
    wait, why = fd.offer_refusal_wait('HTTP 503 {"error":"fee multiplier 99.98x exceeds offer ceiling 50x"}')
    assert wait == 6 * 3600 and "50x" in why and "> 50x" in why
    monkeypatch.setenv("FLOP_DIRECT_MIN_MINER_FEE_CEILING", "0")
    assert fd.offer_refusal_wait('HTTP 503 {"error":"fee multiplier 99.98x exceeds offer ceiling 50x"}')[0] == 300
    monkeypatch.setenv("FLOP_DIRECT_MIN_MINER_FEE_CEILING", "80")
    assert fd.offer_refusal_wait('HTTP 503 {"error":"fee multiplier 99x exceeds offer ceiling 75x"}')[0] == 6 * 3600


# --- cổng chất lượng miner -------------------------------------------------------------------------------------------

def _gc(ago, pay="PAID", status=None):
    r = _hch(ago, pay)
    r["status"] = status or ("settled" if pay == "PAID" else "refunded")
    return r


def _good_rows(n=50, paid_every=1, first_ago=600):
    return [_gc(first_ago + 120 * i) for i in range(n)]


def test_miner_gate_passes_a_reliable_miner():
    assert fd.miner_gate(_good_rows(), NOW) == ("", 50, 50)
    # Kênh còn mở / LOCKED không tính là hoàn tất.
    rows = _good_rows() + [_hch(60, "LOCKED")]
    assert fd.miner_gate(rows, NOW)[0] == ""


def test_miner_gate_rejects_low_rate_timeouts_stale_and_thin_history():
    rows = _good_rows(44) + [_gc(6000 + 60 * i, "REFUNDED") for i in range(6)]       # 44/50 PAID = 88%
    why, p, n = fd.miner_gate(rows, NOW)
    assert "PAID 44/50" in why and (p, n) == (44, 50)
    rows = [_gc(300, "REFUNDED", "timedout")] + _good_rows(55, first_ago=900)       # 49/50 nhưng 1 timeout gần nhất
    assert "hết giờ" in fd.miner_gate(rows, NOW)[0]
    rows = [_gc(200, "LOCKED", "expired")] + _good_rows(55, first_ago=900)
    assert "hết giờ" in fd.miner_gate(rows, NOW)[0]
    rows = [_gc(4000 + 60 * i) for i in range(50)]                                   # PAID cũ hơn 60 phút
    assert "PAID gần nhất" in fd.miner_gate(rows, NOW)[0]
    rows = [dict(_gc(4000 + 60 * i), settledAt=(NOW - 300) * 1000) for i in range(50)]  # mở lâu nhưng mới thanh toán
    assert fd.miner_gate(rows, NOW)[0] == ""
    assert "mới 10 kênh" in fd.miner_gate(_good_rows(10), NOW)[0]
    # Timeout cũ hơn 10 kênh hoàn tất gần nhất không chặn.
    rows = _good_rows(12) + [_gc(5000, "REFUNDED", "timedout")] + _good_rows(40, first_ago=6000)
    assert fd.miner_gate(rows, NOW)[0] == ""


def test_quality_gate_skips_failing_miners_and_ranks_by_network_rate(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_QUALITY_GATE", "on")
    best = _good_rows()                                                              # 50/50
    ok96 = _good_rows(48) + [_gc(9000, "REFUNDED"), _gc(9100, "REFUNDED")]         # 48/50
    bad = [_gc(300, "REFUNDED", "timedout")] + _good_rows(55, first_ago=900)
    table = {MINER: ok96, M2: bad, M3: best}
    cli, logs = MultiCLI(), []
    step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), log=logs.append)
    assert cli.miners()[0] == M3
    st = {}
    for k in range(3):
        cli = MultiCLI()
        step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_health_fn(table), now=NOW + 600 * k,
             log=logs.append)
        assert M2 not in cli.miners()
    assert any("cổng chất lượng: 2/3 miner đạt" in x and M2[:8] not in x for x in logs)
    # Chỉ còn miner không đạt -> không mở phiên, log lý do.
    cli, logs = MultiCLI(), []
    step({}, cli, offers_fn=_offers_for(M2), miner_channels_fn=_health_fn(table), log=logs.append)
    assert cli.miners() == []
    assert any("không qua cổng chất lượng" in x and "hết giờ" in x for x in logs)


def test_quality_gate_blocks_everyone_without_evidence(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_QUALITY_GATE", "on")

    def boom(m):
        raise RuntimeError("explorer down")
    cli = MultiCLI()
    r = step({}, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=boom)
    assert cli.miners() == [] and r["outcome"] != "opened"
    # Kết quả cổng đã lưu còn hạn -> vẫn dùng được khi explorer lỗi.
    st = {fd.KEY: {"miners": {fd._mkey(M2): {"gate": ["", 50, 50, NOW - 300]}}}}
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=boom)
    assert cli.miners() == [M2]



# --- đề dài / cọc nhỏ / nhiều token (16/12) -------------------------------------------------------------------------

def test_long_prompts_are_about_1500_words_and_distinct():
    import long_prompts as lp
    ps = lp.build_all(NOW, extras=["Q one?", "Q two?"])
    assert len(ps) == len(lp.TOPICS) and len(set(ps)) == len(ps)
    assert all(1400 <= len(p.split()) <= 1700 for p in ps)
    assert "Additional focus: Q one?" in ps[0] and "twelve numbered sections" in ps[0]


def test_long_prompts_by_size_are_120kb_distinct_and_cite_cases(monkeypatch):
    import long_prompts as lp
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "120000")
    ps = lp.build_all(NOW, extras=["Q one?"])
    assert len(ps) == len(lp.TOPICS) and len(set(ps)) == len(ps)
    assert all(118000 <= len(p) <= 120000 for p in ps)
    assert "Case 1." in ps[0] and "[Case 12]" in ps[0] and ps[0].endswith(lp.INSTRUCTIONS)
    assert all(lp.PARAGRAPHS[0] in p for p in ps)                    # đủ mọi đoạn nền một lần
    assert lp.build(0, NOW) != lp.build(0, NOW + 3600)               # giờ khác -> hồ sơ khác
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "999999")
    assert lp.target_bytes() == 200000
    monkeypatch.delenv("FLOP_DIRECT_LONG_PROMPT_BYTES")
    assert lp.target_bytes() == 0 and 1400 <= len(lp.build(0, NOW).split()) <= 1700


def test_long_prompt_reaches_the_cli_and_slow_miners_are_skipped(monkeypatch):
    import long_prompts as lp
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "2")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "8192")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "qwen/qwen3-14b")
    long_p = lp.build(0, NOW)
    cli = CLI()
    r = step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: 50000.0, prompts=[long_p])
    run = cli.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and run[run.index("--max-flop") + 1] == "2"
    assert run[run.index("--prompt") + 1] == long_p[:fd.prompt_max_chars()] and len(long_p) > 4000
    assert run[run.index("--max-tokens") + 1] == "8192"
    logs, cli = [], CLI()
    r = step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: 30.0, prompts=[long_p],
             log=logs.append)
    assert cli.sessions() == [] and any("chỉ kịp" in x and "đề dài" in x for x in logs)


def test_unknown_capacity_does_not_skip_or_shrink(monkeypatch):
    # 19/12: explorer lỗi -> không có cap -> trước đây dùng 10 GFLOP/s, "chỉ kịp 16 token" và bỏ miner.
    import long_prompts as lp
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "2")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    monkeypatch.setenv("FLOP_DIRECT_MODEL", "qwen/qwen3-14b")
    long_p = lp.build(0, NOW)
    logs, cli = [], CLI()
    r = step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: None, prompts=[long_p],
             log=logs.append)
    run = cli.sessions()[0]["cmd"]
    assert r["outcome"] == "opened" and run[run.index("--max-tokens") + 1] == "1024"
    assert not any("chỉ kịp" in x for x in logs)
    # Người dùng tự đặt công suất mặc định -> vẫn ước tính và loại như trước.
    monkeypatch.setenv("FLOP_DIRECT_DEFAULT_CAP_GFS", "10")
    logs, cli = [], CLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], miner_cap_fn=lambda m: None, prompts=[long_p],
         log=logs.append)
    assert cli.sessions() == [] and any("chỉ kịp" in x for x in logs)


def test_prompt_max_chars_and_turn_timeout_defaults(monkeypatch):
    assert fd.prompt_max_chars() == 24000 and fd.turn_timeout_ms() == 300000
    monkeypatch.setenv("FLOP_DIRECT_PROMPT_MAX_CHARS", "999999")
    assert fd.prompt_max_chars() == 200000


def test_parallel_small_fixed_escrow_holds_fee_for_every_session(monkeypatch, three_miners):
    # Cọc cố định 2, phí 1/phiên, chừa 5: số dư 12.5 -> khả dụng 12.5-5-1 = 6.5 cho phiên 1 (2), còn 4.5; phiên 2 giữ
    # thêm phí 1 -> 1.5 < 2 -> không mở phiên 3. Ví sau 2 phiên + 2 phí còn 12.5-4-2 = 6.5 >= mức chừa 5.
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "2")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "5")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "4")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "4")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    cli = MultiCLI()
    r = step({}, cli, balance_fn=lambda a: Decimal("12.5"), offers_fn=_offers_for(MINER, M2, M3),
             prompts=["Q one?", "Q two?", "Q three?"])
    assert r["opened"] == 2 and len(cli.sessions()) == 2


def test_fee_multiplier_read_over_https_stops_the_run_before_the_cli(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MAX_FEE_MULTIPLIER", "100")
    logs, cli, st = [], CLI(), {}
    r = step(st, cli, rpc_ready_fn=lambda: "", fee_mult_fn=lambda: 120.4, log=logs.append)
    assert r["outcome"] == "fee_high" and cli.sessions() == []
    assert any("120.4x > trần 100x" in x for x in logs)
    assert st[fd.KEY]["wait_why"] == "fee multiplier high"
    logs, cli = [], CLI()
    r = step({}, cli, rpc_ready_fn=lambda: "", fee_mult_fn=lambda: 87.25, log=logs.append)
    assert r["outcome"] == "opened" and any("hệ số phí chain (HTTPS): 87.2x, trần 100x" in x for x in logs)
    cli = CLI()                                                          # đọc lỗi -> không chặn (SDK vẫn tự kiểm)
    r = step({}, cli, rpc_ready_fn=lambda: "", fee_mult_fn=lambda: (_ for _ in ()).throw(RuntimeError("x")))
    assert r["outcome"] == "opened"


def test_agent_reads_fee_multiplier_and_balance_from_chain():
    import agent_cron as ac
    raw = (int(87.5 * 10 ** 18)).to_bytes(16, "little").hex()
    seen = []

    def call(m, p):
        seen.append((m, p))
        return "0x" + raw
    assert ac.direct_rpc_fee_multiplier(call) == 87.5
    assert seen == [("state_getStorage", [ac._NEXT_FEE_MULT_KEY])]
    assert ac.direct_rpc_fee_multiplier(lambda m, p: None) is None


class LaunchCLI(CLI):
    """CLI giả cho kênh nhiều lượt: `launch` ghi journal (như SDK) vào HOME của thư mục tạm và in dòng của mt_agent."""

    def __init__(self, channels=(CH,), turns=3, state="closed", fail_first=None, rc=0, error=None, note=None, err=""):
        super().__init__()
        self.note, self.err = note, err
        self.channels, self.turns, self.state, self.fail_first, self.rc = list(channels), turns, state, fail_first, rc
        self.error = error

    def __call__(self, cmd, env, timeout):
        if "launch" not in cmd:
            return super().__call__(cmd, env, timeout)
        self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
        if self.fail_first:
            msg, self.fail_first = self.fail_first, None
            return 1, "", f"Error: {msg}"
        work = cmd[cmd.index("-v") + 1].split(":")[0]
        name = cmd[cmd.index("--agent-name") + 1]
        jd = os.path.join(work, "home", name, ".flop", "agents", "wallet", name)
        os.makedirs(jd, exist_ok=True)
        with open(os.path.join(jd, "spend-x.json"), "w") as f:
            json.dump({"version": 1, "channels": [{"channel": c, "state": self.state, "escrow": "500000000000000000",
                                                   "turns": self.turns, "miner": MINER, "sessionSeed": "ab" * 32,
                                                   **({"note": self.note} if self.note else {})}
                                                  for c in self.channels]}, f)
        lines = [json.dumps({"mt": 1, "ev": "turn", "i": i + 1, "completion_tokens": 2048}) for i in range(self.turns)]
        lines.append(json.dumps({"mt": 1, "ev": "done", "turns": self.turns, "error": self.error}))
        return self.rc, "\n".join(lines) + "\nFLOP session closed: lifetime debit 1 atoms", self.err

    def sessions(self):
        return [c for c in self.calls if "launch" in c["cmd"]]


_ALLOWANCE = "calibrated allowance cannot cover the verified work; left for timeout refund"


@pytest.mark.parametrize("note,err,blamed", [
    (_ALLOWANCE, "", False),                                                  # phiên của mình hết giờ chờ
    (_ALLOWANCE, "[settle-wait] hạn mức của miner đang là 0 Gn/block — chờ miner gia hạn", True),
    (_ALLOWANCE, "[settle-wait] miner đã bỏ chỗ của kênh (dropCapacityReservation) — không quyết toán được nữa, thôi chờ", True),
    ("turn failed: WebSocket is not connected\nFailed WS Request; left for timeout refund", "", False),
    ("turn failed: https://m/session/turn → 500 session inference deadline exceeded; left for timeout refund", "", True)])
def test_an_orphan_from_our_side_is_not_held_against_the_miner(monkeypatch, note, err, blamed):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st, logs = {}, []
    step(st, LaunchCLI(state="orphaned", note=note, err=err), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"],
         log=logs.append)
    s, p = mst(st), next(p for p in st[fd.KEY]["pending"] if p["channel"] == CH)
    assert p["error"] == fd.MT_ORPHAN_ERR                                      # cọc vẫn chờ lấy lại như cũ
    assert bool(s.get("own_hist")) is blamed and fd.own_cooldown(s, NOW + 60) is blamed
    assert bool(p.get("no_blame")) is not blamed
    assert (s.get("wait_until") == NOW + fd.OWN_ORPHAN_WAIT_SEC) is not blamed
    assert any("do phía mình" in x for x in logs) is not blamed


def test_late_settlement_clears_the_failure_noted_for_that_channel(monkeypatch):
    """SDK hết chờ "miner's settlement did not finalize", miner chốt sau đó: kênh PAID thì không còn bị tính là lần hỏng."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st, logs = {}, []
    note = "cooperative close outcome unknown (timeout; the miner's settlement did not finalize); left for timeout refund"
    step(st, LaunchCLI(state="orphaned", note=note), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    s = mst(st)
    assert s["own_hist"] == [[NOW, 0]] and fd.own_cooldown(s, NOW + 3600)         # chưa rõ kết cục: vẫn nghỉ miner
    s["own_hist"].insert(0, [NOW - 7200, 0])                                      # lần hỏng của kênh KHÁC phải còn
    monkeypatch.setenv("FLOP_DIRECT_ENABLED", "off")
    step(st, LaunchCLI(), explorer={CH: paid()}, now=NOW + 3600, log=logs.append)
    assert mst(st)["own_hist"] == [[NOW - 7200, 0], [NOW + 3600, 1]]
    assert any("chốt muộn" in x for x in logs), logs
    assert fd.own_unnote_fail({}, MINER, NOW) is False and fd.own_unnote_fail(st[fd.KEY]["miners"], MINER, None) is False


def test_multiturn_runs_launch_and_books_every_channel(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "2048")
    ch2 = "0x" + "c" * 64
    logs, st, cli = [], {}, LaunchCLI(channels=(CH, ch2), turns=9)
    r = step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], log=logs.append, prompts=["Q one?", "Q two?"])
    run = cli.sessions()[0]
    cmd, env = run["cmd"], run["env"]
    assert r["outcome"] == "opened" and r["channel"] == CH
    assert cmd[cmd.index("launch") + 1] == "claude" and "--pay" in cmd and "session" not in cmd
    for opt in ("--budget-flop", "--max-channel-flop", "--top-up-flop"):
        assert cmd[cmd.index(opt) + 1] == "1"
    assert cmd[cmd.index("--max-tokens") + 1] == "2048" and cmd[cmd.index("--indexer") + 1].startswith("http://127.0.0.1:")
    assert "--network" in cmd and cmd[cmd.index("--network", cmd.index("--network") + 1) + 1] == "testnet"
    assert env["FLOP_MT_TURNS"] == "3" and env["FLOP_MT_MAX_TOKENS"] == "2048" and env["PATH"].startswith("/work/bin:") and env["HOME"].startswith("/work/home/mt-")
    assert env["FLOP_MT_GUARD"] == "1" and "--import=/work/flop_fee_ceiling.mjs" in env["NODE_OPTIONS"]
    assert env["FLOP_MT_MAX_SEC"] == "600" and "MT_NODE_IMPORT" not in env
    assert not any("chmod" in c["cmd"] for c in cli.calls)                # SDK đòi thư mục ví 0700
    assert "host" == cmd[cmd.index("--network") + 1]                       # docker mạng host (relay loopback)
    pend = [p["channel"] for p in st[fd.KEY]["pending"]]
    assert pend == [CH, ch2]
    assert any("9 lượt" in x and "18432 token" in x for x in logs), logs
    assert not any("ab" * 32 in x for x in logs)                           # không in sessionSeed


def test_multiturn_no_channel_is_a_clean_refusal_and_catalog_flake_retries(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    cli = LaunchCLI(fail_first="model qwen/qwen3-14b is not in https://gateway.testnet.flop.network/v1/models right now")
    r = step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)])
    assert r["outcome"] == "opened" and len(cli.sessions()) == 2
    cli = LaunchCLI(channels=())
    st = {}
    r = step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)])
    assert r["outcome"] != "opened" and not st[fd.KEY].get("pending")


@pytest.mark.parametrize("msg", ["the live model catalog is malformed",
                                 "the live model catalog at https://gw.example/v1/models answered HTTP 503"])
def test_broken_gateway_catalog_is_retried_and_never_blamed_on_the_miner(monkeypatch, msg):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    cli = LaunchCLI(fail_first=msg)
    assert step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)])["outcome"] == "opened" and len(cli.sessions()) == 2

    class Down(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            self.fail_first = msg
            return super().__call__(cmd, env, timeout)
    logs, st, cli = [], {}, Down()
    r = step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], log=logs.append)
    g = st[fd.KEY]
    m = g["miners"][fd._mkey(MINER)]
    assert r["outcome"] == "catalog_down" and len(cli.sessions()) == 4, logs        # 1 lần + 3 lần thử lại
    assert not g.get("pending") and not float(g["day"]["escrow"]) and g["wait_until"] == NOW + fd.CATALOG_BACKOFF_SEC
    assert not m.get("fail_streak") and not m.get("wait_until") and not m.get("own_fail"), m
    assert any("không phạt miner" in x for x in logs)


def test_sdk_hook_reloads_a_truncated_gateway_catalog(tmp_path):
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    js = tmp_path / "t.mjs"
    js.write_text('''import http from "node:http";
const good = JSON.stringify({ data: [{ id: "m" }] });
let plan = [], hits = 0;
const srv = http.createServer((q, r) => {
  hits++; const p = plan.shift() ?? "ok";
  if (p === "ok") return r.end(good);
  if (p === "cut") { r.writeHead(200, { "content-length": 999 }); r.write(good.slice(0, 9)); return setTimeout(() => r.destroy(), 20); }
  r.writeHead(p).end("no");
}).listen(0, "127.0.0.1", async () => {
  const out = [];
  for (const [path, c] of [["/v1/models", ["cut", 503]], ["/v1/models", [404]], ["/v1/models", [502, 502, 502, 502]], ["/other", [503]]]) {
    plan = [...c]; hits = 0;
    const r = await fetch(`http://127.0.0.1:${srv.address().port}${path}`, { signal: AbortSignal.timeout(20000) });
    out.push([r.status, hits, r.ok ? (await r.json()).data.length : 0]);
  }
  console.log(JSON.stringify(out)); process.exit(0);
});
''')
    r = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", str(js)], capture_output=True, text=True, timeout=60,
                       env={"PATH": os.environ["PATH"], "FLOP_MT_GUARD": "1", "FLOP_CATALOG_RETRY_MS": "10"})
    assert json.loads(r.stdout) == [[200, 3, 1], [404, 1, 0], [502, 4, 0], [503, 1, 0]], r.stderr
    assert r.stderr.count("tải lại 1/3") == 2 and "nội dung hỏng" in r.stderr


@pytest.mark.parametrize("msg,hold", [
    ("FLOP turn failed: no miner-signed offer or pinned enclave key to bind a bare open", 15 * 60),
    ("FLOP turn failed: info proof refused: HTTP 502", 15 * 60),
    ("the live catalog has no unique price for miner X on qwen/qwen3-14b; it is not admitted for this model", 6 * 3600)])
def test_pre_open_refusal_skips_to_next_miner_without_penalty(monkeypatch, three_miners, msg, hold):
    # 20/12: miner/catalog từ chối trước khi có kênh -> tạm bỏ miner đó, mở ngay miner kế tiếp trong lượt; không chuỗi
    # lỗi, không cầu dao, không ghi lần hỏng của ví.
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    logs, st = [], {}

    class Fail2(LaunchCLI):                     # catalog vẫn từ chối ở lần thử lại
        n = 0

        def __call__(self, cmd, env, timeout):
            if "launch" in cmd and self.n < 2:
                self.n += 1
                self.fail_first = msg
            return super().__call__(cmd, env, timeout)

    cli = Fail2()
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), log=logs.append)
    assert r["outcome"] == "opened"
    sessions = cli.sessions()
    failed = [m for m in (MINER, M2, M3) if fd._mkey(m) in st[fd.KEY]["miners"]
              and st[fd.KEY]["miners"][fd._mkey(m)].get("wait_until")]
    assert len(failed) == (1 if "not admitted" in msg else 2)
    for x in failed:
        ms = st[fd.KEY]["miners"][fd._mkey(x)]
        assert ms["wait_until"] - NOW == hold and not ms.get("fail_streak") and not ms.get("own_fail")
    assert not (st[fd.KEY].get("fail_run") or {}).get("n")
    assert any("thử miner kế tiếp" in x and "không mất cọc" in x for x in logs)
    # "not admitted": thử lại catalog đúng 1 lần (2 lần launch cho miner đó) rồi mở miner kế; lỗi khác: 1 lần rồi
    # miner kế (lần launch thứ 2 cũng lỗi, nên miner thứ hai cũng bị bỏ và miner thứ ba mở).
    assert len(sessions) == 3


def test_sdk_hook_waits_until_the_miner_has_exactly_one_price(tmp_path):
    """22/12: 54/180 phiên hỏng vì giá của miner vắng khỏi danh mục đúng lúc CLI đọc."""
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    js = tmp_path / "t.mjs"
    js.write_text('''import http from "node:http";
const [ME, OTHER] = process.env.ADDRS.split(",");
const cat = (l) => JSON.stringify({ data: [{ id: "m1", "x-flop": { price_sources: l.map((a) => ({ miner_address: a })) } }] });
let plan = [], hits = 0;
http.createServer((q, r) => { hits++; const p = plan.length > 1 ? plan.shift() : plan[0]; r.end(p === "bad" ? "<html>" : cat(p)); })
  .listen(0, "127.0.0.1", async function () {
    const out = [];
    for (const c of [[[ME]], [[OTHER], [], [OTHER, ME]], [[ME, ME], [ME]], [[OTHER], "bad", [ME]], [[OTHER]]]) {
      plan = [...c]; hits = 0;
      const d = await (await fetch(`http://127.0.0.1:${this.address().port}/v1/models`)).json();
      out.push([d.data[0]["x-flop"].price_sources.filter((x) => x.miner_address === ME).length, Math.min(hits, 9)]);
    }
    console.log(JSON.stringify(out)); process.exit(0);
  });
''')
    r = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", str(js), "--miner", MINER, "--model", "m1"],
                       capture_output=True, text=True, timeout=60,
                       env={"PATH": os.environ["PATH"], "FLOP_MT_GUARD": "1", "FLOP_CATALOG_RETRY_MS": "10",
                            "FLOP_CATALOG_WAIT_MS": "400", "ADDRS": f"{MINER},{M2}"})
    assert json.loads(r.stdout) == [[1, 1], [1, 3], [1, 2], [1, 3], [0, 9]], r.stderr
    assert r.stderr.count("chưa có giá của miner — chờ") == 4 and r.stderr.count("có giá trở lại") == 3
    assert r.stderr.count("vẫn chưa có giá") == 1


def _cat_row(*miners, model="qwen/q", **xf):
    return {"id": model, "x-flop": {"price_sources": [{"miner_address": m, "p": m[:4]} for m in miners], **xf}}


def test_catalog_store_keeps_recent_prices_and_writes_whole_files(tmp_path):
    t = [1000.0]
    s = fd.CatalogStore(lambda: None, clock=lambda: t[0])
    assert s.rows() is None and s.attach(str(tmp_path)) is False                  # chưa có gì: không đưa tệp cho CLI
    s.note([_cat_row(MINER, M2), _cat_row(M3, model="other")])
    t[0] += 60
    s.note([_cat_row(M2, v=2)])                                                   # MINER tạm vắng giá, model "other" vắng hẳn
    row = next(r for r in s.rows() if r["id"] == "qwen/q")
    assert [x["miner_address"] for x in row["x-flop"]["price_sources"]] == [M2, MINER] and row["x-flop"]["v"] == 2
    assert s.attach(str(tmp_path), {"qwen/q"}) is True
    d = json.loads((tmp_path / "catalog.json").read_text())
    assert [r["id"] for r in d["rows"]] == ["qwen/q"] and d["seen"] == {"qwen/q": {MINER: 1000000, M2: 1060000}}
    assert os.listdir(tmp_path) == ["catalog.json"] and (tmp_path / "catalog.json").stat().st_mode & 0o777 == 0o644
    for bad in (None, [], {}, "x"):                                               # bản hỏng không xoá bản tốt
        s.note(bad)
    assert len(s.rows()) == 2
    t[0] += fd.CatalogStore.KEEP_SEC + 1
    s.note([_cat_row(M2)])
    assert fd.catalog_miners(s.rows(), "qwen/q") == [M2] and len(s.rows()) == 1   # giá quá cũ thì bỏ
    s.note([_cat_row(M2, M2)])
    assert fd.catalog_miners(s.rows(), "qwen/q") == [M2, M2]                      # hai giá: giữ nguyên để SDK từ chối
    s.detach()
    (tmp_path / "catalog.json").unlink()
    s.note([_cat_row(M2)])
    assert not os.listdir(tmp_path)


def test_catalog_store_refreshes_in_the_background_and_survives_errors(monkeypatch):
    monkeypatch.setattr(fd.CatalogStore, "EVERY_SEC", 0.01)
    got = [RuntimeError("gateway"), [_cat_row(MINER)]]

    def fetch():
        x = got.pop(0) if len(got) > 1 else got[0]
        if isinstance(x, Exception):
            raise x
        return x
    s = fd.CatalogStore(fetch)
    s.start()
    end = time.time() + 5
    while s.rows() is None and time.time() < end:
        time.sleep(0.01)
    s.stop()
    assert fd.catalog_miners(s.rows(), "qwen/q") == [MINER] and s.tries > s.good >= 1


@pytest.mark.parametrize("plan,saved,age,want,line", [
    ([502], [MINER], 60, [200, 1, [MINER]], "gateway hỏng"),                      # gateway hỏng: dùng ngay bản lưu
    (["cut"], [MINER], 60, [200, 1, [MINER]], "gateway hỏng"),
    (["none"], [MINER], 60, [200, 1, [M2, MINER]], "miner tạm vắng giá"),         # chỉ bù giá đang vắng, giữ dòng của gateway
    (["empty"], [MINER], 60, [200, 1, [MINER]], "miner tạm vắng giá"),            # model vắng hẳn
    (["ok"], [MINER], 60, [200, 1, [MINER]], None),                               # gateway tốt: không đụng bản lưu
    ([502, "ok"], [MINER], 1900, [200, 2, [MINER]], None),                        # bản lưu quá 30 phút: tải lại như cũ
    (["none"] * 99, [MINER], 700, [200, "many", [M2]], None),                     # giá quá 10 phút: không bù
    ([502, "ok"], [M2], 60, [200, 2, [MINER]], None),                             # bản lưu không có miner này
    ([502, "ok"], [MINER, MINER], 60, [200, 2, [MINER]], None),                   # bản lưu có hai giá
    (["two"] * 99, [MINER], 60, [200, "many", [MINER, MINER]], None),             # gateway có hai giá: để SDK từ chối
    ([502, "ok"], None, 0, [200, 2, [MINER]], None),                              # không có tệp
    ([404], [MINER], 60, [404, 1, []], None)])
def test_sdk_hook_falls_back_to_the_saved_catalog(tmp_path, plan, saved, age, want, line):
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    snap = tmp_path / "catalog.json"
    if saved:
        snap.write_text(json.dumps({"rows": [_cat_row(*saved)], "seen": {"qwen/q": {x: int((time.time() - age) * 1000) for x in saved}}}))
    js = tmp_path / "t.mjs"
    js.write_text('''import http from "node:http";
const [plan, A, B] = JSON.parse(process.env.CASE);
const row = (...m) => ({ id: "qwen/q", "x-flop": { price_sources: m.map((x) => ({ miner_address: x })) } });
const bodies = { ok: [row(A)], none: [row(B)], empty: [{ id: "z" }], two: [row(A, A)] };
let hits = 0;
const srv = http.createServer((q, r) => {
  hits++; const p = plan.shift() ?? "ok";
  if (p === "cut") { r.writeHead(200, { "content-length": 999 }); r.write("{"); return setTimeout(() => r.destroy(), 20); }
  if (bodies[p]) return r.end(JSON.stringify({ data: bodies[p] }));
  r.writeHead(p).end("no");
}).listen(0, "127.0.0.1", async () => {
  const r = await fetch(`http://127.0.0.1:${srv.address().port}/v1/models`);
  const d = r.ok ? (await r.json()).data : [];
  console.log(JSON.stringify([r.status, hits, (d.find((x) => x.id === "qwen/q")?.["x-flop"].price_sources ?? []).map((x) => x.miner_address)]));
  process.exit(0);
});
''')
    r = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", str(js), "--miner", MINER, "--model", "qwen/q"],
                       capture_output=True, text=True, timeout=60,
                       env={"PATH": os.environ["PATH"], "FLOP_MT_GUARD": "1", "FLOP_CATALOG_RETRY_MS": "10",
                            "FLOP_CATALOG_WAIT_MS": "200", "FLOP_CATALOG_FILE": str(snap), "CASE": json.dumps([plan, MINER, M2])})
    assert r.returncode == 0, r.stderr
    status, hits, miners = json.loads(r.stdout)
    assert status == want[0] and miners == want[2] and (hits > 1 if want[1] == "many" else hits == want[1]), r.stderr
    assert (f"{line}: dùng danh mục bot lưu" in r.stderr) if line else ("dùng danh mục bot lưu" not in r.stderr)


def test_sdk_hook_never_hangs_on_a_stalled_catalog(tmp_path):
    # Gateway trả header rồi im: AbortSignal.timeout bị bộ dọn bộ nhớ của Node thu mất thì không bao giờ nổ (24/12).
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    js = tmp_path / "t.mjs"
    js.write_text('''import http from "node:http"; import v8 from "node:v8"; import vm from "node:vm";
v8.setFlagsFromString("--expose-gc"); setInterval(vm.runInNewContext("gc"), 20);
let hits = 0;
const srv = http.createServer((q, r) => { hits++; r.writeHead(200); r.write("{"); }).listen(0, "127.0.0.1", async () => {
  const e = await fetch(`http://127.0.0.1:${srv.address().port}/v1/models`, { signal: AbortSignal.timeout(20000) }).then((r) => r.json()).catch((e) => e);
  console.log(JSON.stringify([hits, e instanceof Error])); process.exit(0);
});
''')
    r = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", str(js)], capture_output=True, text=True, timeout=20,
                       env={"PATH": os.environ["PATH"], "FLOP_MT_GUARD": "1", "FLOP_CATALOG_RETRY_MS": "10", "FLOP_CATALOG_SLOW_MS": "300"})
    assert json.loads(r.stdout) == [4, True] and r.stderr.count("TimeoutError") == 4, r.stderr


def test_sessions_get_the_saved_catalog_file(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    store = fd.CatalogStore(lambda: None)
    cli = LaunchCLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], catalog_store=store)
    assert cli.sessions() and all("FLOP_CATALOG_FILE" not in c["env"] for c in cli.sessions())      # chưa đọc được bản nào
    store.note([_cat_row(MINER, model="qwen/qwen3-14b")])
    cli = LaunchCLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], catalog_store=store)
    assert cli.sessions() and all(c["env"]["FLOP_CATALOG_FILE"] == "/work/catalog.json" for c in cli.sessions())
    assert store._path is None                                                   # xong lượt: thôi ghi


def test_catalog_store_knows_whether_a_miner_has_a_price():
    t = [1000.0]
    s = fd.CatalogStore(lambda: None, clock=lambda: t[0])
    assert s.priced("m", MINER) is None                                             # chưa đọc được bản nào
    s.note([_cat_row(MINER, model="m"), _cat_row(M2, model="other")])
    assert (s.priced("m", MINER), s.priced("m", M2), s.priced("lạ", MINER)) == (True, False, None)
    t[0] += 400
    s.note([_cat_row(M2, model="m")])
    assert s.priced("m", MINER) is True                                              # vừa vắng: CLI vẫn dùng giá đã lưu
    t[0] += 200
    s.note([_cat_row(M2, model="m")])
    assert s.priced("m", MINER) is False
    t[0] += fd.CatalogStore.PRICED_SEC + 1
    assert s.priced("m", M2) is None                                                 # lâu không đọc được: không kết luận
    assert fd.CatalogStore.PRICED_SEC * 1000 < 600000


def test_miners_without_a_price_are_not_asked_for_an_offer(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")

    def run(rows):
        store, asked, cli, logs = fd.CatalogStore(lambda: None), [], LaunchCLI(), []
        if rows:
            store.note(rows)
        ep = {e["endpoint"].rstrip("/"): e["miner"] for e in fd.config()[0]["miners"]}

        def ask(endpoint, *a, **k):
            asked.append(ep[endpoint.rstrip("/")])
            return [offer(miner=asked[-1], min_escrow=5 * 10 ** 17)]
        step({}, cli, offers_fn=_any_offer, request_offer_fn=ask, prompts=["Q?"], catalog_store=store, log=logs.append)
        used = {c["cmd"][c["cmd"].index("--miner") + 1] for c in cli.sessions()}
        return set(asked), used, logs
    model = fd.config()[0]["miners"][0]["model"]
    asked, used, logs = run([_cat_row(M2, model=model)])
    assert asked == used == {M2} and any("vắng giá trong danh mục" in x for x in logs), logs
    assert MINER in run(None)[0]                                                     # không đọc được danh mục: như cũ


@pytest.mark.parametrize("back_after,busy", [(4, False), (4, True), (None, False)])
def test_a_miner_whose_price_comes_back_is_used_in_the_same_run(monkeypatch, three_miners, back_after, busy):
    """24/12 07:35Z: một lần đọc danh mục thiếu giá của mọi miner tốt -> lượt kết thúc sau 1 phút, không chờ giá trở lại."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    miners = fd.config()[0]["miners"]
    model, ep = {e["miner"]: e["model"] for e in miners}, {e["endpoint"].rstrip("/"): e["miner"] for e in miners}
    store, asked, cli, logs, sleeps = fd.CatalogStore(lambda: None), [], LaunchCLI(), [], []
    stranger = fg.ss58_encode(bytes([99]) * 32)
    # Mỗi model đều có trong danh mục, nhưng chỉ của miner lạ (và của M3 đang kín chỗ khi `busy`).
    base = {mo: [stranger] + ([M3] if busy and model[M3] == mo else []) for mo in model.values()}
    store.note([_cat_row(*who, model=mo) for mo, who in base.items()])

    def sleep(sec):
        sleeps.append(sec)
        if len(sleeps) == back_after:
            store.note([_cat_row(*who, *([MINER] if mo == model[MINER] else []), model=mo) for mo, who in base.items()])
    monkeypatch.setattr(fd, "_sleep", sleep)

    def ask(endpoint, *a, **k):
        asked.append(ep[endpoint.rstrip("/")])
        if asked[-1] == M3:
            fd.OFFER_STATUS[endpoint.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
            return []
        return [offer(miner=asked[-1], min_escrow=5 * 10 ** 17)]
    r = step({}, cli, offers_fn=_no_indexer, request_offer_fn=ask, prompts=["Q?"], catalog_store=store, log=logs.append)
    used = [c["cmd"][c["cmd"].index("--miner") + 1] for c in cli.sessions()]
    if back_after:
        assert used == [MINER] and r["outcome"] == "opened" and any("có giá trở lại sau" in x for x in logs), logs
    else:
        assert not used and not asked and len(sleeps) == fd.PRICE_WAIT_SEC // fd.SLOT_WATCH_EVERY, (len(sleeps), logs)


@pytest.mark.parametrize("back", ["price", "slot"])
@pytest.mark.parametrize("per_run", ["1", "2", "3"])
def test_an_unpriced_miner_does_not_use_up_the_tries_of_the_run(monkeypatch, three_miners, back, per_run):
    """24/12 08:22Z: miner vắng giá bị chọn lại liên tục -> hết số lần thử, miner có giá / có chỗ trở lại không được thử."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", per_run)
    miners = fd.config()[0]["miners"]
    model, ep = {e["miner"]: e["model"] for e in miners}, {e["endpoint"].rstrip("/"): e["miner"] for e in miners}
    store, cli, logs, sleeps, free = fd.CatalogStore(lambda: None), LaunchCLI(), [], [], set()
    stranger = fg.ss58_encode(bytes([99]) * 32)

    def rows(*priced):
        return [_cat_row(stranger, *(a for a in priced if model[a] == mo), model=mo) for mo in sorted(set(model.values()))]
    store.note(rows(M2, M3))                                       # MINER vắng giá, M2 và M3 kín chỗ

    def sleep(sec):
        sleeps.append(sec)
        assert len(sleeps) < 500
        if len(sleeps) == 4:
            store.note(rows(MINER, M2, M3)) if back == "price" else free.add(M2)
    monkeypatch.setattr(fd, "_sleep", sleep)

    def ask(endpoint, *a, **k):
        who = ep[endpoint.rstrip("/")]
        if who == MINER or who in free:
            return [offer(miner=who, min_escrow=5 * 10 ** 17)]
        fd.OFFER_STATUS[endpoint.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    step({}, cli, offers_fn=_no_indexer, request_offer_fn=ask, prompts=["Q?"], catalog_store=store, log=logs.append)
    used = {c["cmd"][c["cmd"].index("--miner") + 1] for c in cli.sessions()}
    assert used == {MINER if back == "price" else M2}, logs


@pytest.mark.parametrize("parallel", ["1", "3"])
@pytest.mark.parametrize("balance,sessions", [("6.05", 0), ("6.1", 1), ("7.69", 1), ("7.7", 2), ("9.3", 3), ("30", 3)])
def test_the_fee_of_every_session_is_kept_before_it_opens(monkeypatch, three_miners, balance, sessions, parallel):
    """Phiên thứ 2, thứ 3 của lượt mở xong mới trừ phí của nó -> ví xuống dưới mức chừa (ví 6.2 FLOP mở 2 phiên, còn 3.4)."""
    for k, v in {"MULTITURN": "on", "MAX_FLOP": "1.25", "ESCROW_BY_OFFER": "on", "MAX_PER_RUN": "3", "PARALLEL": parallel,
                 "FEE_RESERVE": "4.5", "FEE_PER_SESSION": "1", "OPEN_PRIORITY_FLOP": "0.1"}.items():
        monkeypatch.setenv("FLOP_DIRECT_" + k, v)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    ep = {e["endpoint"].rstrip("/"): e for e in fd.config()[0]["miners"]}

    def ask(endpoint, *a, **k):
        e = ep[endpoint.rstrip("/")]
        return [offer(miner=e["miner"], min_escrow=5 * 10 ** 17, model_hash=e["model_hash"] or MH, max_turns=1024)]
    ids = iter("0x" + f"{i:064x}" for i in range(1, 99))

    class Pays(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd:
                self.channels = [next(ids)]
            return super().__call__(cmd, env, timeout)
    cli, logs = Pays(), []
    step({}, cli, offers_fn=_no_indexer, request_offer_fn=ask, prompts=["Q?"], balance_fn=lambda a: balance, log=logs.append)
    assert len(cli.sessions()) == sessions, logs


@pytest.mark.parametrize("balance,cheap,opens", [("6.2", 0.5, True), ("6.2", None, False), ("6.0", 0.5, False)])
def test_a_miner_asking_more_than_the_wallet_has_does_not_end_the_run(monkeypatch, three_miners, balance, cheap, opens):
    """Ví còn 0.6 FLOP dùng được: miner đòi 1.25 làm dừng cả lượt dù miner khác chỉ đòi 0.5 (nhánh cũ cần dư >= 4 FLOP)."""
    for k, v in {"MULTITURN": "on", "MAX_FLOP": "1.25", "ESCROW_BY_OFFER": "on", "MAX_PER_RUN": "3", "PARALLEL": "3",
                 "MIN_SESSION_FLOP": "4", "FEE_RESERVE": "4.5", "FEE_PER_SESSION": "1", "OPEN_PRIORITY_FLOP": "0.1"}.items():
        monkeypatch.setenv("FLOP_DIRECT_" + k, v)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    ep, asked = {e["endpoint"].rstrip("/"): e for e in fd.config()[0]["miners"]}, []

    def ask(endpoint, *a, **k):
        e = ep[endpoint.rstrip("/")]
        asked.append(e["miner"])
        amt = 5 * 10 ** 17 if cheap and e["miner"] == M3 else 125 * 10 ** 16
        return [offer(miner=e["miner"], min_escrow=amt, model_hash=e["model_hash"] or MH, max_turns=1024)]
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(M3): {"offer_min": [cheap, NOW - 8 * 3600]}} if cheap else {}}}
    cli, logs = LaunchCLI(), []
    r = step(st, cli, offers_fn=_no_indexer, request_offer_fn=ask, prompts=["Q?"], balance_fn=lambda a: balance, log=logs.append)
    used = [c["cmd"][c["cmd"].index("--miner") + 1] for c in cli.sessions()]
    assert used == ([M3] if opens else []), logs
    if not opens:
        assert r["outcome"] == "low_balance" and len(asked) == 1, (r, asked)          # không ai rẻ hơn: thôi, khỏi giữ chỗ


def test_catalog_rejection_hold_ends_when_the_price_is_back(monkeypatch, three_miners):
    def run(cat, left, why=fd.CATALOG_REJECT_WHY):
        st = {fd.KEY: {"image": fd.DEFAULT_IMAGE,
                       "miners": {fd._mkey(a): {"wait_until": NOW + left, "wait_why": why} for a in (MINER, M2, M3)}}}
        cli, logs = MultiCLI(), []
        step(st, cli, catalog_fn=cat, offers_fn=_any_offer, log=logs.append)
        return cli.miners(), logs
    got, logs = run(lambda model: [M2], 5 * 3600)
    assert set(got) == {M2} and any("có giá trong catalog trở lại" in x for x in logs), logs
    assert run(lambda model: [M2], fd.CATALOG_REJECT_SEC - 60)[0] == []           # vừa bị từ chối: chưa thử lại
    assert run(lambda model: [M2, M2], 5 * 3600)[0] == []                          # hai giá: SDK vẫn từ chối
    assert run(lambda model: None, 5 * 3600)[0] == []                              # không đọc được catalog
    assert run(lambda model: [M2], 3600, why="not ready")[0] == []            # nghỉ vì lý do khác: giữ nguyên


def test_mt_result_maps_states():
    rc, so, se = fd.mt_result(1, '{"mt":1,"ev":"done","turns":2,"error":"turn 3: fetch failed"}', "",
                              [{"channel": CH, "state": "open"}])
    d = json.loads(so)
    assert rc == 0 and d["channel"] == CH and d["cooperative"] is False and d["turns"] == 2 and "fetch" in d["turn_error"]
    rc, so, se = fd.mt_result(1, "", "boom\nError: miner endpoint must be HTTPS", [])
    assert rc == 1 and json.loads(se) == {"ok": False, "message": "miner endpoint must be HTTPS"}


def test_journal_channels_from_cat_output_skips_secrets():
    txt = json.dumps({"version": 1, "channels": [{"channel": CH, "state": "orphaned", "turns": 2, "sessionSeed": "ff" * 32,
                                                  "claim": {"x": 1}}]})
    chans = fd._journal_channels_from_text("noise\n" + txt + "\n" + txt.replace(CH, CH2))
    assert [c["channel"] for c in chans] == [CH, CH2] and all("sessionSeed" not in c and "claim" not in c for c in chans)


# ---- chọn miner theo kết quả của chính ví (FLOP_DIRECT_SELECT=own) ----

def test_own_select_helpers(monkeypatch):
    now = 1_000_000
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    monkeypatch.delenv("FLOP_DIRECT_QUALITY_GATE", raising=False)
    monkeypatch.delenv("FLOP_DIRECT_RECENT_FAIL_CHECK", raising=False)
    assert fd.own_select_on() and not fd.quality_gate_on() and not fd.recent_fail_check()
    monkeypatch.setenv("FLOP_DIRECT_QUALITY_GATE", "on")
    assert fd.quality_gate_on()
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "network")
    monkeypatch.delenv("FLOP_DIRECT_QUALITY_GATE")
    assert fd.quality_gate_on() and fd.recent_fail_check()
    # tạm bỏ sau khi hỏng, hết hạn sau OWN_COOLDOWN_SEC
    st = {"own_fail": now - 600}
    assert fd.own_cooldown(st, now) and not fd.own_cooldown(st, now + fd.OWN_COOLDOWN_SEC)
    assert fd.own_cooldown({"own_hist": [[now - 100, 1], [now - 50, 0]]}, now)
    assert not fd.own_cooldown({"own_hist": [[now - 50, 1]]}, now)
    # thứ tự: vừa trả < chưa thử < từng hỏng < đủ phần
    paid = {"own_hist": [[now - 4 * 3600, 0], [now - 300, 1]]}
    fresh = {}
    old_bad = {"own_hist": [[now - 5 * 3600, 0]]}
    hog = {"own_hist": [[now - 300, 1]], "own_opens": [now - 900, now - 600, now - 300]}
    keys = [fd.own_select_key(x, now, 10) for x in (paid, fresh, old_bad, hog)]
    assert [k[0] for k in keys] == [0, 1, 2, 3]
    # ít kênh thì chưa xét phần
    assert fd.own_select_key(hog, now, 3)[0] == 0
    # ghi giờ mở, bỏ mốc ngoài 24 giờ
    st = {"own_opens": [now - 25 * 3600, now - 60]}
    fd.own_note_open(st, now)
    assert st["own_opens"] == [now - 60, now]
    monkeypatch.setenv("FLOP_DIRECT_MAX_CHANNELS_PER_DAY", "0")
    assert fd.own_day_channels() == 0
    monkeypatch.delenv("FLOP_DIRECT_MAX_CHANNELS_PER_DAY")
    assert fd.own_day_channels() == 0


def test_own_select_reuses_paid_miner_skips_failed_and_caps_channels(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    # MINER vừa hỏng với ví (tạm bỏ), M2 chưa thử, M3 vừa được trả -> M3 trước dù vòng xoay bắt đầu ở MINER.
    st = {fd.KEY: {"miner_idx": 0, "miners": {fd._mkey(MINER): {"own_fail": NOW - 1800},
                                              fd._mkey(M3): {"own_hist": [[NOW - 600, 1]]}}}}
    cli = MultiCLI()
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_down)
    assert cli.miners() == [M3]
    assert mst(st, M3)["own_opens"] == [NOW]
    # M3 vừa có kênh đang chờ, MINER vẫn tạm bỏ -> chỉ còn M2 (hoặc M3) — không bao giờ MINER.
    cli2 = MultiCLI()
    step(st, cli2, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_down, now=NOW + 600)
    assert MINER not in cli2.miners()
    # Đủ trần kênh/24 giờ -> không mở.
    monkeypatch.setenv("FLOP_DIRECT_MAX_CHANNELS_PER_DAY", "1")
    cli3 = MultiCLI()
    r = step(st, cli3, offers_fn=_offers_for(MINER, M2, M3), miner_channels_fn=_down, now=NOW + 1200)
    assert r["outcome"] == "daily_cap" and not cli3.miners()


class _ParLaunchCLI(LaunchCLI):
    """Mỗi lần `launch` một kênh khác nhau (phiên song song)."""

    def __call__(self, cmd, env, timeout):
        if "launch" in cmd:
            self.channels = ["0x" + f"{len(self.sessions()) + 1:x}" * 64]
        return super().__call__(cmd, env, timeout)


def test_parallel_multiturn_sessions_use_separate_homes(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "3")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    st, cli = {}, _ParLaunchCLI(turns=2)
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), prompts=["a?", "b?", "c?"])
    runs = cli.sessions()
    homes = {c["env"]["HOME"] for c in runs}
    assert len(runs) == 3 and len(homes) == 3, homes                       # khoá ví của SDK: mỗi phiên một HOME
    assert r["opened"] == 3 and len(st[fd.KEY]["pending"]) == 3


def _two_on_one(monkeypatch, shares, per_miner="2", same_nonce=False, sessions="3", **kw):
    """Chạy 3 phiên song song (chờ nhau) với phần chia công suất `shares` của MINER, M2, M3 -> (miner từng phiên, phiên, log, kết quả, st)."""
    import threading
    for k, v in {"MULTITURN": "on", "MAX_FLOP": "1.25", "PARALLEL": sessions, "MAX_PER_RUN": sessions, "ESCROW_BY_OFFER": "on",
                 "MT_TURNS": "10", "MT_MIN_TURNS": "10", "LONG_PROMPT_BYTES": "120000", "MT_TURNS_MAX": "36",
                 "SESSIONS_PER_MINER": per_miner, "SLOT_WATCH_SEC": "0"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    want, enough, n, served = kw.pop("want", 3), threading.Event(), [0], {}
    only_first = kw.pop("only_first", False)         # chỉ MINER nhận phiên, các phiên nối tiếp nhau
    if only_first:
        monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "1")

    class Par(_ParLaunchCLI):
        def __call__(self, cmd, env, timeout):
            res = super().__call__(cmd, env, timeout)
            if "launch" in cmd:
                import urllib.request
                url, who = cmd[cmd.index("--indexer") + 1], cmd[cmd.index("--miner") + 1]
                if len(self.sessions()) >= want:
                    enough.set()
                enough.wait(3)                       # cả ba phiên đã mở rồi mới đọc: offer của phiên đầu không được bị đè
                data = json.load(urllib.request.urlopen(f"{url}/api/session-offers?miner={who}", timeout=5))["data"]
                served[cmd[cmd.index("--agent-name") + 1]] = [x["offer"]["nonce"] for x in data]
            return res

    def ask(endpoint):
        who = {"m1": MINER, "m2": M2, "m3": M3}[endpoint.split("//")[1].split(".")[0]]
        if only_first and who != MINER:
            return []
        n[0] += 1
        row = offer(miner=who, min_escrow=46 * 10 ** 16, model_hash={MINER: MH, M2: MH, M3: MH2}[who], max_turns=64)
        row["offer"].update(maxDuration="2400", nonce="7" if same_nonce else str(100 + n[0]))
        return [row]
    st = {fd.KEY: {"miners": {fd._mkey(m): {"ccap": [NOW, 1, 1, 0.5, 3, sh]} for m, sh in zip((MINER, M2, M3), shares)}}}
    cli, logs = Par(turns=2), []
    monkeypatch.setenv("FLOP_DIRECT_OFFER_ASKS", "1")
    r = step(st, cli, offers_fn=_no_indexer, request_offer_fn=ask, prompts=["a?", "b?", "c?"], log=logs.append, **kw)
    who = [c["cmd"][c["cmd"].index("--miner") + 1] for c in cli.sessions()]
    return who, cli.sessions(), logs, r, st, served


FAST, SLOW = 53412, 14500


def test_a_fast_miner_gets_a_second_session_when_no_other_fast_one_is_free(monkeypatch, three_miners):
    who, runs, logs, r, st, served = _two_on_one(monkeypatch, (FAST, SLOW, SLOW))
    assert who == [MINER, MINER, M2] and r["opened"] == 3, (who, logs)              # tổng vẫn 3; miner chậm lấp chỗ còn lại
    assert len({c["env"]["HOME"] for c in runs}) == 3 and len(st[fd.KEY]["pending"]) == 3
    assert sorted(len(v) for v in served.values()) == [1, 1, 1] and len({v[0] for v in served.values()}) == 3, served
    assert "attempt" not in st[fd.KEY] and any("phiên thứ hai cùng lúc" in x for x in logs)


def test_four_sessions_run_at_once_with_at_most_two_per_miner(monkeypatch, three_miners):
    """27/12: 4 phiên cùng lúc; mỗi phiên một HOME và một offer riêng, không miner nào quá 2 phiên."""
    who, runs, logs, r, st, served = _two_on_one(monkeypatch, (FAST, SLOW, SLOW), sessions="4", want=4)
    assert sorted(who) == sorted([MINER, MINER, M2, M3]) and r["opened"] == 4, (who, logs)
    assert len({c["env"]["HOME"] for c in runs}) == 4 and len(st[fd.KEY]["pending"]) == 4
    assert len({v[0] for v in served.values()}) == 4, served


@pytest.mark.parametrize("balance, opened", [("5.9", 0), ("6.11", 1), ("9.0", 2), ("12", 4)])
def test_four_sessions_still_leave_the_fee_reserve(monkeypatch, three_miners, balance, opened):
    """Chưa đủ tiền cho 4 phiên thì mở ít hơn; sau khi trừ cọc và phí (1 mỗi phiên) ví vẫn còn >= 4.5 FLOP."""
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "4.5")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    who, runs, logs, r, st, _ = _two_on_one(monkeypatch, (FAST, SLOW, SLOW), sessions="4", want=max(1, opened),
                                            balance_fn=lambda a: Decimal(balance))
    spent = sum(Decimal(str(p["max_flop"])) + 1 for p in st[fd.KEY].get("pending") or [])
    assert Decimal(balance) - spent >= Decimal("4.5"), (who, spent, logs)
    assert len(who) == opened, (who, spent, logs)


def test_five_sessions_run_at_once_with_at_most_two_per_miner(monkeypatch, three_miners):
    """27/12 (chủ ví): 5 phiên cùng lúc; mỗi phiên một HOME và một offer riêng, không miner nào quá 2 phiên."""
    who, runs, logs, r, st, served = _two_on_one(monkeypatch, (FAST, FAST, SLOW), sessions="5", want=5)
    assert sorted(who) == sorted([MINER, MINER, M2, M2, M3]) and r["opened"] == 5, (who, logs)
    assert len({c["env"]["HOME"] for c in runs}) == 5 and len(st[fd.KEY]["pending"]) == 5
    assert len({v[0] for v in served.values()}) == 5, served
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "9")
    assert fd.parallel_sessions() == 5


@pytest.mark.parametrize("balance, opened", [("9.0", 2), ("12", 3), ("14", 4), ("30", 5)])
def test_five_sessions_still_leave_the_fee_reserve(monkeypatch, three_miners, balance, opened):
    """Phiên của miner nhanh giữ 1.15 cọc + 1 phí = 2.15: ví 4.5 + 2.15 x 4 = 13.1 mới đủ 4 phiên."""
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "4.5")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    who, runs, logs, r, st, _ = _two_on_one(monkeypatch, (FAST, FAST, SLOW), sessions="5", want=opened,
                                            balance_fn=lambda a: Decimal(balance))
    rows = st[fd.KEY].get("pending") or []
    assert Decimal(balance) - sum(Decimal(str(p["max_flop"])) + 1 for p in rows) >= Decimal("4.5"), (who, logs)
    assert len(who) == opened, (who, [p["max_flop"] for p in rows], logs)


def test_workflow_runs_five_sessions_at_a_time():
    """31/12 (chủ ví): lại 5 phiên một lần (30/12 từng hạ xuống 1); PARALLEL > 1 giữ đường chạy nền để vẫn xin faucet."""
    wf = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    for name, n in (("MAX_PER_RUN", 5), ("PARALLEL", 5)):
        assert f"vars.FLOP_DIRECT_{name} || '{n}' }}}}" in wf


def test_another_free_fast_miner_goes_before_a_second_session(monkeypatch, three_miners):
    assert _two_on_one(monkeypatch, (FAST, SLOW, FAST))[0] == [MINER, M2, M3]
    assert _two_on_one(monkeypatch, (FAST, FAST, SLOW))[0] == [MINER, M2, MINER]


@pytest.mark.parametrize("kw", [{"per_miner": "1"}, {"per_miner": ""}, {"same_nonce": True}, {"shares": (25000, SLOW, SLOW)}])
def test_no_second_session_when_off_or_same_offer_or_not_fast(monkeypatch, three_miners, kw):
    kw = {"shares": (FAST, SLOW, SLOW), **kw}
    assert sorted(_two_on_one(monkeypatch, **kw)[0]) == sorted([MINER, M2, M3])


def test_a_second_session_never_spends_below_the_reserve(monkeypatch, three_miners):
    who, runs, logs, r, st, _ = _two_on_one(monkeypatch, (FAST, SLOW, SLOW), want=1, balance_fn=lambda a: Decimal("1.4"))
    assert who == [MINER] and not any("nhận phiên thứ hai" in x for x in logs), (who, logs)
    assert sum("không mở thêm phiên thứ hai" in x for x in logs) == 0, logs       # biết trước không đủ tiền: không xin offer thứ hai


def test_reopening_a_miner_in_one_run_asks_for_a_new_offer(monkeypatch, three_miners):
    """27/12: phiên thứ hai, thứ ba trên cùng miner nhận lại offer của phiên đầu (offer dùng một lần)."""
    *_, r, st, served = _two_on_one(monkeypatch, (FAST, 1, 1), want=1, per_miner="1", only_first=True)
    assert r["opened"] == 3 and len({v[0] for v in served.values()}) == 3, served


def test_backup_drops_short_probe_waits_before_pending_channels():
    """Nhiều miner nghỉ ngắn không được đẩy kênh chờ khỏi bản KV; khoản giữ và lệnh nghỉ vì phiên hỏng vẫn còn."""
    probe = {f"p{i}": {"wait_until": NOW + 900, "wait_why": w, "fail_streak": 1} for i, w in enumerate(
        ("không đọc được session-offers", "not ready", "escrow below offer", "miner đang tạm dừng", fd.BUSY_WHY))}
    kept = {"failed": {"wait_until": NOW + 900, "wait_why": "session failed"},
            "long": {"wait_until": NOW + 6 * 3600, "wait_why": "not ready"},
            "unknown": {"wait_until": NOW + 900, "wait_why": "not ready", "unknown_until": NOW + 5000, "unknown_nonce": 4}}
    g = {"miners": {**probe, **kept}, "pending": [{"channel": "0x" + "1" * 64, "ts": NOW, "error": "x"}]}
    lv = fd._SLIM_LEVEL
    assert set(fd.durable_view(g, lv, NOW)["miners"]) == set(probe) | set(kept)          # chỉ bỏ ở mức an toàn
    v = fd.durable_view(g, lv + 1, NOW)
    assert set(v["miners"]) == set(kept) and v["miners"]["unknown"]["unknown_nonce"] == 4 and len(v["pending"]) == 1
    assert v["miners"]["failed"]["wait_until"] == NOW + 900


def test_two_unknown_sessions_on_one_miner_keep_the_lower_nonce():
    """Phiên sau chưa gửi gì (nonce ví vẫn 6) không được gỡ khoản giữ của phiên trước đã mở kênh ở nonce 5."""
    st, day = {}, "2025-12-27"
    fd._note_unknown(st, NOW, 5, "1", day)
    fd._note_unknown(st, NOW + 40, 6, "1", day)
    assert st["unknown_nonce"] == 5
    fd._note_unknown(st, NOW + 40 + 2 * fd.UNKNOWN_HOLD_SEC, 9, "1", day)                      # khoản giữ cũ đã hết hạn
    assert st["unknown_nonce"] == 9


def test_multiturn_config_goes_into_home_since_launch_drops_custom_env(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_MAX_TOKENS", "1024")
    seen = {}

    class Peek(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd:
                work = cmd[cmd.index("-v") + 1].split(":")[0]
                name = cmd[cmd.index("--agent-name") + 1]
                with open(os.path.join(work, "home", name, "mt.json")) as f:
                    seen.update(json.load(f))
            return super().__call__(cmd, env, timeout)

    step({}, Peek(), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert seen["max_tokens"] == 1024 and seen["turns"] == 3 and seen["ctx_chars"] == 16000
    assert seen["prompts"].startswith("/work/prompts-mt-")


def test_launch_proxy_refusal_is_not_blamed_on_the_miner(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    bad = ('turn 1: HTTP 400 {"error":{"type":"invalid_request_error","message":"Model \'qwen/qwen3-14b\' allows at '
           'most 1024 output tokens.","code":"unsupported_capability"}}')

    class Refuse(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd:
                self.calls.append({"cmd": list(cmd), "env": dict(env), "timeout": timeout})
                return 0, json.dumps({"mt": 1, "ev": "done", "turns": 0, "error": bad}), ""
            return super().__call__(cmd, env, timeout)

    st = {}
    r = step(st, Refuse(), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert r["outcome"] == "agent_config", r
    assert "fail_streak" not in mst(st) and "own_fail" not in mst(st)
    assert st[fd.KEY]["wait_why"] == "agent request refused by launch proxy"


def test_one_time_reset_clears_miners_benched_by_the_config_bug():
    st = {fd.KEY: {"miners": {fd._mkey(MINER): {"wait_until": NOW + 7000, "wait_why": "session failed",
                                                "fail_streak": 2, "own_fail": NOW - 60}}}}
    cli = CLI()
    step(st, cli)
    assert st[fd.KEY]["mt_cfg_reset"] == fd.MT_CFG_RESET_TAG
    assert cli.sessions()                                   # miner dùng lại được ngay


def test_stale_rpc_head_on_turn_one_is_not_blamed_on_the_miner(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    stale = ('turn 1: HTTP 422 {"error":{"type":"api_error","message":"FLOP turn failed: the RPC node\'s finalized '
             'head is 20.119 s old (limit 16 s)"}}')

    class Stale(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd:
                rc, so, se = super().__call__(cmd, env, timeout)
                return rc, json.dumps({"mt": 1, "ev": "done", "turns": 0, "error": stale}), se
            return super().__call__(cmd, env, timeout)

    logs, st = [], {}
    step(st, Stale(turns=0), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
    g = st[fd.KEY]
    assert g["wait_why"] == "rpc finalized head stale"
    assert not mst(st).get("empty_streak") and any(p.get("no_blame") for p in g["pending"])
    ms = {fd._mkey(MINER): {}}
    fd._close_refunded(g, ms, next(p for p in g["pending"] if p.get("no_blame")), NOW)
    assert "own_hist" not in ms[fd._mkey(MINER)]


def _no_indexer(miner, mh):
    raise RuntimeError("404 session-offers")


def test_slot_watch_retries_busy_miners_and_opens_when_one_frees(monkeypatch, three_miners):
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    calls = {"n": 0}

    def req(endpoint):
        calls["n"] += 1
        if endpoint.startswith("https://m2") and calls["n"] > 3:            # M2 có chỗ ở lần canh đầu
            return [offer(miner=M2, model_hash=MH)]
        fd.OFFER_STATUS[endpoint.rstrip("/")] = ('HTTP 503 {"error":"no free capacity for another offer '
                                                 '(2 outstanding offer(s)/2 slots)"}')
        return []

    logs, st, cli = [], {}, MultiCLI()
    r = step(st, cli, offers_fn=_no_indexer, request_offer_fn=req, log=logs.append)
    assert cli.miners() == [M2] and r["outcome"] == "opened"
    assert any("canh chỗ trống" in x for x in logs) and any("vừa có chỗ (trước đó 2/2) sau 3 giây canh" in x for x in logs), logs


def _gone(miner, mh):
    e = RuntimeError("404")
    e.response = type("R", (), {"status_code": 404})()
    raise e


def _long_first(monkeypatch, st, now=NOW, free=(), free_at=None, watch="480", cli=None, **kw):
    """Một lượt với M2 là nhóm nhiều lượt; `free` = miner ký offer ngay, `free_at` = M2 ký từ giây canh thứ mấy.
    -> (miner đã mở, [(giây, miner)] các lần hỏi, log, kết quả)."""
    clock, asked, logs, cli = [0.0], [], [], cli or MultiCLI()
    monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", M2[:8])
    monkeypatch.setenv("FLOP_DIRECT_LONG_FIRST_SEC", "3600")
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", watch)
    monkeypatch.setattr(fd, "_sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    rows = {"m1": (MINER, MH), "m2": (M2, MH), "m3": (M3, MH2)}

    def req(ep):
        k = ep.split("//")[1][:2]
        asked.append((int(clock[0]), k))
        if k in free or (k == "m2" and free_at is not None and clock[0] >= free_at):
            return [offer(miner=rows[k][0], model_hash=rows[k][1])]
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    r = step(st, cli, now=now, offers_fn=_gone, request_offer_fn=req, log=logs.append, clock=lambda: clock[0], **kw)
    return cli.miners(), asked, logs, r


def test_only_the_long_turn_group_is_asked_every_three_seconds_for_one_hour(monkeypatch, three_miners):
    """27/12 (chủ ví): nhóm nhiều lượt hết chỗ thì vài giây hỏi lại một lần (31/12: 3 giây); đủ 1 giờ không có mới dùng miner khác."""
    st = {}
    got, asked, logs, _ = _long_first(monkeypatch, st, free=("m1", "m3"))
    assert got == [] and asked == [(t, "m2") for t in range(0, 481, 3)], (got, asked[:9], len(asked))
    assert st[fd.KEY]["long_wait"]["since"] == NOW and any("hỏi lại mỗi 3 giây" in x for x in logs), logs
    got, asked, *_ = _long_first(monkeypatch, st, now=NOW + 900, free=("m1", "m3"))              # lượt sau: hỏi lại ngay, vẫn chờ
    assert got == [] and asked[0] == (0, "m2") and st[fd.KEY]["long_wait"]["since"] == NOW
    got, asked, logs, _ = _long_first(monkeypatch, st, now=NOW + 3600, free=("m1", "m3"))
    assert len(got) == 1 and got[0] in (MINER, M3) and any("đã chờ đủ 60 phút" in x for x in logs), logs
    assert st[fd.KEY]["long_wait"]["since"] >= NOW + 3600                                        # mở được rồi: chờ lại từ đầu
    assert _long_first(monkeypatch, st, now=NOW + 4000, free=("m1", "m3"))[0] == []


def test_the_long_turn_group_opens_within_seconds_of_a_free_slot(monkeypatch, three_miners):
    st = {}
    got, asked, *_ = _long_first(monkeypatch, st, free=("m1", "m3"), free_at=200)
    assert got == [M2] and [t for t, _ in asked][-2:] == [198, 201] and {k for _, k in asked} == {"m2"}


def test_a_wallet_too_poor_for_a_miner_stops_asking_it_for_offers(monkeypatch, three_miners):
    """27/12: ví dùng được 0,51 FLOP mà mỗi lượt vẫn xin offer 1-1,25 của nhóm; offer bỏ đó chiếm chỗ của miner tới khi hết hạn."""
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_BY_OFFER", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1.25")
    # Miner ngoài nhóm từng đòi 0,3: chốt "ví không đủ mức rẻ nhất từng biết" ở đầu lượt không dừng.
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(MINER): {"offer_min": [0.3, NOW + 1200]}}}}
    row = [offer(miner=M2, min_escrow=10 ** 18)]
    asks = []

    def run(now, bal):
        clock, cli, logs = [0.0], MultiCLI(), []
        monkeypatch.setattr(fd, "_sleep", lambda s: clock.__setitem__(0, clock[0] + s))
        monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", M2[:8])
        monkeypatch.setenv("FLOP_DIRECT_LONG_FIRST_SEC", "3600")
        asks.clear()

        def req(ep):
            asks.append(ep)
            return row if "m2" in ep else []
        r = step(st, cli, now=now, offers_fn=_gone, request_offer_fn=req, log=logs.append, clock=lambda: clock[0],
                 balance_fn=lambda a: Decimal(bal))
        return cli.miners(), list(asks), r, clock[0]
    got, asked, *_ = run(NOW, "1.01")                                      # 0,51 sau phần chừa phí
    assert got == [] and len(asked) == 1                                    # lần đầu: hỏi mới biết giá
    got, asked, r, spent = run(NOW + 600, "1.01")
    assert got == [] and asked == [] and spent < 60 and r["outcome"] in ("low_balance", "wait_long"), (asked, r)
    got, asked, *_ = run(NOW + 1200, "10")                                  # faucet trả: hỏi và mở ngay
    assert got == [M2] and asked


def test_no_session_is_opened_when_the_wallet_balance_cannot_be_read(monkeypatch, three_miners):
    """27/12: RPC và explorer cùng lỗi -> bot mở phiên mà không kiểm mức chừa của ví."""
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_BY_OFFER", "on")
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "4.5")

    def boom(a):
        raise TimeoutError("x")
    for reads, opened in (([None] * 9, False), ([boom] * 9, False), ([None, boom, "30"], True), (["30"], True)):
        left = list(reads)

        def bal(a):
            v = left.pop(0)
            return v(a) if callable(v) else v
        got, asked, logs, r = _long_first(monkeypatch, {}, free=("m2",), balance_fn=bal)
        assert got == ([M2] if opened else []), (reads, logs)
        if not opened:
            assert r["outcome"] == "balance_unread" and asked == [] and len(left) == 9 - fd.BALANCE_READS, (r, asked, left)


def test_a_group_miner_that_is_not_ready_is_asked_again_in_the_same_run(monkeypatch, three_miners):
    """27/12 07:04Z: 5G6m5T9Q báo chưa ready là nghỉ 30 phút dù đang chờ riêng nhóm nhiều lượt."""
    for why, hold, opened in ((fd.NOT_READY_NOW, True, [M2]), ("info-proof không trả lời (TimeoutError)", True, []),
                              (fd.NOT_READY_NOW, False, [])):
        checks = []

        def ready(m):
            checks.append(m["miner"])
            return why if m["miner"] != M2 or checks.count(M2) < 4 else ""
        since = NOW if hold else NOW - 4000
        st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "long_wait": {"since": since}}}
        got, asked, logs, _ = _long_first(monkeypatch, st, free=("m2",), ready_fn=ready)
        assert got == opened, (why, hold, logs)
        assert checks.count(M2) == (4 if opened else 1), (why, hold, checks)
        t = [x for x, k in asked if k == "m2"]
        assert not opened or (t[-1] == 90 and any("kiểm lại sau 30 giây" in x for x in logs)), (t, logs)


def test_other_miners_are_used_in_the_same_run_when_the_hour_ends(monkeypatch, three_miners):
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "long_wait": {"since": NOW - 3400}}}
    got, asked, logs, _ = _long_first(monkeypatch, st, free=("m1", "m3"))
    assert len(got) == 1 and got[0] in (MINER, M3) and any("đã chờ nhóm nhiều lượt đủ 60 phút" in x for x in logs), logs
    assert min(t for t, k in asked if k != "m2") >= 200


def test_the_hour_starts_again_when_the_wallet_can_afford_the_group(monkeypatch, three_miners):
    """Hết giờ chờ trong lúc ví cạn tiền không được tính: faucet vừa trả thì vẫn ưu tiên nhóm đủ 1 giờ."""
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    old = {"since": NOW - 9000, "rich": False}
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "long_wait": dict(old)}}
    assert _long_first(monkeypatch, st, free=("m1", "m3"), balance_fn=lambda a: Decimal("50"))[0] == []
    assert st[fd.KEY]["long_wait"] == {"since": NOW, "rich": True}
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "long_wait": {**old, "rich": True}}}
    assert len(_long_first(monkeypatch, st, free=("m1", "m3"), balance_fn=lambda a: Decimal("50"))[0]) == 1


def test_a_once_cheap_group_miner_does_not_make_a_poor_wallet_look_rich(monkeypatch, three_miners):
    """27/12: M2 từng đòi 0.2 -> ví 6.11 bị coi là đủ tiền; faucet trả 10 thì mở ngay với nhóm khác, không chờ nhóm."""
    for k, v in {"MAX_FLOP": "1.25", "ESCROW_BY_OFFER": "on", "FEE_RESERVE": "4.5", "FEE_PER_SESSION": "1"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(M2): {"offer_min": [0.2, NOW - 100]}},
                   "long_wait": {"since": NOW - 3000}}}
    _long_first(monkeypatch, st, balance_fn=lambda a: Decimal("6.11"))
    assert st[fd.KEY]["long_wait"] == {"since": NOW - 3000, "rich": False}
    got, asked, *_ = _long_first(monkeypatch, st, now=NOW + 900, free=("m1", "m3"), balance_fn=lambda a: Decimal("16.11"))
    assert got == [] and {k for _, k in asked} == {"m2"} and st[fd.KEY]["long_wait"]["since"] == NOW + 900


def _full_group(**kw):
    return {fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(M2): {"ccap": [NOW, 1, 0, 0.0, 9, 5], **kw}}}}


def test_a_long_turn_miner_full_on_chain_is_asked_directly_every_three_seconds(monkeypatch, three_miners):
    """Đọc công suất trên chain mất ~15 giây một lần: hỏi thẳng miner, miner ký là có chỗ trở lại."""
    st = _full_group()
    got, asked, logs, _ = _long_first(monkeypatch, st, free=("m1", "m3"), free_at=100)
    assert got == [M2] and asked[:20] == [(t, "m2") for t in range(3, 61, 3)], (got, asked, logs)
    assert any("vừa có chỗ sau 102 giây canh" in x for x in logs) and st[fd.KEY]["miners"][fd._mkey(M2)]["ccap"][2:] == [1, 0.0, 9, 5]
    st = _full_group()
    got, asked, logs, _ = _long_first(monkeypatch, st)                             # vẫn kín: hỏi đều, không đổi trạng thái của miner
    assert got == [] and len(asked) == 160 and "wait_why" not in st[fd.KEY]["miners"][fd._mkey(M2)]


def test_a_signed_offer_the_chain_still_refuses_is_not_tried_again_in_the_run(monkeypatch, three_miners):
    """Miner ký offer nhưng chain vẫn báo kín lúc mở (chưa ký giao dịch, không mất phí): không gọi CLI lại mãi trong lượt."""
    got, asked, logs, r = _long_first(monkeypatch, _full_group(), free=("m2",), cli=MultiCLI(by_miner={M2: _refused(_FULL)}))
    assert got == [M2] and r["opened"] == 0 and any("vừa kín chỗ trên chain" in x for x in logs), (got, logs)


def test_long_only_never_falls_back_to_other_miners(monkeypatch, three_miners):
    """27/12 (chủ ví): tạm ngưng miner ngoài nhóm để chạy thử phiên nhiều lượt, kể cả khi đã chờ quá 1 giờ."""
    old = {"image": fd.DEFAULT_IMAGE, "long_wait": {"since": NOW - 90000, "rich": True}}
    monkeypatch.setenv("FLOP_DIRECT_LONG_ONLY", "on")
    st = {fd.KEY: json.loads(json.dumps(old))}
    got, asked, logs, _ = _long_first(monkeypatch, st, free=("m1", "m3"))
    assert got == [] and asked and {k for _, k in asked} == {"m2"} and max(t for t, _ in asked) >= 475, (got, asked[-3:])
    assert any("miner nhóm khác đang tạm ngưng" in x for x in logs) and not any("phút mới dùng" in x for x in logs), logs
    assert st[fd.KEY]["long_wait"]["since"] == NOW                               # bật lại: chờ nhóm đủ 1 giờ từ đầu
    st = {fd.KEY: json.loads(json.dumps(old))}
    assert _long_first(monkeypatch, st, free=("m1", "m3"), free_at=100)[0] == [M2]
    monkeypatch.setenv("FLOP_DIRECT_LONG_ONLY", "off")
    assert len(_long_first(monkeypatch, {fd.KEY: json.loads(json.dumps(old))}, free=("m1", "m3"))[0]) == 1
    monkeypatch.setenv("FLOP_DIRECT_LONG_ONLY", "on")
    monkeypatch.setenv("FLOP_DIRECT_LONG_FIRST_SEC", "0")
    assert not fd.long_group_only()                                              # tắt hẳn việc chờ nhóm: không khoá miner nào
    assert "vars.FLOP_DIRECT_LONG_ONLY || 'on' }}" in open(".github/workflows/agent_cron.yml", encoding="utf-8").read()


def test_long_first_off_keeps_using_every_miner(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_LONG_FIRST_SEC", "0")
    assert fd.long_first_sec() == 0
    st = {}
    cli = MultiCLI()
    monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", M2[:8])
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    step(st, cli, offers_fn=_gone, request_offer_fn=lambda ep: [offer()] if "m1" in ep else _busy_everywhere([])(ep))
    assert cli.miners() == [MINER] and "long_wait" not in st[fd.KEY]
    assert "vars.FLOP_DIRECT_LONG_FIRST_SEC || '3600' }}" in open(".github/workflows/agent_cron.yml", encoding="utf-8").read()


def test_slot_watch_uses_every_offer_signed_in_one_round_without_asking_again(monkeypatch, three_miners):
    """M2 và M3 cùng ký trong một vòng canh, mailbox 404: mở cả hai, không xin lại, không đụng tới miner còn kín."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "2")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    first, polled, mail = [], [], []

    def busy(ep):
        first.append(ep)
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []

    def poll(ep):
        polled.append(ep)
        for host, m, h in (("m2", M2, MH), ("m3", M3, MH2)):
            if host in ep and polled.count(ep) == 2:
                return [offer(miner=m, model_hash=h)]
        fd.OFFER_STATUS[ep] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    logs, st, cli = [], {}, MultiCLI()
    step(st, cli, offers_fn=lambda m, h: mail.append(m) or _gone(m, h), request_offer_fn=busy, watch_offer_fn=poll,
         log=logs.append)
    assert sorted(cli.miners()) == sorted([M2, M3]), logs
    assert len(first) == 3 and len(mail) == 1 and len(polled) == 6
    assert sum("vừa có chỗ" in x and "sau 6 giây canh" in x for x in logs) == 2, logs


def test_slot_watch_opens_on_a_paused_miner_that_resumes(monkeypatch, three_miners):
    """22/12: 4 miner ưu tiên đầu bảng cùng trả "tạm dừng"; chỉ canh miner hết chỗ thì bỏ sót chúng."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    polled = []

    def paused(ep):
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"miner_temporarily_paused"}'
        return []

    def poll(ep):
        polled.append(ep)
        return [offer(miner=M2, model_hash=MH)] if "m2" in ep and polled.count(ep) == 3 else paused(ep)
    cli, logs = MultiCLI(), []
    step({}, cli, offers_fn=_gone, request_offer_fn=paused, watch_offer_fn=poll, log=logs.append)
    assert cli.miners() == [M2] and any("vừa có chỗ sau 33 giây canh" in x for x in logs), logs


def test_slot_watch_drops_a_miner_that_fails_and_never_reserves_on_an_unusable_one(monkeypatch, three_miners):
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "60")
    polled = []

    def poll(ep):
        polled.append(ep)
        fd.OFFER_STATUS[ep] = ("HTTP 404" if "m2" in ep
                               else 'HTTP 503 {"error":"no free capacity for another offer"}')
        return []
    # M3: hết chỗ từ lượt trước, nhưng đang bị giữ vì phiên không rõ kết quả -> không được xin offer.
    held = {"wait_until": NOW + 100, "wait_why": fd.BUSY_WHY, "unknown_until": NOW + 9999}
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(M3): held}}}
    cli = MultiCLI()
    step(st, cli, offers_fn=_gone, request_offer_fn=_busy_everywhere([]), watch_offer_fn=poll)
    ms = st[fd.KEY]["miners"]
    assert not cli.miners() and polled.count("https://m1.example") == 20 and polled.count("https://m2.example") == 1
    assert not any("m3" in e for e in polled) and "404" in ms[fd._mkey(M2)]["wait_why"]


@pytest.mark.parametrize("fails,opened", [(2, True), (3, False)])
def test_slot_watch_forgives_a_miner_that_cannot_be_read_once_or_twice(monkeypatch, three_miners, fails, opened):
    """31/12: rớt mạng một nhịp lúc canh -> nghỉ 15 phút, cả nhóm rụng dần. Ba lần liền mới thôi canh, và ghi rõ lý do."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "120")
    polled = []

    def poll(ep):
        polled.append(ep)
        if "m2" in ep:
            if polled.count(ep) <= fails:
                raise TimeoutError("x")
            return [offer(miner=M2, model_hash=MH)]
        fd.OFFER_STATUS[ep] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    cli, logs, st = MultiCLI(), [], {}
    step(st, cli, offers_fn=_gone, request_offer_fn=_busy_everywhere([]), watch_offer_fn=poll, log=logs.append)
    assert cli.miners() == ([M2] if opened else []), logs
    assert any("thôi canh" in x and "3 lần không đọc được" in x and "TimeoutError" in x for x in logs) is not opened, logs
    if not opened:
        assert polled.count("https://m2.example") == 3
        assert st[fd.KEY]["miners"][fd._mkey(M2)]["wait_why"] == "không đọc được session-offers"


def test_refusals_seen_in_real_logs_are_named_correctly():
    w = lambda t: fd.offer_refusal_wait('HTTP 503 {"error":"%s"}' % t)
    assert w("the miner holds the most reservations the chain allows") == (180, fd.BUSY_WHY)
    assert fd.offer_declined('HTTP 503 {"error":"the miner holds the most reservations the chain allows"}')
    assert w("miner is busy: 1 sessions answering, 0 just opened, 2 offers") == (180, fd.BUSY_WHY)
    assert w("this miner is not accepting new sessions right now") == (300, fd.PAUSED_WHY)
    assert w("network fees are spiking; not accepting new sessions for now") == (300, fd.FEE_WHY)
    assert w("backend not serving") == (900, fd.UNREAD_WHY)


def test_slot_watch_keeps_looking_past_a_miner_that_wants_more_than_the_cap(monkeypatch, three_miners):
    """22/12: 12/15 miner "vừa có chỗ" đòi 10 FLOP với trần 1,25: không được tính là đã có offer, không hỏi lại."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setattr(fd, "SLOT_WATCH_BATCH", 1)
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1.25")
    asked, polled = [], []

    def poll(ep):
        polled.append(ep)
        if "m1" in ep:
            return [offer(miner=MINER, model_hash=MH, min_escrow=10 * 10 ** 18)]
        if "m2" in ep:
            return [offer(miner=M2, model_hash=MH, min_escrow=125 * 10 ** 16)]        # đúng bằng trần: dùng được
        fd.OFFER_STATUS[ep] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    logs, st, cli = [], {}, MultiCLI()
    step(st, cli, offers_fn=_gone, request_offer_fn=_busy_everywhere(asked), watch_offer_fn=poll, log=logs.append)
    assert cli.miners() == [M2] and polled.count("https://m1.example") == 1, (polled, logs)
    assert any("trên trần 1.25" in x and MINER[:8] in x for x in logs), logs
    # Lượt sau: miner vừa đòi quá trần không bị hỏi nữa, tới khi quá OVER_CAP_SEC.
    ms = st[fd.KEY]["miners"][fd._mkey(MINER)]
    ms.pop("wait_until")
    for later, want in ((3600, False), (fd.OVER_CAP_SEC + 60, True)):
        asked.clear()
        ms = {"offer_min": [10.0, NOW - later]}
        step({fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(MINER): ms}}}, MultiCLI(), offers_fn=_gone,
             request_offer_fn=_busy_everywhere(asked), watch_offer_fn=lambda ep: [])
        assert any("m1" in e for e in asked) is want
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "12")                                     # nâng trần: có tác dụng ngay
    asked.clear()
    step({fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(MINER): {"offer_min": [10.0, NOW - 60]}}}}, MultiCLI(),
         offers_fn=_gone, request_offer_fn=_busy_everywhere(asked), watch_offer_fn=lambda ep: [])
    assert any("m1" in e for e in asked)


def test_model_missing_from_the_catalog_only_skips_that_miner(monkeypatch, three_miners):
    """Một miner chạy model catalog đang thiếu không được làm dừng cả lượt."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)

    class C(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd and len(self.sessions()) < 4:                       # 1 lần + 3 lần thử lại
                self.fail_first = "model qwen/x is not in https://gw.example/v1/models right now"
            return super().__call__(cmd, env, timeout)
    st, logs, cli = {}, [], C()
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), log=logs.append)
    g = st[fd.KEY]
    held = [x for x in g["miners"].values() if x.get("wait_until")]
    assert r["outcome"] == "opened" and len(cli.sessions()) == 5 and not g.get("wait_until"), logs
    assert len(held) == 1 and held[0]["wait_until"] == NOW + 900 and not held[0].get("fail_streak")


def test_slot_watch_asks_a_full_miner_every_3s_and_a_paused_one_every_15s(monkeypatch, three_miners):
    naps, polled = [], []
    monkeypatch.setattr(fd, "_sleep", naps.append)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "60")

    def busy(ep):
        fd.OFFER_STATUS[ep.rstrip("/")] = ('HTTP 503 {"error":"miner_temporarily_paused"}' if "m2" in ep
                                           else 'HTTP 503 {"error":"no free capacity for another offer"}')
        return []

    def poll(ep):
        polled.append((sum(naps), ep))
        return busy(ep)
    step({}, MultiCLI(), offers_fn=_gone, request_offer_fn=busy, watch_offer_fn=poll)
    at = {h: [t for t, ep in polled if h in ep] for h in ("m1", "m2", "m3")}
    assert at["m1"] == at["m3"] == list(range(3, 61, 3)) and at["m2"] == [3, 18, 33, 48], at


def test_slot_watch_puts_miners_known_to_take_a_deposit_under_the_cap_first(monkeypatch, three_miners):
    """M1 từng đòi quá trần (đã quá 6 giờ nên được canh lại), M2 chưa biết giá, M3 từng nhận 0,5: chỉ đủ chỗ canh 2 miner."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setattr(fd, "SLOT_WATCH_N", 2)
    monkeypatch.setattr(fd, "SLOT_WATCH_BATCH", 1)
    for k, v in {"SLOT_WATCH_SEC": "6", "MAX_FLOP": "1.25", "ESCROW_BY_OFFER": "on"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    old = NOW - fd.OVER_CAP_SEC - 60
    st = {fd.KEY: {"image": fd.DEFAULT_IMAGE, "miners": {fd._mkey(MINER): {"offer_min": [4, old]},
                                                         fd._mkey(M3): {"offer_min": [0.5, old]}}}}
    polled = []

    def poll(ep):
        polled.append(ep)
        fd.OFFER_STATUS[ep] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    step(st, MultiCLI(), offers_fn=_gone, request_offer_fn=_busy_everywhere([]), watch_offer_fn=poll)
    assert [e[8:10] for e in polled] == ["m3", "m2", "m3", "m2"], polled


def test_slot_watch_gives_up_after_its_budget(monkeypatch, three_miners):
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "60")

    def req(endpoint):
        fd.OFFER_STATUS[endpoint.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []

    logs, cli = [], MultiCLI()
    step({}, cli, offers_fn=_no_indexer, request_offer_fn=req, log=logs.append)
    assert not cli.miners() and any("canh chỗ 60s không miner nào có chỗ" in x for x in logs), logs


def test_the_faucet_keeps_its_rhythm_while_the_bot_watches_for_a_free_slot(monkeypatch, three_miners):
    """24/12: canh chỗ ~8 phút mỗi lượt không gọi bước faucet -> lỡ 4/12 khung giờ xin trong lúc ví cạn."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "60")
    ticks, logs = [], []

    def req(endpoint):
        fd.OFFER_STATUS[endpoint.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []

    def tick():
        ticks.append(1)
        raise RuntimeError("faucet hỏng không được làm hỏng lượt")

    step({}, MultiCLI(), offers_fn=_no_indexer, request_offer_fn=req, tick_fn=tick, log=logs.append)
    assert len(ticks) >= 12 and any("canh chỗ 60s không miner nào có chỗ" in x for x in logs), ticks


def test_the_faucet_keeps_its_rhythm_while_the_bot_ranks_and_asks_miners(monkeypatch, three_miners):
    """27/12 02:35Z: lượt bắt đầu 02:34:37, xếp hạng và dò miner tới 02:40:11 mới gọi lại bước faucet -> mất cả khung."""
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "0")
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    seen = []

    def history(a):
        seen.append("đọc")
        return _paid_rows(40, age=3700)

    step({}, MultiCLI(), offers_fn=_no_indexer, request_offer_fn=lambda e: [], miner_history_fn=history,
         ready_fn=lambda m: seen.append("dò") or "miner báo chưa ready", tick_fn=lambda: seen.append("tick"))
    assert seen.count("đọc") >= 3 and seen.count("dò") == 3, seen
    slow = [i for i, x in enumerate(seen) if x != "tick"]
    assert all(seen[i - 1] == "tick" for i in slow), seen                 # trước mỗi việc chậm đều có một lần gọi


@pytest.mark.parametrize("bal,age,by_offer,stops", [
    ("0.48", 60, "on", True), ("0.5", 60, "on", False),              # đủ mức thấp nhất từng biết: vẫn dò
    ("0.48", 7 * 3600, "on", False),                                  # giá đã cũ: dò lại một lượt, phòng miner hạ giá
    ("0.48", 60, "off", False)])
def test_a_wallet_below_every_known_deposit_stops_before_asking_any_miner(monkeypatch, three_miners, bal, age, by_offer, stops):
    for k, v in {"MULTITURN": "on", "ESCROW_BY_OFFER": by_offer, "MAX_FLOP": "1.25", "FEE_RESERVE": "0",
                 "FEE_PER_SESSION": "0"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "0")
    asked = []
    st = {fd.KEY: {"mt_cfg_reset": fd.MT_CFG_RESET_TAG, "miners": {
        fd._mkey(MINER): {"offer_min": [1.0, NOW - age]}, fd._mkey(M2): {"offer_min": [0.5, NOW - 8 * 3600]},
        fd._mkey(M3): {"offer_min": [0.05, NOW - 3 * 86400]}}}}                # giá từ nhiều ngày trước: không còn tính
    r = step(st, MultiCLI(), offers_fn=_no_indexer, request_offer_fn=lambda e: asked.append(e) or [],
             balance_fn=lambda a: Decimal(bal))
    assert (not asked and r["outcome"] == "low_balance" and "0.5 FLOP" in r["reason"]) is stops, (r, asked)


def test_orphaned_multiturn_channel_is_tracked_as_error_for_recovery(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st = {}
    step(st, LaunchCLI(state="orphaned", turns=4), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    p = st[fd.KEY]["pending"][0]
    assert p["channel"] == CH and p["error"] == fd.MT_ORPHAN_ERR


def test_channel_locked_for_hours_stops_counting_as_waiting(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PENDING", "1")
    old = NOW - fd.STUCK_OPEN_SEC - 60
    st = {fd.KEY: {"pending": [{"channel": CH, "ts": old, "network": "testnet", "miner": MINER, "max_flop": "1",
                                "rec_tries": fd.RECOVER_MAX_TRIES}]}}
    locked = {"agent": ADDR, "paymentStatus": "LOCKED", "status": "open", "observationHead": "finalized"}
    logs, cli = [], MultiCLI()
    r = step(st, cli, explorer={CH: locked}, log=logs.append, offers_fn=_offers_for(MINER, M2, M3))
    p = next(x for x in st[fd.KEY]["pending"] if x["channel"] == CH)
    assert p.get("error") and r["outcome"] == "opened" and MINER not in cli.miners(), (r, logs)


def test_force_flag_on_a_channel_still_locked_for_hours_is_dropped_and_recovered(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_MAX_PENDING", "1")
    old = NOW - fd.STUCK_OPEN_SEC - 60
    st = {fd.KEY: {"pending": [{"channel": CH, "ts": old, "network": "testnet", "miner": MINER, "max_flop": "1",
                                "force": True, "mt": True}]}}
    locked = {"agent": ADDR, "paymentStatus": "LOCKED", "status": "open", "observationHead": "finalized"}
    r = step(st, MultiCLI(), explorer={CH: locked}, offers_fn=_offers_for(MINER, M2, M3))
    p = next(x for x in st[fd.KEY]["pending"] if x["channel"] == CH)
    assert "force" not in p and p.get("error") and r["outcome"] == "opened"


def test_orphaned_multiturn_channel_is_not_marked_force(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st = {}
    step(st, LaunchCLI(state="orphaned", turns=4), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert "force" not in st[fd.KEY]["pending"][0]


def test_recover_off_by_default_reads_chain_without_seed(monkeypatch):
    """18/12: phí chain 100x -> mặc định KHÔNG gửi timeout; vẫn đọc chain ở chế độ dry, không truyền seed."""
    import flop_direct as fd
    monkeypatch.delenv("FLOP_DIRECT_RECOVER", raising=False)
    assert fd.recover_send_on() is False
    monkeypatch.setattr(fd, "recover_rpc", lambda n: "wss://x")
    monkeypatch.setattr(fd, "recover_command", lambda e: ["node"])
    seen = {}
    cid = "0x" + "ab" * 32

    def runner(cmd, env, timeout):
        seen.update(env)
        return 0, json.dumps({"channel": cid, "state": "open", "action": "timeout"}) + "\n", ""
    res = fd.recover_channels([cid], wkey=None, addr="5Abc", network="testnet", runner=runner, log=lambda m: None)
    assert seen.get("FLOP_RECOVER_DRY") == "1" and "FLOP_RECOVER_SECRET" not in seen
    logs = []
    g = {"pending": [{"channel": cid, "ts": 1}]}
    fd._apply_pending_recover(g, {}, res, 100, logs.append, lambda m: None)
    assert g["pending"] and not g["pending"][0].get("rec_tx")
    assert any("KHÔNG gửi" in m for m in logs)
    monkeypatch.setenv("FLOP_DIRECT_RECOVER", "1")
    assert fd.recover_send_on() is True


def test_only_the_approved_channels_are_refunded_while_recovery_is_off(monkeypatch):
    """31/12: chủ ví duyệt lấy lại cọc đúng hai kênh; kênh khác vẫn chỉ đọc, và lệnh bị chain từ chối không gửi mãi."""
    monkeypatch.delenv("FLOP_DIRECT_RECOVER", raising=False)
    monkeypatch.setenv("FLOP_DIRECT_RECOVER_ONLY", f"{CH.upper().replace('0X', '0x')}, 0xabc")
    monkeypatch.setattr(fd, "recover_rpc", lambda n: "wss://x")
    monkeypatch.setattr(fd, "recover_command", lambda e: ["node"])
    monkeypatch.setattr(fd.fg, "_raw_priv", lambda k: b"\x01" * 32)
    runs, fail = [], []

    def runner(cmd, env, timeout):
        runs.append((env["FLOP_RECOVER_CHANNELS"], "FLOP_RECOVER_SECRET" in env, env.get("FLOP_RECOVER_DRY")))
        r = {"channel": env["FLOP_RECOVER_CHANNELS"], "state": "open", "action": "timeout"}
        if "FLOP_RECOVER_SECRET" in env:
            r.update({"ok": False, "error": str(fail[0])} if fail else {"ok": True, "tx": "0x" + "1" * 64, "refunded": "4"})
        return 0, json.dumps(r) + "\n", ""
    g = {"pending": [{"channel": CH2, "ts": 1}, {"channel": CH, "ts": 1}]}

    def go():
        runs.clear()
        res = fd.recover_channels([CH2, CH], wkey=None, addr=ADDR, network="testnet", runner=runner, log=lambda m: None,
                                  only=fd.recover_only(g["pending"]))
        fd._apply_pending_recover(g, {}, res, 100, lambda m: None, lambda m: None)
        return list(runs)
    fail.append(1)
    assert go() == go() == [(CH2, False, "1"), (CH, True, None)]
    assert go() == [(f"{CH2},{CH}", False, "1")]                                    # chain từ chối 2 lần: thôi, chỉ đọc
    g["pending"][1].pop("rec_rejects")
    fail[0] = "Transaction outcome unconfirmed (Timeout, 0x1); reconcile finalized state"
    assert all(go()[1][1] for _ in range(3)) and "rec_rejects" not in g["pending"][1]      # chưa vào block: không tốn phí, thử tiếp
    fail.clear()
    assert go()[1] == (CH, True, None) and g["pending"][1]["rec_tx"] and not g["pending"][0].get("rec_tx")
    assert fd.recover_only(g["pending"]) == set()                                   # đã gửi: không gửi lại
    ids = _wf("FLOP_DIRECT_RECOVER_ONLY").split()
    assert [x[:10] for x in ids] == ["0xa25213a5", "0x44205b1b", "0x04e93a03", "0x5c696269", "0x57fd2419", "0xaeec5145"]          # chỉ các kênh chủ ví đã duyệt
    assert all(fd._CHANNEL_RE.match(x) for x in ids) and _wf("FLOP_DIRECT_RECOVER") == "0"


@pytest.mark.parametrize("priority", ["0.1", "0.2"])         # nâng phí mở kênh không được đẩy phí hoàn cọc qua trần
def test_the_two_approved_channels_go_in_one_batch_with_a_tip_and_a_fee_limit(monkeypatch, priority):
    """31/12: lệnh timeout phí ưu tiên 0 không vào nổi block; hai kênh gửi riêng tốn 2,78 FLOP, gửi chung 2,63."""
    monkeypatch.delenv("FLOP_DIRECT_RECOVER", raising=False)
    monkeypatch.setenv("FLOP_DIRECT_RECOVER_ONLY", f"{CH} {CH2}")
    monkeypatch.setenv("FLOP_DIRECT_OPEN_PRIORITY_FLOP", priority)
    st = _settle_unknown({})
    now = NOW + fd.RECOVER_AFTER_SEC + 60
    st[fd.KEY]["pending"].append({**st[fd.KEY]["pending"][0], "channel": CH, "rec_at": now - 60})    # vừa thử 1 phút trước
    ok = {"state": "open", "action": "timeout", "ok": True, "tx": "0xt", "refunded": "1"}
    cli = RecoverCLI(recover={CH: ok, CH2: ok})
    step(st, cli, explorer={CH2: _locked(), CH: _locked()}, now=now)
    env = cli.recover_calls[0]["env"]
    assert len(cli.recover_calls) == 1 and set(env["FLOP_RECOVER_CHANNELS"].split(",")) == {CH, CH2}
    assert env["FLOP_RECOVER_TIP_ATOMS"] == str(125 * 10 ** 15) and env["FLOP_RECOVER_MAX_FEE_ATOMS"] == str(29 * 10 ** 17)
    assert "FLOP_RECOVER_TIP_ATOMS" in cli.recover_calls[0]["cmd"] and "FLOP_RECOVER_MAX_FEE_ATOMS" in cli.recover_calls[0]["cmd"]


_FAKE_CHAIN = """
const S = JSON.parse(process.env.SCENE); let block = 1000, reads = 0; const nonce0 = 611; const chain = {}; const sent = [];
const num = (n) => ({ toNumber: () => n, toString: () => String(n) });
const landed = (upto) => Object.values(chain).filter((x) => x.at <= upto).length;
const mk = (ids) => ({ method: { section: "computeChannel", method: "batchTimeout" }, paymentInfo: async () => ({ partialFee: S.fee ?? "2634000000000000000" }),
  async signAsync(p, o) { return { ...this, ids, o, isSigned: true, signer: p.address, nonce: num(Number(o.nonce)), hash: { toHex: () => "0x" + String(sent.length + 1).repeat(64) } }; } });
const at = (n) => ({ query: { system: { account: async () => ({ nonce: num(nonce0 + landed(n)) }),
    events: async () => chain[n] ? (S.reject ? [["system", "ExtrinsicFailed", ["NotOpen"]]] : chain[n].tx.ids.map((c) => ["computeChannel", "TimedOutRefunded", [{ toHex: () => c }, "7"]]))
      .map(([section, method, data]) => ({ phase: { isApplyExtrinsic: true, asApplyExtrinsic: num(0) }, event: { section, method, data } })) : [] },
  computeChannel: { channels: async () => ({ isSome: true, unwrap: () => ({ toJSON: () => ({ agent: process.env.FLOP_RECOVER_ADDR, state: { open: null }, openedAt: 1, sla: { maxDuration: 10 } }) }) }) } } });
const id = (h) => Number(String(h).slice(1));
export const connectFlopApi = async () => ({ ...at(9e9), at: async (h) => at(id(h)), disconnect: async () => {}, tx: { computeChannel: { batchTimeout: mk } },
  registry: { createType: (_, o) => ({ ...o, asMortalEra: { death: (b) => b + o.period } }) },
  rpc: { system: { accountNextIndex: async () => num(nonce0 + (S.pending ? 1 : 0)) },
    author: { pendingExtrinsics: async () => S.pending ? [{ isSigned: true, signer: process.env.FLOP_RECOVER_ADDR, nonce: num(nonce0), method: { section: "computeChannel", method: S.pending } }] : [],
      submitExtrinsic: async (tx) => { sent.push(tx); console.error(JSON.stringify({ nonce: tx.o.nonce, tip: String(tx.o.tip), period: tx.o.era.period, birth: tx.o.era.current }));
        if (sent.length === S.land) { const n = tx.o.era.current + tx.o.era.period - 1; chain[n] = { at: n, tx }; } } },
    chain: { getFinalizedHead: async () => { block += 3; if (S.drop && ++reads % 4 === 0) throw new Error("WebSocket is not connected"); return "#" + (block - 2); },
      getHeader: async (h) => ({ number: num(h ? id(h) : block) }), getBlockHash: async (n) => "#" + n,
      getBlock: async (h) => ({ block: { extrinsics: chain[id(h)] ? [chain[id(h)].tx] : [] } }) } } });
export const computeChannel = { FlopChainSubmitter: class {}, ComputeChannelChainClient: class {} };
"""


@pytest.mark.parametrize("scene,tries,want", [
    ({"land": 1}, 1, "ok"), ({"land": 4}, 4, "ok"), ({"land": 3, "drop": True}, 3, "ok"), ({"land": 2, "pending": "timeout"}, 2, "ok"),
    ({"land": 0, "budget": 300}, None, "no fee was paid"), ({"land": 2, "reject": True}, 2, "Tx failed: NotOpen"),
    ({"land": 1, "pending": "openChannel"}, 0, "not sent: another transaction"), ({"land": 1, "fee": "2700000000000000000"}, 0, "not sent: fee")])
def test_refund_is_resent_with_one_nonce_until_a_block_takes_it(tmp_path, scene, tries, want):
    """31/12: chain nghẽn chỉ lấy ~20-35% lệnh đủ phí, ở block cuối trước hạn. Thử lại không bao giờ được thành hai lệnh."""
    import subprocess
    node = _node()
    for name, src in {"@flop-labs/sdk": _FAKE_CHAIN, "@polkadot/keyring": "export class Keyring { addFromSeed() { return { address: process.env.FLOP_RECOVER_ADDR }; } }",
                      "@polkadot/util-crypto": "export const cryptoWaitReady = async () => {}; export const decodeAddress = (a) => Buffer.from(String(a));"}.items():
        d = tmp_path / "node_modules" / name
        d.mkdir(parents=True)
        (d / "package.json").write_text('{"type":"module","main":"index.js"}')
        (d / "index.js").write_text(src, encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "SCENE": json.dumps(scene), "FLOP_RECOVER_ADDR": ADDR, "FLOP_RECOVER_SECRET": "0x" + "1" * 64,
           "FLOP_RECOVER_CHANNELS": f"{CH},{CH2}", "FLOP_RECOVER_TIP_ATOMS": "125000000000000000", "FLOP_RECOVER_MAX_FEE_ATOMS": "2900000000000000000",
           "FLOP_RECOVER_POLL_MS": "1", "FLOP_RECOVER_BUDGET_MS": str(scene.get("budget", 20000))}
    p = subprocess.run([node, "--input-type=module", "-e", open(fd.RECOVER_SCRIPT, encoding="utf-8").read()], cwd=tmp_path, capture_output=True,
                       text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    rows = [json.loads(x) for x in p.stdout.splitlines()][:-1]
    sent = [json.loads(x) for x in p.stderr.splitlines() if x.startswith("{")]
    assert {r["channel"] for r in rows} == {CH, CH2} and {s["nonce"] for s in sent} <= {"611"}      # luôn một nonce: tối đa một lệnh được nhận
    assert all(s["tip"] == str(25 * 10 ** 16) and s["period"] == 16 for s in sent)
    assert all(b["birth"] >= a["birth"] + a["period"] for a, b in zip(sent, sent[1:]))               # chỉ ký lại khi lệnh trước đã hết hạn
    assert len(sent) == tries if tries is not None else len(sent) > 2
    if want == "ok":
        assert all(r["ok"] is True and r["refunded"] == "7" and r["tries"] == tries for r in rows)
    else:
        assert all(r["ok"] is False and want in r["error"] for r in rows)
        assert bool(fd._RECOVER_FREE_RE.search(rows[0]["error"])) is ("Tx failed" not in want)       # chỉ lệnh bị từ chối trong block mới tính phí


def test_operator_key_groups_nodes_of_one_operator():
    assert fd.operator_key("https://m51.flopmesh.com") == "flopmesh.com"
    assert fd.operator_key("https://m01-flop.quantnode.xyz:8443/x") == "quantnode.xyz"
    assert fd.operator_key("https://flop-miner.tail83baeb.ts.net") == "tail83baeb.ts.net"
    assert fd.operator_key("http://1.2.3.4:8080") == "1.2.3.4"
    assert fd.operator_key("https://s0.k45tv9j2.flop.surf.computer") == "k45tv9j2.flop.surf.computer"
    assert fd.operator_key("https://204-12-188-117.sslip.io") == "204-12-188-117.sslip.io"


def test_catalog_miners_reads_price_sources():
    rows = [{"id": "qwen/qwen3-14b", "x-flop": {"price_sources": [{"miner_address": MINER}]}}]
    assert fd.catalog_miners(rows, "Qwen/Qwen3-14B") == [MINER]
    assert fd.catalog_miners(rows, "other") is None and fd.catalog_miners(None, "qwen/qwen3-14b") is None


def test_miner_overload_holds_the_whole_operator(monkeypatch, three_miners):
    """18/12: flopmesh hỏng lượt đầu 'Pre-lock queue deadline' ở 9 nút lần lượt -> tạm bỏ cả cụm cùng tên miền."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    err = 'turn 1: HTTP 422 {\\"error\\":\\"AbortError: Pre-lock queue deadline exceeded\\"}'
    logs, st = [], {}
    step(st, LaunchCLI(state="orphaned", turns=0, error=err), offers=[offer(min_escrow=5 * 10 ** 17)],
         prompts=["Q?"], log=logs.append)
    hold = st[fd.KEY]["op_hold"]
    assert len(hold) == 1 and "pre-lock queue deadline" in list(hold.values())[0]["why"], logs
    assert any("tạm bỏ cả cụm miner" in x for x in logs)
    assert any('AbortError: Pre-lock queue deadline exceeded"' in x for x in logs), logs


_ERR_502 = ('turn 9: HTTP 422 {\\"error\\":{\\"type\\":\\"api_error\\",\\"message\\":\\"FLOP turn failed: '
            'https://n1.pool.example/session/turn → 502 \\",\\"code\\":\\"turn_failed\\"}}')


def _pool_env(monkeypatch, order):
    """Ba miner, hai nút đầu cùng cụm pool.example."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    hosts = {MINER: "n1.pool.example", M2: "n2.pool.example"}
    monkeypatch.setenv("FLOP_DIRECT_MINERS", "\n".join(f"{a} https://{hosts[a]} qwen/qwen3-14b" for a in order))


def _fail_502(st, at, monkeypatch, miner, **kw):
    _pool_env(monkeypatch, [miner])
    logs = []
    cli = LaunchCLI(channels=(CH if miner == MINER else CH2,), state="orphaned", turns=8, error=_ERR_502)
    step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], now=at, log=logs.append, **kw)
    return cli, logs


def test_two_nodes_failing_502_hold_the_operator_for_30_minutes(monkeypatch, three_miners):
    """23/12: thefmdev hỏng 502 lần lượt ở 3 nút -> nút thứ hai hỏng thì nghỉ cả cụm 30 phút, tính từ LÚC HỎNG."""
    st = {}
    cli, logs = _fail_502(st, NOW, monkeypatch, MINER)
    assert len(cli.sessions()) == 1 and not st[fd.KEY].get("op_hold"), logs         # một nút: chưa nghỉ cả cụm
    t = [0]

    def clock():
        return t[0]

    class Slow(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd:
                t[0] += 600                                                          # phiên chạy 10 phút rồi hỏng
            return super().__call__(cmd, env, timeout)
    _pool_env(monkeypatch, [M2])
    at, logs = NOW + 900, []
    step(st, Slow(channels=(CH2,), state="orphaned", turns=8, error=_ERR_502), now=at, clock=clock, log=logs.append,
         offers=[offer(miner=M2, min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    hold = st[fd.KEY]["op_hold"]["pool.example"]
    assert hold["until"] == at + 600 + fd.OP_502_HOLD_SEC, logs
    assert any("tạm bỏ cả cụm miner pool.example 30 phút — 2 nút lỗi 502" in x for x in logs), logs


def test_operator_held_for_502_is_not_opened_until_the_hold_ends(monkeypatch, three_miners):
    for left, n in ((60, 0), (-1, 1)):
        _pool_env(monkeypatch, [MINER])
        cli, st = LaunchCLI(), {fd.KEY: {"op_hold": {"pool.example": {"until": NOW + left, "miner": M2, "why": "x"}}}}
        step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
        assert len(cli.sessions()) == n


def test_502_hold_needs_two_nodes_of_one_operator_close_together():
    W = fd.OP_502_WINDOW_SEC
    g = {}
    assert fd.note_op_502(g, "a.example", MINER, NOW) == 0
    assert fd.note_op_502(g, "a.example", MINER, NOW + 60) == 0                      # cùng một nút hỏng lại
    assert fd.note_op_502(g, "b.example", M2, NOW + 60) == 0                         # cụm khác
    assert fd.note_op_502(g, "a.example", M2, NOW + 60 + W) == 0                     # quá cách xa nhau
    assert not g.get("op_hold")
    assert fd.note_op_502(g, "a.example", MINER, NOW + 120 + W) == 2
    assert g["op_hold"]["a.example"]["until"] == NOW + 120 + W + fd.OP_502_HOLD_SEC


def test_502_hold_never_shortens_a_longer_hold():
    g = {"op_hold": {"a.example": {"until": NOW + 9000}}, "op_502": {"a.example": {"x": NOW}}}
    assert fd.note_op_502(g, "a.example", MINER, NOW) == 0 and g["op_hold"]["a.example"]["until"] == NOW + 9000


@pytest.mark.parametrize("err,hit", [
    ("FLOP turn failed: https://m/session/turn → 502 ", True), ("https://m/session/turn → 502 <!DOCTYPE html>", True),
    ("https://m/session/turn → 500 {}", False), ("https://m/session/turn → 5021", False), ("got 502 tokens", False)])
def test_502_pattern_matches_only_a_miner_502(err, hit):
    assert bool(fd.OP_502_RE.search(err)) is hit


def test_502_failures_survive_the_kv_backup_and_expire():
    g = {"op_502": {"a.example": {"x": NOW - 60, "y": NOW - fd.OP_502_WINDOW_SEC}, "b.example": {"z": 1}}}
    for level in (0, 1):
        assert fd.durable_view(g, level=level, now=NOW)["op_502"] == {"a.example": {"x": NOW - 60}}
    st = {}
    assert fd.restore(st, fd.durable_view(g, now=NOW)) and st[fd.KEY]["op_502"] == {"a.example": {"x": NOW - 60}}


def test_miner_missing_from_gateway_catalog_is_skipped(three_miners):
    logs, cli = [], CLI()
    st = {fd.KEY: {"cat_seen_since": NOW - fd.CATALOG_SEEN_SEC - 1}}
    step(st, cli, catalog_fn=lambda model: [M2], log=logs.append)
    assert any("bỏ qua miner" in x and "catalog gateway chưa có giá" in x for x in logs), logs
    assert not any(c.get("miner") == MINER for c in getattr(cli, "opened", []))


def test_catalog_matching_no_listed_miner_is_ignored(three_miners):
    logs, cli = [], CLI()
    step({}, cli, catalog_fn=lambda model: [], log=logs.append)
    assert any("không lọc theo catalog" in x for x in logs) and any("session" in c["cmd"] for c in cli.calls), logs


def test_old_orphan_stops_blocking_its_miner_when_recovery_is_off(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_RECOVER", "0")
    old = NOW - fd.OWN_COOLDOWN_SEC - 60
    st = {fd.KEY: {"pending": [{"channel": CH, "ts": old, "network": "testnet", "miner": MINER, "max_flop": "1",
                                "error": fd.MT_ORPHAN_ERR, "mt": True}]}}
    cli = CLI()
    r = step(st, cli)
    assert r["outcome"] != "pending" and any("session" in c["cmd"] for c in cli.calls), r


def test_focus_miners_open_first(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    monkeypatch.setenv("FLOP_DIRECT_FOCUS_MINERS", M3[:8])
    logs = []
    step({}, MultiCLI(), log=logs.append)
    assert any(f"chọn theo kết quả của ví (0 kênh/24h): {M3[:8]}" in x for x in logs), logs


def test_focus_group_tries_high_escrow_miners_first(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    monkeypatch.setenv("FLOP_DIRECT_FOCUS_MINERS", f"{MINER[:8]} {M3[:8]}")
    monkeypatch.setenv("FLOP_DIRECT_FOCUS_HIGH_ESCROW", "on")
    st = {fd.KEY: {"miners": {fd._mkey(M3): {"offer_min": [1.25, NOW - 60]},
                              fd._mkey(MINER): {"offer_min": [0.5, NOW - 60]}}}}
    logs = []
    step(st, MultiCLI(), log=logs.append)
    assert any(f"chọn theo kết quả của ví (0 kênh/24h): {M3[:8]}… chưa thử, {MINER[:8]}" in x for x in logs), logs


def test_offer_min_is_remembered_and_expires():
    st = {}
    fd.note_offer_min(st, "2.75", NOW)
    assert fd.offer_min_known(st, NOW + 60) == 2.75 and fd.offer_min_known(st, NOW + fd.OFFER_MIN_TTL_SEC + 1) == 0


def test_catalog_snapshot_miss_does_not_skip_a_recently_seen_miner(three_miners):
    logs = []
    st = {fd.KEY: {"cat_seen_since": NOW - fd.CATALOG_SEEN_SEC - 1, "cat_seen": {fd._mkey(MINER): NOW - 3600}}}
    step(st, CLI(), catalog_fn=lambda model: [M2], log=logs.append)
    assert not any(MINER[:8] in x and "catalog gateway chưa có giá" in x for x in logs), logs


def test_catalog_only_learns_during_the_first_day(three_miners):
    logs = []
    step({}, CLI(), catalog_fn=lambda model: [M2], log=logs.append)
    assert not any("catalog gateway chưa có giá" in x for x in logs), logs


# --- chốt lượt đã xong của kênh bỏ dở (flop_settle.mjs) + miner chậm -----------------------------------------------

class SettleLaunchCLI(LaunchCLI):
    """LaunchCLI + script chốt: lệnh node có FLOP_SETTLE_CHANNELS trả các dòng JSON trong `settle`; lượt có `secs`."""

    def __init__(self, settle=None, secs=None, **kw):
        super().__init__(**kw)
        self.settle, self.secs, self.settle_calls = settle or {}, list(secs or []), []

    def __call__(self, cmd, env, timeout):
        if "--entrypoint" in cmd and "FLOP_SETTLE_CHANNELS" in env:
            self.settle_calls.append({"cmd": list(cmd), "env": dict(env)})
            ids = env["FLOP_SETTLE_CHANNELS"].split(",")
            lines = [json.dumps({"channel": c, **self.settle[c]}) for c in ids if c in self.settle]
            return 0, "\n".join(lines + [json.dumps({"done": True})]), ""
        rc, so, se = super().__call__(cmd, env, timeout)
        if "launch" in cmd and self.secs:
            out = []
            for line in so.splitlines():
                d = json.loads(line) if line.startswith("{") else None
                if d and d.get("ev") == "turn" and d["i"] <= len(self.secs):
                    d["secs"] = self.secs[d["i"] - 1]
                    line = json.dumps(d)
                out.append(line)
            so = "\n".join(out)
        return rc, so, se


_DEADLINE_ERR = 'turn 3: HTTP 504 {\\"error\\":\\"TimeoutError: session inference deadline exceeded\\"}'


def _mt_env(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_SETTLE_VERIFIED", "on")


def test_settle_verified_is_off_by_default(monkeypatch):
    monkeypatch.delenv("FLOP_DIRECT_SETTLE_VERIFIED", raising=False)
    assert fd.settle_verified_mode() == "off"


def test_orphan_with_verified_turns_is_force_settled(monkeypatch):
    _mt_env(monkeypatch)
    ok = {"action": "settle", "state": "open", "ok": True, "tx": "0xf5" + "1" * 62, "challengeEnd": "900", "verified": 2}
    cli = SettleLaunchCLI(state="orphaned", turns=2, error=_DEADLINE_ERR, settle={CH: ok})
    logs, st = [], {}
    step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
    c = cli.settle_calls[0]
    name = cli.sessions()[0]["cmd"][cli.sessions()[0]["cmd"].index("--agent-name") + 1]
    assert c["env"]["FLOP_SETTLE_DIR"] == f"/work/home/{name}/.flop/agents/wallet/{name}"
    assert c["env"]["FLOP_SETTLE_CHANNELS"] == CH and c["env"]["FLOP_SETTLE_ADDR"] == ADDR
    assert c["cmd"][c["cmd"].index("--entrypoint") + 1] == "node" and any(a.endswith(":/work") for a in c["cmd"])
    secret = c["env"]["FLOP_SETTLE_SECRET"]
    assert len(secret) == 66 and not any(secret in a for a in c["cmd"]) and "FLOP_SETTLE_DRY" not in c["env"]
    p = st[fd.KEY]["pending"][0]
    assert p["force"] is True and p["fs_tx"] == ok["tx"] and not p.get("error"), p
    assert any("đã chốt 2 lượt đã xong" in x for x in logs), logs
    assert not any("ab" * 32 in x for x in logs)


def test_orphan_without_verified_turns_is_not_settled(monkeypatch):
    _mt_env(monkeypatch)
    cli = SettleLaunchCLI(state="orphaned", turns=0, error=_DEADLINE_ERR.replace("turn 3", "turn 1"))
    st = {}
    step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert cli.settle_calls == [] and st[fd.KEY]["pending"][0]["error"] == fd.MT_ORPHAN_ERR


def test_failed_force_settle_keeps_the_orphan_for_refund(monkeypatch):
    _mt_env(monkeypatch)
    bad = {"action": "settle", "state": "open", "ok": False, "error": "RequiredToplocEvidenceMissing",
           "keys": ["agent", "state"]}
    cli = SettleLaunchCLI(state="orphaned", turns=2, error=_DEADLINE_ERR, settle={CH: bad})
    logs, st = [], {}
    step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
    p = st[fd.KEY]["pending"][0]
    assert p["error"] == fd.MT_ORPHAN_ERR and not p.get("force")
    assert any("không chốt được kênh bỏ dở" in x and "RequiredToplocEvidenceMissing" in x for x in logs), logs


def test_settle_dry_mode_sends_no_secret_and_off_mode_runs_nothing(monkeypatch):
    _mt_env(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_SETTLE_VERIFIED", "dry")
    cli = SettleLaunchCLI(state="orphaned", turns=2, error=_DEADLINE_ERR,
                          settle={CH: {"action": "settle", "state": "open", "payable": "1", "verified": 2}})
    logs, st = [], {}
    step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
    env = cli.settle_calls[0]["env"]
    assert env["FLOP_SETTLE_DRY"] == "1" and "FLOP_SETTLE_SECRET" not in env
    assert st[fd.KEY]["pending"][0]["error"] == fd.MT_ORPHAN_ERR
    assert any("chỉ đọc" in x and "đủ điều kiện" in x for x in logs), logs
    monkeypatch.setenv("FLOP_DIRECT_SETTLE_VERIFIED", "off")
    cli2 = SettleLaunchCLI(state="orphaned", turns=2, error=_DEADLINE_ERR)
    step({}, cli2, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert cli2.settle_calls == []


def test_force_settled_orphan_waits_for_finalize_instead_of_refund():
    old = NOW - fd.STUCK_OPEN_SEC - 600
    st = {fd.KEY: {"pending": [{"channel": CH, "ts": old, "network": "testnet", "miner": MINER, "max_flop": "1",
                                "force": True, "fs_tx": "0xf5", "mt": True}]}}
    cli = RecoverCLI()
    step(st, cli, explorer={CH: _locked()})
    p = next(x for x in st[fd.KEY]["pending"] if x["channel"] == CH)
    assert p.get("force") is True and cli.recover_calls == [], p


def test_settle_script_only_force_settles_and_never_prints_the_claim():
    src = open(fd.SETTLE_SCRIPT, encoding="utf-8").read()
    assert "client.forceSettle(claim)" in src and "secret is not the agent wallet" in src and '"foreign"' in src
    for bad in ("client.timeout(", "openChannel", "transfer", "finalize(", "sessionSeed"):
        assert bad not in src
    for line in src.splitlines():
        if "out(" in line:
            assert "claim" not in line.replace("bad_claim", ""), line


def test_turn_speed_is_recorded_and_slow_miners_go_last(monkeypatch, three_miners):
    _mt_env(monkeypatch)
    st = {}
    step(st, SettleLaunchCLI(turns=3, secs=[200, 180, 220]), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    s = mst(st)
    assert s["turn_s"] == 200.0 and s["turn_max"] == 220.0 and fd.slow_why(s, NOW) == "200s/lượt"
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    monkeypatch.setenv("FLOP_DIRECT_SLOW_EXCLUDE_SEC", "0")                    # tắt loại hẳn -> chỉ xếp sau
    logs = []
    step(st, MultiCLI(), log=logs.append, now=NOW + 7200)
    line = next(x for x in logs if "chọn theo kết quả của ví" in x)
    assert line.index(MINER[:8]) > line.index(M2[:8]) and "chậm (200s/lượt)" in line, line


def test_slow_miners_are_excluded_for_a_day(monkeypatch, three_miners):
    # 20/12: đề 120 KB -> miner chậm theo số đo của ví bị LOẠI 24 giờ, không chỉ xếp sau.
    _mt_env(monkeypatch)
    st = {}
    step(st, SettleLaunchCLI(turns=3, secs=[200, 180, 220]), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    slow = next(m for m in (MINER, M2, M3) if (st[fd.KEY]["miners"].get(fd._mkey(m)) or {}).get("turn_s") == 200.0)
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    logs, cli = [], SettleLaunchCLI(turns=3, secs=[30, 30, 30])
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), log=logs.append, prompts=["Q?"], now=NOW + 7200)
    assert any("loại miner chậm" in x and slow[:8] in x and "200s/lượt" in x for x in logs), logs
    assert cli.sessions() and all(slow not in " ".join(map(str, c["cmd"])) for c in cli.sessions())
    assert fd.slow_block(mst(st, slow), NOW + 86400 + 60) == ""               # hết 24 giờ -> dùng lại


def test_chain_caps_parse_apply_block_and_rank():
    out = ('noise\n[cap-meta] {"block":"5"}\n'
           f'[cap] {{"miner":"{MINER}","cap":"80000","live":true,"rate":"10000","free":"60000","n":2,"fits":true}}\n'
           f'[cap] {{"miner":"{M2}","error":"boom"}}\n[cap] not json\n')
    meta, rows = fd.parse_chain_caps(out)
    assert meta == {"block": "5"} and list(rows) == [MINER]
    g = {}
    st = fd.apply_chain_caps(g, rows, NOW)
    s = g["miners"][fd._mkey(MINER)]
    assert st == {"read": 1, "uncal": 0, "full": 0} and s["cap"] == 80000.0 and fd.chain_cap_block(s, NOW) == ""
    assert fd.chain_load_rank(s, NOW) == 0 and fd.chain_load_rank(s, NOW + fd.CHAIN_CAPS_FRESH_SEC + 1) == 1
    s["ccap"] = [NOW, 1, 0, 0.01, 30]
    assert fd.chain_cap_block(s, NOW) == "chain_full" and fd.chain_load_rank(s, NOW) == 2
    assert fd.chain_cap_block(s, NOW + fd.CHAIN_CAPS_FRESH_SEC + 1) == ""      # số liệu kín chỗ cũ -> không chặn
    s["ccap"] = [NOW, 0, 0, 0.0, 0]
    assert fd.chain_cap_block(s, NOW + 3600) == "uncalibrated"
    assert fd.chain_cap_block(s, NOW + fd.CHAIN_CAPS_KEEP_SEC + 1) == ""


def test_chain_caps_skip_uncalibrated_and_full_miners(monkeypatch, three_miners):
    st = {fd.KEY: {"miners": {fd._mkey(MINER): {"ccap": [NOW, 0, 0, 0.0, 0]},
                              fd._mkey(M2): {"ccap": [NOW, 1, 0, 0.0, 12]}}}}
    logs, cli = [], MultiCLI()
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    step(st, cli, offers_fn=_offers_for(MINER, M2, M3), log=logs.append)
    assert cli.miners() and set(cli.miners()) == {M3}
    assert any("chưa có hiệu chuẩn" in x and MINER[:8] in x for x in logs)
    assert any("kín chỗ trên chain (12 kênh" in x and M2[:8] in x for x in logs)


def test_opening_time_is_not_counted_as_miner_speed(monkeypatch):
    """31/12: lượt 1 gồm cả mở kênh và chờ block chốt; phiên một lượt ghi 221 s/lượt làm miner bị coi là chậm và bị loại 3 ngày."""
    _mt_env(monkeypatch)
    for secs, want in (([221], None), ([246, 40, 50], 45.0), ([60, 200, 210], 205.0)):
        cli = LaunchCLI(turns=len(secs))

        def runner(cmd, env, t):
            rc, so, se = cli(cmd, env, t)
            if "launch" not in cmd:
                return rc, so, se
            L = [{"mt": 1, "ev": "turn", "i": i + 1, "completion_tokens": 9, "secs": x} for i, x in enumerate(secs)]
            return rc, "\n".join(map(json.dumps, L + [{"mt": 1, "ev": "done", "turns": len(secs), "error": None}])), se
        st = {}
        assert step(st, runner, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])["outcome"] == "opened"
        assert mst(st).get("turn_s") == want and bool(fd.slow_why(mst(st), NOW)) is (want == 205.0)


def test_slow_block_rules(monkeypatch):
    s = {}
    fd.note_turn_speed(s, [40], NOW, failed=True)
    fd.note_turn_speed(s, [], NOW + 60, failed=True)
    assert "2 lần quá hạn" in fd.slow_block(s, NOW + 60)
    assert fd.slow_block(s, NOW + 60 + fd.SLOW_FAIL_WINDOW_SEC) == ""
    assert fd.slow_block({"cap": 30.0}, NOW) == ""                             # ngưỡng công suất mặc định tắt
    monkeypatch.setenv("FLOP_DIRECT_MIN_CAP_GFS", "100")
    assert "công suất 30 GFLOP/s < 100" in fd.slow_block({"cap": 30.0}, NOW)
    assert fd.slow_block({"cap": 500.0}, NOW) == ""
    monkeypatch.setenv("FLOP_DIRECT_SLOW_EXCLUDE_SEC", "0")
    assert fd.slow_block({"turn_s": 300, "turn_at": NOW}, NOW) == ""


def test_repeated_deadline_failures_mark_a_miner_slow():
    s = {}
    fd.note_turn_speed(s, [40, 50], NOW, failed=True)
    assert fd.slow_why(s, NOW) == ""                                         # nhanh, mới quá hạn 1 lần
    fd.note_turn_speed(s, [], NOW + 60, failed=True)
    assert fd.slow_why(s, NOW + 60) == "2 lần quá hạn/24h"
    assert fd.slow_why(s, NOW + 60 + fd.SLOW_FAIL_WINDOW_SEC) == ""          # hết cửa sổ 24 giờ
    fd.note_turn_speed(s, [300], NOW)
    assert fd.slow_why(s, NOW + fd.SLOW_SPEED_TTL_SEC + 10) == ""            # số đo cũ quá 3 ngày bỏ qua


# --- sao lưu KV rút gọn mạnh (19/12: 24 430 ký tự > 8192) ----------------------------------------------------------

def _heavy_state(now):
    miners = {f"{i:064x}": {"wait_until": now - 100 if i % 2 else now + 3000,
                            "wait_why": "miner hết chỗ nhận phiên" if i % 8 else "session failed",
                            "cap": 130.5, "sessions": 12, "probe_at": now, "last_used": now, "own_ok": now,
                            "own_fail": now, "own_hist": [[now, 1]] * 10, "own_opens": [now] * 10, "turn_s": 65.4,
                            "turn_at": now, "slow_fails": [now], "fail_streak": 1} for i in range(65)}
    pend = [{"channel": "0x" + f"{i:064x}", "ts": now - i, "network": "testnet", "miner": MINER, "error": fd.MT_ORPHAN_ERR,
             "alerted": now, "max_flop": "1.25", "rec_at": now, "rec_tries": 3, "mt": True} for i in range(25)]
    pend[0].update(force=True, fs_tx="0xf5")
    pend += [{"channel": "0x" + f"{1000 + i:064x}", "ts": now, "network": "testnet", "miner": M2, "max_flop": "1.25",
              "model_hash": MH, "ptok": 3000, "completion_tokens": 5120} for i in range(25)]
    return {"day": {"day": "2026-12-18", "escrow": 40.0}, "miners": miners, "pending": pend, "done": ["x" * 18] * 50,
            "stats": {"paid": 50}}


def test_heavy_direct_state_still_fits_the_kv_limit(monkeypatch):
    writes, logs = [], []
    monkeypatch.setattr(ac, "kv_set", lambda pk, did, key, val: writes.append(val) or True)
    import builtins
    monkeypatch.setattr(builtins, "print", lambda *a, **k: logs.append(" ".join(map(str, a))))
    now = int(time.time())
    st = {fd.KEY: _heavy_state(now)}
    assert ac.direct_kv_persist(st, KEY) and len(writes[0]) <= ac.KV_VALUE_MAX
    body = ac.direct_kv_unpack(ac._kv_open(writes[0], KEY))
    assert body["day"]["escrow"] == 40.0 and len(body["pending"]) == 50                  # bản nén: đủ mọi kênh chờ
    assert any(p.get("fs_tx") == "0xf5" and p.get("force") for p in body["pending"])     # kênh chờ finalize giữ lại
    back = {}
    assert fd.restore(back, body) and len(back[fd.KEY]["pending"]) == 50 and not any("KV chỉ chứa" in x for x in logs), logs
    # Các mức rút gọn vẫn còn để dự phòng: chỉ giữ miner đang bị giữ thật (phiên hỏng), đủ cả 9; nghỉ ngắn do dò miner thì quên được.
    g = st[fd.KEY]
    v = fd.durable_view(g, fd._SLIM_LEVEL + 1, now)
    assert all(p["error"] == "mt-orphan" for p in v["pending"] if p.get("error"))
    held = list(v["miners"].values())
    assert len(held) == 9 and all(m["wait_until"] > now and m["wait_why"] == "session failed" for m in held), held


def test_the_backup_keeps_every_channel_with_many_resting_miners(monkeypatch):
    """27/12: 31 kênh chờ, 463 miner trong danh sách, hàng trăm miner có số liệu riêng: bản KV vẫn phải đủ 31 kênh và khôi phục được."""
    import random
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    rnd, now, kv, logs = random.Random(1), int(time.time()), {}, []
    pk = Ed25519PrivateKey.from_private_bytes(bytes([9]) * 32)
    hx = lambda: f"{rnd.getrandbits(256):064x}"
    pend = [{"channel": "0x" + hx(), "ts": now - rnd.randrange(900000), "network": "testnet", "miner": fd.fg.ss58_encode(bytes.fromhex(hx())),
             "error": fd.MT_ORPHAN_ERR, "alerted": now, "max_flop": "1.25", "rec_at": now - i, "rec_tries": i, "mt": True,
             "hold": {"ts": now - i, "escrow": "1.25"}, "own_noted": now - i, "no_blame": True} for i in range(31)]
    miners = {hx(): {"wait_until": now + rnd.randrange(3600), "wait_why": "session failed" if i < 12 else rnd.choice(["not ready", "escrow below offer"]),
                     "own_ok": now - rnd.randrange(99999), "turn_s": rnd.random() * 99, "turn_at": now} for i in range(150)}
    st = {fd.KEY: {"day": {"day": "2026-12-27", "escrow": 3.5}, "pending": pend, "miners": miners, "done": ["0x" + hx()[:16] for _ in range(50)],
                   "long_wait": {"since": now, "rich": False}}}
    monkeypatch.setattr(ac, "kv_set", lambda k, did, key, val: kv.update({key: val}) or True)
    monkeypatch.setattr("builtins.print", lambda *a, **k: logs.append(" ".join(map(str, a))))
    assert ac.direct_kv_persist(st, pk) and len(kv[ac.DIRECT_KV_KEY]) <= ac.KV_VALUE_MAX
    assert not any("KV chỉ chứa" in x for x in logs), logs
    assert ac.sweep_for_sign(kv[ac.DIRECT_KV_KEY]) == kv[ac.DIRECT_KV_KEY]                    # bước quét trước khi gửi không đổi ký tự nào
    raw = ac._kv_open(kv[ac.DIRECT_KV_KEY], pk, ac.DIRECT_KV_KEY)
    body, back = ac.direct_kv_unpack(raw), {}
    assert fd.rev_of(raw) == 0 and body["rev"] == 1 and fd.restore(back, body)
    assert {p["channel"] for p in back[fd.KEY]["pending"]} == {p["channel"] for p in pend}
    assert back[fd.KEY]["day"]["escrow"] == 3.5 and back[fd.KEY]["long_wait"]["since"] == now
    assert ac.direct_kv_unpack({"z": "hỏng"}) is None and ac.direct_kv_unpack({"rev": 3}) == {"rev": 3} and ac.direct_kv_unpack(None) is None


def test_kv_level_one_shortens_errors_and_drops_expired_holds():
    now = int(time.time())
    g = {"miners": {"a" * 64: {"wait_until": now - 5, "wait_why": "x", "own_ok": now}},
         "pending": [{"channel": CH, "ts": now, "network": "testnet", "miner": MINER, "error": fd.MT_ORPHAN_ERR},
                     {"channel": CH2, "ts": now, "network": "testnet", "miner": MINER, "error": "Lỗi lạ: ổ"}],
         "op_hold": {"old.example": {"until": now - 1}, "new.example": {"until": now + 60}}}
    v = fd.durable_view(g, level=1)
    assert [p["error"] for p in v["pending"]] == ["mt-orphan", "Li l:"]
    assert v["miners"] == {"a" * 64: {"own_ok": now}} and list(v["op_hold"]) == ["new.example"]
    assert fd.durable_view(g)["pending"][0]["error"] == fd.MT_ORPHAN_ERR[:60]             # mức 0 như cũ


# --- chọn theo độ ổn định (FLOP_DIRECT_SELECT=stable) --------------------------------------------------------------

def _paid_rows(n, pay="PAID", status="settled", age=4000, start=0):
    return [{"channelId": f"0x{start + i:064x}", "openedAt": (NOW - age - i) * 1000, "paymentStatus": pay,
             "status": status, "observationHead": "finalized"} for i in range(n)]


def test_parallel_sessions_never_share_a_follow_up_question(monkeypatch):
    import long_prompts as lp
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "120000")
    monkeypatch.setenv("FLOP_DIRECT_PROMPT_MAX_CHARS", "130000")
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS", "8")
    plist = lp.build_all(NOW, extras=["x?", "y?"])
    runs = [fd.mt_prompts(plist, k) for k in range(4)]
    assert [r[0] for r in runs] == plist[:4] and all(len(r) == 8 for r in runs)
    more = [q for r in runs for q in r[1:]]
    assert len(set(more)) == 28 and max(map(len, more)) < 600                      # agent con cắt câu phụ ở 600 ký tự
    for r in runs:
        for q in r[1:]:
            named = re.findall(r"Case (\d+) \((\S+), ([^)]+)\)", q)
            assert len(named) >= 2 and all(re.search(rf"^Case {n}\. .*Provider {p} \({g},", r[0], re.M) for n, p, g in named), q
    assert fd.mt_prompts(plist, 0) == runs[0]                                      # cùng đề -> cùng câu
    assert fd.mt_prompts(["Q one?", "Q two?"], 1) == ["Q two?", "Q one?"]           # đề ngắn: như cũ
    assert lp.followups(plist[0], 0) == [] and len(set(lp.followups(plist[0], 60))) == 60


def test_escrow_follows_the_miners_ask_with_max_flop_as_ceiling(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1.25")
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_BY_OFFER", "on")

    def run(ask, **kw):
        st, cli = {}, LaunchCLI(channels=(CH,), turns=3)
        return step(st, cli, offers=[offer(min_escrow=ask)], prompts=["Q one?"], **kw), st, cli
    r, st, cli = run(99 * 10 ** 16)
    cmd = cli.sessions()[0]["cmd"]
    assert [cmd[cmd.index(o) + 1] for o in ("--budget-flop", "--max-channel-flop", "--top-up-flop")] == ["0.99"] * 3
    assert (r["escrow"], r["escrow_src"]) == ("0.99", "offer") and float(st[fd.KEY]["day"]["escrow"]) == 0.99
    assert not run(2 * 10 ** 18)[2].sessions()                                   # đòi hơn trần: không mở
    cmd = run(0)[2].sessions()[0]["cmd"]
    assert cmd[cmd.index("--budget-flop") + 1] == "1.25"                          # offer không đòi cọc: giữ trần
    monkeypatch.setenv("FLOP_DIRECT_ESCROW_BY_OFFER", "off")
    cmd = run(99 * 10 ** 16)[2].sessions()[0]["cmd"]
    assert cmd[cmd.index("--budget-flop") + 1] == "1.25"


def _tip_run(monkeypatch, tip, ask=5 * 10 ** 17, **kw):
    for k, v in {"MULTITURN": "on", "ESCROW_BY_OFFER": "on", "MAX_FLOP": "1.25", "TIP_FLOP": tip}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    st, cli, logs = {}, LaunchCLI(channels=(CH,), turns=3), []
    r = step(st, cli, offers=[offer(min_escrow=ask)], prompts=["Q?"], log=logs.append, **kw)
    s = cli.sessions()
    return r, st, (s[0] if s else None), logs


def test_tip_raises_the_deposit_above_the_offer(monkeypatch):
    r, st, s, logs = _tip_run(monkeypatch, "0.1")
    assert [s["cmd"][s["cmd"].index(o) + 1] for o in ("--budget-flop", "--max-channel-flop")] == ["0.6", "0.6"]
    assert s["env"]["FLOP_OPEN_ATOMS"] == "600000000000000000"
    assert r["escrow"] == "0.6" and float(st[fd.KEY]["day"]["escrow"]) == 0.6             # sổ tính cả tip
    assert any("+0.1 FLOP (cọc 0.5 -> 0.6)" in x for x in logs), logs
    assert any("bản vá tip không khớp" in x for x in logs)                                # CLI giả không in "[tip] bật"


@pytest.mark.parametrize("tip", ["", "0", "-1", "abc", "nan", "inf"])
def test_tip_is_off_by_default_and_on_bad_values(monkeypatch, tip):
    r, _, s, logs = _tip_run(monkeypatch, tip)
    assert r["escrow"] == "0.5" and "FLOP_OPEN_ATOMS" not in s["env"] and not any("tip" in x for x in logs)


def test_tip_shrinks_to_the_session_cap_and_balance_but_keeps_the_session(monkeypatch):
    assert _tip_run(monkeypatch, "0.5", ask=115 * 10 ** 16)[0]["escrow"] == "1.25"        # trần phiên 1.25
    assert _tip_run(monkeypatch, "99")[0]["escrow"] == "1.25"
    r, _, s, logs = _tip_run(monkeypatch, "0.5", ask=125 * 10 ** 16)
    assert r["escrow"] == "1.25" and "FLOP_OPEN_ATOMS" not in s["env"] and any("bỏ qua — không còn chỗ" in x for x in logs)
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    assert _tip_run(monkeypatch, "0.5", balance_fn=lambda a: 2.7)[0]["escrow"] == "0.7"   # khả dụng 0.7
    r, _, s, _ = _tip_run(monkeypatch, "0.5", balance_fn=lambda a: 2.5)
    assert r["escrow"] == "0.5" and s                                                    # vừa đủ cọc: vẫn mở, không tip


def test_tip_is_clamped_to_the_hard_limit(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_TIP_FLOP", "50")
    assert fd.tip_flop() == fd.TIP_MAX_FLOP
    assert fd.fit_tip(fd.Decimal("0.5"), fd.Decimal("1"), None, 1.2345) == fd.Decimal("0.234")


@pytest.mark.parametrize("atoms,want", [("600", ["600", "700"]), (None, ["500", "700"])])
def test_sdk_hook_opens_at_the_tipped_deposit(tmp_path, atoms, want):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text("""const max = (a, b) => (a > b ? a : b);
export class LongSession {
    plan(worst, minEscrow, cfg = {}) {
        const openingMinimum = max(worst, cfg.minChannelPlanck ?? 0n);
        return max(minEscrow, openingMinimum);
    }
}
""", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
const s = new LongSession(); console.log(JSON.stringify([s.plan(1n, 500n), s.plan(700n, 500n)].map(String)));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           **({"FLOP_OPEN_ATOMS": atoms} if atoms else {})}
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout) == want and ("[tip] bật trong" in p.stderr) == bool(atoms)


@pytest.mark.parametrize("v,want", [("", "0"), ("0", "0"), ("-1", "0"), ("abc", "0"), ("nan", "0"), ("0.1", "0.1"), ("3.1", "3.1"), ("50", "3.1")])
def test_open_priority_setting(monkeypatch, v, want):
    monkeypatch.setenv("FLOP_DIRECT_OPEN_PRIORITY_FLOP", v)
    assert fd.open_priority_flop() == fd.Decimal(want)


def test_open_priority_reaches_the_cli_and_is_held_back_from_the_deposit(monkeypatch):
    for k in ("FEE_RESERVE", "FEE_PER_SESSION"):
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", "1")
    r, _, s, logs = _tip_run(monkeypatch, "0", balance_fn=lambda a: 2.55)
    assert s and "FLOP_OPEN_PRIORITY_ATOMS" not in s["env"]
    monkeypatch.setenv("FLOP_DIRECT_OPEN_PRIORITY_FLOP", "0.1")
    r, _, s, logs = _tip_run(monkeypatch, "0", balance_fn=lambda a: 2.6)
    assert s["env"]["FLOP_OPEN_PRIORITY_ATOMS"] == "100000000000000000" and r["escrow"] == "0.5"
    assert any("bản vá phí ưu tiên không khớp" in x for x in logs)                       # CLI giả không in "[priority] bật"
    assert not _tip_run(monkeypatch, "0", balance_fn=lambda a: 2.55)[2]                   # thiếu đúng phần phí ưu tiên


@pytest.mark.parametrize("atoms,recon,want", [
    ("100", True, ["100", None, "ok", "bad", "bad", "bad"]),        # mở kênh có phí; nạp thêm không; phí lạ vẫn bị từ chối
    ("100", False, [None, None]),                                    # đối soát không vá được: ký như SDK
    (None, True, [None, None, "bad", "bad", "bad", "bad"]),
])
def test_sdk_hook_signs_opens_with_priority(tmp_path, atoms, recon, want):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "submitter.js").write_text("""export function sign(tx) {
    const accountNonce = 5n, checkpoint = null, eraHash = "a", head = "b", era = 1;
    const options = { nonce: accountNonce.toString(), blockHash: checkpoint ? eraHash : head, era };
    return options.tip ?? null;
}
""")
    (tmp_path / "recon.js").write_text("""const atoms = BigInt;
export function check(tx, entry, tip) {
    if (!tx.era
        || atoms(tx.tip) !== 0n || !entry.kind) return "bad";
    if (!entry.kind || atoms(tip) !== 0n || false) return "bad";
    return "ok";
}
""" if recon else "export const check = null;\n")
    (tmp_path / "main.js").write_text("""import { sign } from "./submitter.js"; import { check } from "./recon.js";
const call = (method) => ({ method: { method } }), t = (tip) => ({ era: 1, tip });
const out = [sign(call("openChannelWithProfiledOffer")), sign(call("topUpEscrow"))];
if (check) out.push(check(t(100), { kind: "open" }, 100), check(t(101), { kind: "open" }, 101), check(t(100), { kind: "topUp" }, 100), check(t(100), { kind: "open" }, 0));
console.log(JSON.stringify(out));
""")
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={
        "PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}", "FLOP_OFFER_WAIT_MS": "1",
        **({"FLOP_OPEN_PRIORITY_ATOMS": atoms} if atoms else {})})
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout) == want, p.stderr
    assert ("chưa vá được" in p.stderr) == (bool(atoms) and not recon)


def _any_offer(miner, mh):
    return [offer(miner=miner, model_hash=mh or MH)]


def test_stable_select_ranks_by_tier_and_skips_unstable(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    hist = {MINER: _paid_rows(30, "REFUNDED", "timedout"), M2: _paid_rows(40, age=3700), M3: _paid_rows(3)}
    calls, logs, cli = [], [], MultiCLI()
    st = {}
    step(st, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: calls.append(a) or hist[a])
    assert set(calls) == {MINER, M2, M3}
    line = next(x for x in logs if "xếp hạng ổn định" in x)
    assert f"{M2[:8]}… B" in line and M3[:8] not in line, line                 # 40/40 PAID, PAID gần nhất 61 phút -> B
    assert "không đạt nấc 1" in line and "tạm loại 1" in line and "ví 24h: 0/0" in line, line
    assert cli.miners() == [M2]                                               # chỉ miner đạt nấc được mở
    assert mst(st, M2)["stab"]["net"]["r50"]["paid"] == 40
    calls.clear()
    step(st, MultiCLI(), now=NOW + 60, offers_fn=_any_offer, miner_history_fn=lambda a: calls.append(a) or hist[a])
    assert M3 not in calls and MINER not in calls                              # chưa tới hạn làm mới


def test_stable_select_rescans_once_then_skips_the_run(monkeypatch, three_miners):
    # Không miner nào đạt nấc: chờ STAB_RESCAN_SEC rồi đọc lại MỘT lần; vẫn không có thì không mở gì.
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    sleeps = []
    monkeypatch.setattr(fd, "_sleep", lambda s: sleeps.append(s))
    hist = {MINER: _paid_rows(25), M2: _paid_rows(10), M3: _paid_rows(3)}           # 25 < 30 mẫu nấc A/B, đạt C
    hist[MINER] = _paid_rows(25, age=4 * 3600)                                      # ... nhưng PAID gần nhất 4h trước
    logs, cli = [], MultiCLI()
    step({}, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])
    assert cli.sessions() == [] and sleeps.count(fd.STAB_RESCAN_SEC) == 1
    assert any("không miner nào đạt nấc — chờ" in x for x in logs), logs
    assert any("quét lại: 0 miner đạt nấc — bỏ lượt" in x for x in logs), logs


def test_stable_select_prefers_miner_that_just_paid_the_wallet(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    hist = {MINER: _paid_rows(40, age=3700), M2: _paid_rows(40, age=3700), M3: _paid_rows(3)}
    st = {}
    fd.own_note(st.setdefault(fd.KEY, {}).setdefault("miners", {}), M2, True, NOW - 600) if False else None
    cli = MultiCLI()
    step(st, cli, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a], now=NOW)
    first = cli.miners()[0]
    other = M2 if first == MINER else MINER
    # ví vừa được trả với `other` -> lượt sau `other` đi trước dù điểm mạng bằng nhau
    mst(st, other)["own_hist"] = [[NOW - 100, 1]]
    mst(st, first)["own_hist"] = []
    cli2 = MultiCLI()
    step(st, cli2, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a], now=NOW + 400)
    assert cli2.miners()[0] == other


def test_stable_select_rests_miner_after_one_own_failure(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    hist = {MINER: _paid_rows(40, age=3700), M2: _paid_rows(40, age=3700), M3: _paid_rows(3)}
    st, logs = {}, []
    step(st, MultiCLI(), offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])
    for m in (MINER, M2):
        mst(st, m)["own_hist"] = []
    mst(st, MINER)["own_hist"] = [[NOW + 300, 0]]                              # vừa hỏng 1 lần -> nghỉ 6 giờ
    cli = MultiCLI()
    step(st, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a], now=NOW + 400)
    assert cli.miners() == [M2] and "tạm loại 1" in next(x for x in logs if "xếp hạng ổn định" in x)
    assert __import__("miner_stability").own_rest(mst(st, MINER), NOW + 400).startswith("ví vừa hỏng 1 lần")


def test_stable_select_needs_two_free_slots_when_known(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    busy = _paid_rows(3, "LOCKED", "open", age=300, start=500)                 # 3 kênh đang mở
    hist = {MINER: _paid_rows(40, age=3700) + busy, M2: _paid_rows(30, "REFUNDED", "timedout"), M3: _paid_rows(3)}
    st, logs = {}, []
    fd_state = st.setdefault(fd.KEY, {})
    step(st, MultiCLI(), offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])                    # nạp số liệu
    mst(st, MINER)["busy_slots"] = "4/4"                                       # miner có 4 chỗ
    for m in (MINER, M2):
        mst(st, m)["own_hist"] = []
        mst(st, m).pop("wait_until", None)
    g = st[fd.KEY]
    g["pending"] = []
    cli = MultiCLI()
    step(st, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a], now=NOW + 400)
    assert cli.miners() == [] and any("chỉ còn 1 chỗ (3 kênh đang mở / 4 chỗ)" in x for x in logs), logs


def test_own_select_mode_keeps_the_old_ordering(monkeypatch, three_miners):
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "own")
    logs = []
    step({}, MultiCLI(), log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: [])
    assert any("chọn theo kết quả của ví" in x for x in logs) and not any("xếp hạng ổn định" in x for x in logs)


def test_stable_select_does_not_open_unmeasured_miners(monkeypatch, three_miners):
    # Miner chưa có số liệu mạng (explorer lỗi) không đạt nấc nào -> không mở, kể cả khi miner khác cũng không đạt.
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)

    def hist(a):
        if a == M2:
            return _paid_rows(40, age=3700)
        raise RuntimeError("explorer lỗi với miner này")
    cli = MultiCLI()
    step({}, cli, offers_fn=_any_offer, miner_history_fn=hist)
    assert cli.miners() == [M2]


# --- tự tìm miner từ endpoint lân cận ------------------------------------------------------------------------------

def test_sibling_endpoints_follow_numbered_host_patterns():
    urls = fd.sibling_endpoints(["https://m98.mn.example.com", "https://m01-flop.q.example",
                                 "https://s3.k4.flop.surf.example", "https://5-161-19-112.sslip.io",
                                 "https://node.example.org", "https://flop-miner.tail8.ts.net:8443"])
    assert "https://m0.mn.example.com" in urls and "https://m110.mn.example.com" in urls
    assert "https://m111.mn.example.com" not in urls and "https://m98.mn.example.com" not in urls
    assert "https://m02-flop.q.example" in urls and "https://m13-flop.q.example" in urls     # giữ số 0 đứng trước
    assert "https://s15.k4.flop.surf.example" in urls
    assert not any("sslip" in u or "ts.net" in u or "node.example.org" in u for u in urls)


def test_discover_miners_keeps_ready_model_and_catalog_matches_only():
    pk = lambda b: bytes([b]) * 32
    addr = lambda b: fg.ss58_encode(pk(b))
    answers = {
        "https://m1.ex.com": {"ready": True, "account_id": pk(9).hex(), "model_identity": {"registry_model": "Qwen/Qwen3-14B"}},
        "https://m3.ex.com": {"ready": True, "account_id": pk(10).hex(), "model_identity": {"registry_model": "Qwen/Qwen3-8B"}},
        "https://m4.ex.com": {"ready": False, "account_id": pk(11).hex(), "model_identity": {"registry_model": "Qwen/Qwen3-14B"}},
        "https://m5.ex.com": {"ready": True, "account_id": pk(12).hex(), "model_identity": {"registry_model": "qwen/qwen3-14b"}},
    }
    known = [{"miner": MINER, "endpoint": "https://m2.ex.com"}]
    found, st = fd.discover_miners(known, [addr(9), addr(10), addr(11)], model="qwen/qwen3-14b",
                                   probe=lambda u: answers.get(u))
    assert sorted(m["miner"] for m in found) == sorted([addr(9), addr(12)])     # vắng catalog một lần vẫn giữ
    assert st["answered"] == 4 and st["ready"] == 3 and st["model"] == 2 and st["catalog"] == 1
    found, _ = fd.discover_miners(known, [addr(9)], model="qwen/qwen3-14b", probe=lambda u: answers.get(u),
                                  require_catalog=True)
    assert [m["miner"] for m in found] == [addr(9)] and found[0]["endpoint"] == "https://m1.ex.com"


def test_extra_miners_are_appended_after_configured_ones(monkeypatch, three_miners):
    extra = fg.ss58_encode(bytes([9]) * 32)
    monkeypatch.setenv("FLOP_DIRECT_MINERS_EXTRA", f"{extra} https://m9.example qwen/qwen3-14b; {M2} https://dup.example")
    ms = fd.miners_config([])
    assert [m["miner"] for m in ms][-1] == extra and len(ms) == 4
    assert next(m for m in ms if m["miner"] == M2)["endpoint"] == "https://m2.example"      # mục cấu hình thắng


def test_stable_select_uses_snapshot_time_when_explorer_is_down(monkeypatch, three_miners):
    # Explorer sập vài giờ: số liệu chụp lúc trước (<= 12h) vẫn dùng, "PAID gần đây" chấm theo lúc chụp.
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    hist = {MINER: _paid_rows(30, "REFUNDED", "timedout"), M2: _paid_rows(40, age=3700), M3: _paid_rows(3)}
    st = {}
    step(st, MultiCLI(), offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])
    for m in (MINER, M2, M3):
        mst(st, m)["own_hist"] = []
        mst(st, m).pop("wait_until", None)
    st[fd.KEY]["pending"] = []

    def down(a):
        raise RuntimeError("explorer 503")
    cli = MultiCLI()
    step(st, cli, offers_fn=_any_offer, miner_history_fn=down, now=NOW + 8 * 3600)
    assert cli.miners() == [M2]


def test_offer_relay_shuffles_offers_so_equal_price_ties_vary():
    # 21/12: SDK lấy offer rẻ nhất, bằng giá thì offer đầu danh sách -> xáo để không cùng nhắm một offer với agent khác.
    rows = [{"offer": {"nonce": i, "minEscrow": 460, "maxTurns": 5}} for i in range(6)]
    seen = {tuple(r["offer"]["nonce"] for r in fd.shuffle_offers(rows)) for _ in range(40)}
    assert len(seen) > 1 and all(sorted(t) == list(range(6)) for t in seen)
    assert fd.shuffle_offers(None) == [] and [r["offer"]["nonce"] for r in rows] == list(range(6))   # không đổi đầu vào

    def sdk_pick(lst):                                   # như long-session.js: sort ổn định theo giá rồi maxTurns
        return sorted(lst, key=lambda r: (r["offer"]["minEscrow"], -r["offer"]["maxTurns"]))[0]["offer"]["nonce"]
    mixed = rows + [{"offer": {"nonce": 99, "minEscrow": 100, "maxTurns": 5}}]
    assert {sdk_pick(fd.shuffle_offers(mixed)) for _ in range(20)} == {99}      # vẫn chọn offer rẻ nhất
    assert len({sdk_pick(fd.shuffle_offers(rows)) for _ in range(40)}) > 1     # cùng giá: offer ngẫu nhiên
    relay = fd.OfferRelay()
    try:
        relay.put(MINER, rows)
        assert sorted(r["offer"]["nonce"] for r in relay.rows[fd._mkey(MINER)]) == list(range(6))
    finally:
        relay.close()


def _orow(nonce, esc="1"):
    return {"offer": {"nonce": nonce, "minEscrow": esc}, "minerSignature": "0xsig"}


def test_ask_offers_collects_distinct_nonces_and_stops_on_repeat():
    seq = [[_orow(1)], [_orow(2)], [_orow(2)], [_orow(3)]]
    calls, logs = [], []
    rows = fd.ask_offers(lambda ep: calls.append(ep) or seq.pop(0), "https://m", n=5, log=logs.append, miner="5Abc")
    assert [r["offer"]["nonce"] for r in rows] == [1, 2] and len(calls) == 3
    assert any("2 offer khác nonce" in l for l in logs)


def test_ask_offers_single_offer_miner_asks_twice_only():
    calls = []
    rows = fd.ask_offers(lambda ep: calls.append(ep) or [_orow(7)], "https://m", n=3, log=lambda *_: None)
    assert len(rows) == 1 and len(calls) == 2


def test_ask_offers_first_error_raises_later_error_keeps_rows():
    def boom(ep):
        raise OSError("x")
    with pytest.raises(OSError):
        fd.ask_offers(boom, "https://m", n=3, log=lambda *_: None)
    seq = [[_orow(1)]]
    def f(ep):
        if seq:
            return seq.pop(0)
        raise OSError("y")
    assert len(fd.ask_offers(f, "https://m", n=3, log=lambda *_: None)) == 1


def test_offer_asks_env(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_OFFER_ASKS", "1")
    assert fd.offer_asks() == 1
    monkeypatch.setenv("FLOP_DIRECT_OFFER_ASKS", "99")
    assert fd.offer_asks() == 5
    monkeypatch.delenv("FLOP_DIRECT_OFFER_ASKS")
    assert fd.offer_asks() == 1


def test_journal_note_is_kept_redacted_and_logged(monkeypatch):
    monkeypatch.setenv("FLOP_DWELLIR_KEY", "SECRETKEY123")
    cid = "0x" + "ab" * 32
    text = json.dumps({"channels": [{"channel": cid, "state": "orphaned", "turns": 5, "sessionSeed": "0xseed",
                                     "claim": {"x": 1},
                                     "note": "cooperative close outcome unknown (wss://api.example/SECRETKEY123 lag); left"}]})
    ch = fd._journal_channels_from_text(text)
    assert ch[0]["note"].startswith("cooperative close outcome unknown (<rpc> lag)")
    assert "SECRETKEY123" not in json.dumps(ch) and "sessionSeed" not in ch[0] and "claim" not in ch[0]


def test_stable_select_tries_first_prefer_tier_before_better_tiers(monkeypatch, three_miners):
    """Bậc đầu của FLOP_DIRECT_PREFER_MINERS đi trước cả miner nấc cao hơn, nhưng miner không đạt nấc vẫn không được mở;
    các bậc sau không đổi thứ tự của chế độ ổn định."""
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    hist = {MINER: _paid_rows(40, age=3700), M2: _paid_rows(40, age=3700) + _paid_rows(1, age=600, start=100),
            M3: _paid_rows(30, "REFUNDED", "timedout")}

    def first(prefer):
        monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", prefer)
        logs, cli = [], MultiCLI()
        step({}, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])
        assert M3 not in cli.miners()
        return cli.miners()[0], logs
    got, logs = first("")
    assert got == M2, logs                                                     # nấc A trước nấc B
    got, logs = first(f"{MINER[:8]} {M3[:8]}")
    assert got == MINER and any("nhóm ưu tiên: 1/2 miner đạt nấc" in x for x in logs), logs
    assert first(f"{M3[:8]} | {MINER[:8]}")[0] == M2                            # chỉ bậc đầu được đi trước


def test_long_turn_group_goes_before_the_first_prefer_tier(monkeypatch, three_miners):
    """FLOP_DIRECT_LONG_MINERS đứng trước bậc 1; bậc 1 vẫn đứng trước phần còn lại; miner không đạt nấc vẫn không được mở."""
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")
    good, better = _paid_rows(40, age=3700), _paid_rows(40, age=3700) + _paid_rows(1, age=600, start=100)

    def order(long, prefer, m3=better):
        monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", long)
        monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", prefer)
        hist, logs, cli = {MINER: good, M2: good, M3: m3}, [], MultiCLI()
        step({}, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a], prompts=["a", "b", "c"])
        return cli.miners(), logs
    got, logs = order(M2[:8], MINER[:8])
    assert got == [M2, MINER, M3], logs                                        # nhóm nhiều lượt, bậc 1, rồi miner nấc cao hơn
    assert any("nhóm nhiều lượt: 1/1 miner đạt nấc" in x for x in logs) and any("nhóm ưu tiên: 1/1" in x for x in logs)
    assert order(M2[:8], f"{MINER[:8]} {M2[:8]}")[0][:2] == [M2, MINER]         # có ở cả hai: tính theo nhóm nhiều lượt
    assert order(M2[:8], "")[0][0] == M2 and order("", MINER[:8])[0][0] == MINER
    bad, logs = order(M3[:8], MINER[:8], _paid_rows(30, "REFUNDED", "timedout"))
    assert M3 not in bad and bad[0] == MINER and any("nhóm nhiều lượt: 0/1" in x for x in logs), logs


def test_miners_that_can_settle_120_turns_lead_the_long_group(monkeypatch, three_miners):
    """30/12: trong nhóm, miner kịp >= 120 lượt đi trước miner cọc rẻ hơn; ví không đủ tiền cọc cho nó thì về thứ tự cũ."""
    for k, v in {"SELECT": "stable", "MAX_PER_RUN": "3", "LONG_MINERS": f"{MINER[:8]} {M2[:8]}", "LONG_GROUP_SEC": "5200", "LONG_PROMPT_BYTES": "120000",
                 "MAX_FLOP": "5", "ESCROW_BY_OFFER": "on", "FEE_RESERVE": "0", "FEE_PER_SESSION": "0"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    good = _paid_rows(40, age=3700)

    def order(top, big=117000, **kw):
        monkeypatch.setenv("FLOP_DIRECT_MT_TURNS_MAX", top)
        ms = {fd._mkey(a): {"ccap": [NOW, 1, 1, 0.5, 3, sh], "offer_dur": [3600, NOW], "offer_min": [dep, NOW - 60]}
              for a, sh, dep in ((MINER, 40000, 1.0), (M2, big, 3.0))}
        cli = MultiCLI()
        step({fd.KEY: {"miners": ms}}, cli, offers_fn=_any_offer, miner_history_fn=lambda a: good, prompts=["a", "b", "c"], **kw)
        return cli.miners()
    assert order("156")[0] == M2
    assert order("36")[0] == MINER and order("156", big=67000)[0] == MINER       # chưa bật / không kịp 120 lượt: rẻ trước như cũ
    assert order("156", balance_fn=lambda a: 2.5)[0] == MINER                    # không đủ 3 FLOP


def test_only_the_long_group_accepts_miners_paid_70_percent_and_uses_them_last(monkeypatch, three_miners):
    """27/12 (chủ ví): hạ ngưỡng chất lượng riêng nhóm nhiều lượt xuống 70%; miner nấc A-D của nhóm vẫn đi trước, nhóm khác vẫn 80%."""
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "3")

    def rows(paid):                                                             # paid/50, phần hỏng nằm ngoài 10 kênh gần nhất
        return _paid_rows(paid, age=3700) + _paid_rows(50 - paid, "REFUNDED", "timedout", age=20000, start=100)

    def run(pct, long, **paid):
        monkeypatch.setenv("FLOP_DIRECT_LONG_MIN_PAID", pct)
        monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", long)
        hist, logs, cli = {MINER: rows(paid["a"]), M2: rows(paid["b"]), M3: rows(paid["c"])}, [], MultiCLI()
        step({}, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda x: hist[x], prompts=["a", "b", "c"])
        return list(dict.fromkeys(cli.miners())), logs                          # thứ tự miner; một miner có thể mở lại lần nữa
    grp = f"{MINER[:8]} {M2[:8]}"
    got, logs = run("70", grp, a=36, b=41, c=36)
    assert got == [M2, MINER], logs                                             # M2 nấc C trước, MINER 72% sau, M3 ngoài nhóm bị loại
    assert any("nhóm nhiều lượt: 2/2 miner đạt nấc" in x for x in logs) and any("E=1" in x for x in logs), logs
    assert run("70", grp, a=34, b=41, c=30)[0] == [M2]                          # 68%: vẫn loại
    for off in ("80", "0", ""):
        assert run(off, grp, a=36, b=41, c=36)[0] == [M2]
    monkeypatch.setenv("FLOP_DIRECT_LONG_MIN_PAID", "20")
    assert fd.long_min_paid() == 0.6                                            # không bao giờ dưới 60%
    assert "vars.FLOP_DIRECT_LONG_MIN_PAID || '70' }}" in open(".github/workflows/agent_cron.yml", encoding="utf-8").read()


def test_workflow_session_fee_covers_the_real_open_fee():
    """27/12: phí mở kênh trên chain là 1,2665 FLOP mà cấu hình ghi 1 -> mở nhiều phiên thì ví xuống dưới mức chừa."""
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    fee = {k: Decimal(re.search(rf"vars\.FLOP_DIRECT_{k} \|\| '([\d.]+)' }}}}", yml).group(1)) for k in ("OPEN_FEE", "FEE_RESERVE")}
    assert fee["OPEN_FEE"] >= Decimal("1.1666") and fee["FEE_RESERVE"] > Decimal("0.01")      # bot tự cộng phí ưu tiên; 0,01 = số dư tối thiểu


def test_without_a_reserve_the_deposit_still_leaves_the_open_fee(monkeypatch):
    """31/12 (chủ ví): tắt mức chừa. Ví 2,43 FLOP cọc được 1; ví 2,4 thì không, vì phí mở thật là 1,3665."""
    for k, v in {"FEE_RESERVE": "0.02", "FEE_PER_SESSION": "1.2", "OPEN_PRIORITY_FLOP": "0.2"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    for bal, want in ((2.43, True), (2.4, False)):
        g = {"miners": {fd._mkey(MINER): {"offer_min": [1, NOW - 60]}}}
        r, _, s, _ = _fund_run(monkeypatch, 10 ** 18, g, balance_fn=lambda a, b=bal: b)
        assert bool(s) is want, (bal, r)
        if s:
            assert bal - float(r["escrow"]) - 1.3665 > 0.01, r


@pytest.mark.parametrize("bal,opens", [(4.05, True), (3.98, False)])
def test_the_reserve_keeps_the_refund_fee_in_the_wallet(monkeypatch, bal, opens):
    """31/12 (chủ ví): mở phiên tiếp nhưng ví phải còn 1,6 FLOP để trả phí hoàn cọc kênh 0x57fd2419 (cọc 1 + phí mở 1,4 + chừa 1,61)."""
    for k, v in {"FEE_RESERVE": "1.61", "FEE_PER_SESSION": "1.2", "OPEN_PRIORITY_FLOP": "0.2"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    g = {"miners": {fd._mkey(MINER): {"offer_min": [1, NOW - 60]}}}
    r, _, s, _ = _fund_run(monkeypatch, 10 ** 18, g, balance_fn=lambda a: bal)
    assert bool(s) is opens, r
    if s:
        assert bal - float(r["escrow"]) - 1.3665 >= 1.6, r


def test_second_miner_list_continues_the_first(monkeypatch):
    """31/12: FLOP_DIRECT_MINERS_MORE nối tiếp danh sách chính, mục trùng giữ bản đầu; không có danh sách chính thì không dùng."""
    monkeypatch.setenv("FLOP_DIRECT_MINERS", f"{MINER} https://a.example qwen/qwen3-14b")
    monkeypatch.setenv("FLOP_DIRECT_MINERS_MORE", f"{M2} https://b.example qwen/qwen3-14b; {MINER} https://dup.example qwen/qwen3-14b")
    errs = []
    assert [(m["miner"], m["endpoint"]) for m in fd.miners_config(errs)] == [(MINER, "https://a.example"), (M2, "https://b.example")] and not errs
    monkeypatch.delenv("FLOP_DIRECT_MINERS")
    assert all(m["miner"] != M2 for m in fd.miners_config([]))


def test_tools_read_both_miner_lists(monkeypatch):
    """31/12: công cụ kiểm miner chỉ đọc danh sách đầu nên bỏ sót các miner ở FLOP_DIRECT_MINERS_MORE."""
    from tools import miner_stability_dry, offer_probe
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    more = [x.split()[0] for x in re.search(r"FLOP_DIRECT_MINERS_MORE: .*?\|\| '([^']+)'", yml).group(1).split(";")]
    monkeypatch.setenv("FLOP_DIRECT_MINERS", "")
    assert more and all(m in offer_probe.default_miners() for m in more)
    assert {*more} < {m["miner"] for m in miner_stability_dry.configured_miners()}


def test_workflow_groups_name_configured_miners():
    """Mỗi mục của hai nhóm trong workflow khớp đúng một miner đã khai endpoint; biểu thức dưới giới hạn 21.000 ký tự của GitHub."""
    import re
    with open(os.path.join(os.path.dirname(os.path.abspath(fd.__file__)), ".github", "workflows", "agent_cron.yml"), encoding="utf-8") as f:
        yml = f.read()

    def val(k):
        return re.search(rf"^ +{k}: (\$\{{\{{ (?:github\.event\.inputs\.\w+ \|\| )?vars\.{k} \|\| '([^']*)' \}}\}})", yml, re.M).groups()
    assert all(len(x) < 21000 for x, _ in map(val, ("FLOP_DIRECT_MINERS", "FLOP_DIRECT_MINERS_MORE", "FLOP_DIRECT_LONG_MINERS",
                                                    "FLOP_DIRECT_PREFER_MINERS")))
    addr = [x.split()[0] for k in ("FLOP_DIRECT_MINERS", "FLOP_DIRECT_MINERS_MORE") for x in val(k)[1].split(";") if x.strip()]
    assert len(addr) == len(set(addr))
    names = val("FLOP_DIRECT_LONG_MINERS")[1].split()
    assert len(names) == len(set(names)) >= 20 and all(sum(a.startswith(n) for a in addr) == 1 for n in names)


def test_first_tier_stats_are_refreshed_before_older_miners(monkeypatch, three_miners):
    """Bậc đầu được đọc lại trước dù miner khác có số liệu cũ hơn; miner khác vẫn có phần cập nhật của mình."""
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setattr(fd, "STAB_REFRESH_MAX", 1)
    monkeypatch.setattr(fd, "STAB_REFRESH_COLD", 1)
    import miner_stability
    net = miner_stability.net_stats(_paid_rows(40, age=3700), NOW)

    def reads(prefer):
        monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", prefer)
        ms = {fd._mkey(a): {"stab": {"at": NOW - age, "net": net, "read": NOW - age}}
              for a, age in ((MINER, 4000), (M2, 9000), (M3, 8000))}
        seen, logs = [], []
        step({fd.KEY: {"miners": ms}}, MultiCLI(), log=lambda x: logs.append((x, list(seen))), offers_fn=_any_offer,
             miner_history_fn=lambda a: (seen.append(a), _paid_rows(40, age=3700))[1])
        return next(s for x, s in logs if "xếp hạng ổn định" in x)
    assert reads("") == [M2]                                                   # như cũ: cũ nhất trước
    assert reads(MINER[:8]) == [MINER, M2]                                     # bậc đầu trước, rồi phần của miner khác
    with monkeypatch.context() as mp:                                          # M3 không đủ 8 lượt: đọc sau cùng
        mp.setattr(fd, "few_turns_block", lambda st, now: "ít lượt" if (st.get("stab") or {}).get("at") == NOW - 8000 else "")
        assert reads(f"{MINER[:8]} {M3[:8]}") == [MINER, M2]
    monkeypatch.setattr(fd, "STAB_REFRESH_PREFER", 1)
    assert reads(f"{MINER[:8]} {M3[:8]}") == [M3, MINER]                       # có trần mỗi lượt, cũ nhất trước
    monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", MINER[:8])                   # nhóm mở phiên trước cả miner ưu tiên có số liệu cũ hơn
    monkeypatch.setenv("FLOP_DIRECT_LONG_FIRST_SEC", "0")
    assert reads(M3[:8]) == [MINER, M3]


def test_first_group_opens_cheap_and_fast_miner_first(monkeypatch, three_miners):
    """Trong nhóm ưu tiên: cọc thấp + nhanh trước cả nấc ổn định; ngoài nhóm thì không đổi."""
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    hist = {MINER: _paid_rows(40, age=3700), M2: _paid_rows(40, age=3700) + _paid_rows(1, age=600, start=100),
            M3: _paid_rows(30, "REFUNDED", "timedout")}

    def first(prefer, mine, two):
        monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", prefer)
        ms = {fd._mkey(a): {"offer_min": [d, NOW - 60], "turn_s": t, "turn_at": NOW - 60}
              for a, (d, t) in ((MINER, mine), (M2, two))}
        logs, cli = [], MultiCLI()
        step({fd.KEY: {"miners": ms}}, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])
        return cli.miners()[0], logs
    both = f"{MINER[:8]} {M2[:8]}"
    got, logs = first(both, (0.4, 20.0), (0.4, 90.0))
    assert got == MINER and any("cọc 0.4, 20s/lượt" in x for x in logs), logs      # nhanh hơn, dù nấc thấp hơn
    assert first(both, (0.4, 90.0), (0.4, 20.0))[0] == M2
    assert first("", (0.4, 20.0), (0.4, 90.0))[0] == M2                            # không ở nhóm: nấc cao trước như cũ


def test_equal_deposit_prefers_larger_channel_share(monkeypatch, three_miners):
    """Cọc bằng nhau: phần công suất mỗi kênh lớn hơn đi trước dù trả lời chậm hơn; cọc thấp hơn vẫn đứng trước."""
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS", "10")
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "120000")
    monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", f"{MINER[:8]} {M2[:8]}")
    hist = {MINER: _paid_rows(40, age=3700), M2: _paid_rows(40, age=3700), M3: _paid_rows(30, "REFUNDED", "timedout")}

    def order(mine, two):
        ms = {fd._mkey(a): {"offer_min": [d, NOW - 60], "turn_s": 30.0 + 10 * i, "turn_at": NOW - 60,
                            "ccap": [NOW - 60, 1, 1, 0.5, 3] + ([share] if share else [])}
              for i, (a, (d, share)) in enumerate(((MINER, mine), (M2, two)))}
        logs = []
        step({fd.KEY: {"miners": ms}}, LaunchCLI(), log=logs.append, offers_fn=_any_offer, prompts=["Q?"],
             miner_history_fn=lambda a: hist[a])
        line = next(x for x in logs if "nhóm ưu tiên:" in x)
        return (MINER if line.index(MINER[:8]) < line.index(M2[:8]) else M2), line
    got, line = order((0.4, 6170), (0.4, 40000))
    assert got == M2 and "40000 Gn/block mỗi kênh" in line                      # chậm hơn nhưng kênh đóng sớm hơn nhiều
    assert order((0.4, 14500), (0.4, 14600))[0] == MINER                        # gần bằng nhau: nhanh trước như cũ
    assert order((0.4, None), (0.4, None))[0] == MINER                          # chưa có số liệu: thứ tự cũ
    assert order((0.4, 6170), (0.5, 40000))[0] == MINER                         # cọc thấp vẫn đứng trước


def test_share_reorder_keeps_every_deposit_slot():
    items = [("a", 1, 900), ("b", 2, 2400), ("c", 1, 300), ("d", None, 1), ("e", 2, 600), ("f", 1, 350)]
    got = fd.share_reorder(items, lambda m: m[1], lambda m: m[2])
    assert "".join(m[0] for m in got) == "cefdba"                               # 300 và 350 cùng khoảng 120 giây
    assert [m[1] for m in got] == [m[1] for m in items]
    st = {"ccap": [NOW, 1, 1, 0.5, 3, 40000], "turn_s": 10, "turn_at": NOW}
    assert fd.channel_share(st, NOW) == 40000 and fd.channel_share(st, NOW + fd.CHAIN_CAPS_KEEP_SEC + 1) == 0
    assert fd.channel_share({"ccap": [NOW, 1, 1, 0.5, 3]}, NOW) == 0 and fd.close_sec_est({}, None, NOW) >= 2400


def test_cheap_fast_cost_and_speed_estimate():
    now = 1_000_000
    st = {"offer_min": [0.99, 5], "turn_s": 30.0, "turn_at": now - 60}
    assert fd.turn_sec_est(st, {"secs": 1000}, now) == (30.0, "đo")
    assert fd.turn_sec_est({**st, "turn_at": now - 4 * 86400}, {"secs": 1000}, now) == (180.0, "ước")   # số đo cũ
    assert fd.turn_sec_est({}, None, now) == (None, "")
    c = lambda d, t: fd.cheap_fast_cost({"offer_min": [d, 5], "turn_s": t, "turn_at": now}, None, now, "1.25")
    assert c(0.99, 28) < c(1.15, 19) < c(1.15, 59) < c(1.15, 111) < c(10, 19)
    assert fd.cheap_fast_cost({}, None, now, "1.25") == 2.0 and fd.cheap_fast_cost(st, None, now, None) == 1.25


def test_paid_secs_uses_recent_paid_channels_only():
    import miner_stability as ms
    now = 1_800_000_000
    row = lambda i, dur, pay="PAID", age=9000: {"channelId": i, "openedAt": (now - age) * 1000, "updatedAt": (now - age + dur) * 1000,
                                               "paymentStatus": pay, "status": "settled", "observationHead": "finalized"}
    rows = [row(i, 100 * (i + 1)) for i in range(8)]
    assert ms.paid_secs(rows, now) == 300 and ms.net_stats(rows, now)["secs"] == 300
    assert ms.paid_secs(rows[:4], now) is None and ms.paid_secs([row(i, 5, "REFUNDED") for i in range(9)], now) is None
    assert ms.paid_secs([row(i, 100, age=90000) for i in range(9)], now) is None


# --- xin thẳng miner là đường chính, mailbox dự phòng (22/12) ---------------------------------------------------------

def _nonce(n):
    r = offer()
    r["offer"]["nonce"] = str(n)
    return r


def _offer_sources(monkeypatch, direct, mailbox, status=""):
    """Chạy một lượt; trả (kết quả, số lần xin miner, số lần đọc mailbox, log, nonce đưa cho CLI)."""
    fd.OFFER_STATUS.clear()
    monkeypatch.setattr(fd, "_sleep", lambda s: None)                 # canh chỗ trống không chờ thật
    asks, reads, logs, given = [], [], [], []

    def ask(ep):
        asks.append(ep)
        if isinstance(direct, Exception):
            raise direct
        if status:
            fd.OFFER_STATUS[ep.rstrip("/")] = status
        return direct

    def mail(miner, mh):
        reads.append(miner)
        return mailbox
    put = fd.OfferRelay.put
    monkeypatch.setattr(fd.OfferRelay, "put", lambda self, m, rows: (given.append(rows), put(self, m, rows))[1])
    r = step({}, CLI(), offers_fn=mail, request_offer_fn=ask, log=logs.append)
    return r, len(asks), len(reads), logs, given


def test_direct_offer_is_primary_and_mailbox_is_not_read(monkeypatch):
    r, asks, reads, logs, given = _offer_sources(monkeypatch, [_nonce(7)], [_nonce(1), _nonce(2)])
    assert r["outcome"] == "opened" and (asks, reads) == (1, 0)
    assert given == [[_nonce(7)]]


@pytest.mark.parametrize("direct,status", [
    ([], 'HTTP 503 {"error":"no free capacity for another offer"}'),
    ([], 'HTTP 503 {"error":"all offer slots are currently leased; retry in a few seconds"}'),
    ([], 'HTTP 503 {"error":"offer headroom guard: 13 free slot(s), 8 outstanding offer(s) / 14 slots"}'),
    (OSError("x"), ""), ([], "HTTP 404"), ([], "HTTP 502 <html>bad gateway</html>"), ([], "")])
def test_mailbox_is_the_fallback_when_the_miner_cannot_be_asked(monkeypatch, direct, status):
    r, asks, reads, logs, _ = _offer_sources(monkeypatch, direct, [offer()], status)
    assert r["outcome"] == "opened" and (asks, reads) == (1, 1)
    assert any("dùng mailbox dự phòng (1 offer)" in x for x in logs), logs


@pytest.mark.parametrize("status", [
    'HTTP 503 {"error":"miner_temporarily_paused"}',
    'HTTP 503 {"error":"ad1 admission guard: too many open sessions without a served turn"}',
    'HTTP 503 {"error":"the miner holds the most reservations the chain allows"}',
    'HTTP 503 {"error":"chain fee multiplier 61x exceeds offer ceiling 55x"}'])
def test_mailbox_is_not_used_when_the_miner_clearly_declines(monkeypatch, status):
    r, asks, reads, logs, _ = _offer_sources(monkeypatch, [], [offer()], status)
    assert r["outcome"] == "offer_lookup_error" and reads == 0 and asks >= 1
    assert any("không ký offer: HTTP 503" in x for x in logs), logs


@pytest.mark.parametrize("direct,want", [([_nonce(7)], ["7"]), ([], ["1", "2"])])
def test_multiturn_sdk_sees_the_direct_offer_or_the_mailbox_fallback(monkeypatch, direct, want):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    fd.OFFER_STATUS.clear()
    seen = []

    class C(LaunchCLI):
        def __call__(self, cmd, env, timeout):
            if "launch" in cmd:
                seen.append(sorted(x["offer"]["nonce"] for x in
                                   _get_offers(cmd[cmd.index("--indexer") + 1], MINER, MH)["data"]))
            return super().__call__(cmd, env, timeout)
    r = step({}, C(), offers_fn=lambda a, b: [_nonce(1), _nonce(2)], request_offer_fn=lambda ep: direct)
    assert r["outcome"] == "opened" and seen[0] == want


def test_mailbox_error_is_retried_then_skipped_for_a_while(monkeypatch):
    naps, logs, calls, down, t = [], [], [], {}, [1000.0]
    monkeypatch.setattr(fd, "_sleep", naps.append)

    def flaky(miner, mh):
        calls.append(miner)
        if len(calls) < 3:
            raise RuntimeError("x")
        return [offer()]
    kw = dict(down=down, clock=lambda: t[0], log=logs.append)
    assert fd.read_mailbox(flaky, MINER, MH, **kw) == ("ok", [offer()])
    assert len(calls) == 3 and naps == [2, 4] and not down and not logs

    def dead(code):
        def f(miner, mh):
            calls.append(miner)
            e = RuntimeError("x")
            e.response = type("R", (), {"status_code": code})()
            raise e
        return f
    calls.clear()
    assert fd.read_mailbox(dead(503), MINER, MH, **kw) == ("err", "HTTP 503") and len(calls) == 3
    assert fd.read_mailbox(dead(503), MINER, MH, **kw) == ("err", "HTTP 503") and len(calls) == 3   # miner sau: không chờ lại
    assert len(logs) == 1 and "mailbox lỗi 3 lần (HTTP 503)" in logs[0]
    t[0] += fd.MAILBOX_DOWN_SEC + 1
    assert fd.read_mailbox(flaky, MINER, MH, **kw)[0] == "ok"
    # 404 = explorer không còn API này: hỏi đúng một lần, cả lượt không hỏi nữa.
    calls.clear(), naps.clear(), logs.clear(), down.clear()
    assert fd.read_mailbox(dead(404), MINER, MH, **kw) == ("err", "HTTP 404")
    t[0] += 10 * fd.MAILBOX_DOWN_SEC
    assert fd.read_mailbox(dead(404), M2, MH, **kw) == ("err", "HTTP 404")
    assert len(calls) == 1 and not naps and len(logs) == 1 and "chỉ xin thẳng miner" in logs[0]


def test_poll_offers_asks_in_parallel_batches_and_stops_when_it_has_enough():
    import threading
    together, asked = threading.Barrier(fd.SLOT_WATCH_BATCH, timeout=10), []

    def ask(ep):
        asked.append(ep)
        together.wait()                                   # chỉ qua được khi cả nhóm chạy CÙNG LÚC
        if ep == "e1":
            raise OSError("x")
        return [offer()] if ep in ("e5", "e6") else []
    eps = [f"e{i}" for i in range(12)]
    got = fd.poll_offers(ask, eps, 1)
    assert sorted(asked) == sorted(eps[:8]) and [e for e in got if got[e]] == ["e5", "e6"]
    assert "OSError" in fd.OFFER_STATUS.pop("e1")


def test_watch_offer_asks_once_without_waiting(monkeypatch):
    import requests
    seen = []

    class R:
        status_code, text = 503, '{"error":"no free capacity for another offer"}'

        def json(self):
            return {"error": "no free capacity for another offer", "retry_after_seconds": 5}
    monkeypatch.setattr(requests, "post", lambda url, **k: seen.append(k["timeout"]) or R())
    monkeypatch.setattr(fd.time, "sleep", lambda s: pytest.fail("không được chờ"))
    assert fd.watch_offer("https://m9.example/") == [] and seen == [fd.SLOT_WATCH_TIMEOUT]


@pytest.mark.parametrize("mailbox", [[], None])
def test_out_of_offers_with_no_mailbox_offer_stays_a_short_busy_wait(monkeypatch, mailbox):
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "0")
    st = {}

    def ask(ep):
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []

    def mail(miner, mh):
        if mailbox is None:
            raise RuntimeError("404")
        return mailbox
    cli = CLI()
    r = step(st, cli, offers_fn=mail, request_offer_fn=ask)
    ms = st[fd.KEY]["miners"][fd._mkey(MINER)]
    assert r["outcome"] != "opened" and not cli.sessions()
    assert ms["wait_why"] == fd.BUSY_WHY and ms["wait_until"] - NOW == 180


# --- kết nối lại miner khi lỗi chớp nhoáng (22/12) -------------------------------------------------------------

def test_miner_ready_asks_again_after_a_transient_error(monkeypatch):
    naps = []
    monkeypatch.setattr(fd, "_sleep", naps.append)

    def poster(*answers):
        left = list(answers)
        return lambda u, b, t: left.pop(0)
    assert fd.miner_ready("https://m.example", MINER, post=poster((502, None), (200, _proof()))) == ""
    assert naps == [1] and fd.READY_TIMEOUT_SEC == 8           # 31/12: 2 lần, mỗi lần 8 giây
    naps.clear()

    def hang(u, b, t):
        naps.append(t)
        raise TimeoutError
    assert "không trả lời" in fd.miner_ready("https://m.example", MINER, post=hang) and naps == [8, 1, 8]
    naps.clear()
    assert "HTTP 502" in fd.miner_ready("https://m.example", MINER, post=poster(*[(502, None)] * 2))
    assert naps == [1]
    naps.clear()                                       # từ chối rõ ràng: không hỏi lại
    assert "ready" in fd.miner_ready("https://m.example", MINER, post=poster((200, _proof(ready=False))))
    assert "HTTP 404" in fd.miner_ready("https://m.example", MINER, post=poster((404, None)))
    monkeypatch.setenv("FLOP_DIRECT_MINER_RETRIES", "0")
    assert "HTTP 502" in fd.miner_ready("https://m.example", MINER, post=poster((502, None)))
    assert naps == []


def test_miner_retries_setting_reaches_the_cli_and_the_child_agent(monkeypatch, tmp_path):
    assert fd.miner_retries() == 6 and _wf("FLOP_DIRECT_MINER_RETRIES") == "6"
    env = fd.mt_prepare(str(tmp_path), "/work", "mt-1", ["q"], 256)
    cfg = json.loads((tmp_path / "home" / "mt-1" / "mt.json").read_text())
    assert env["FLOP_MINER_RETRIES"] == "6" and env["FLOP_MINER_RETRY_WINDOW_MS"] == str(fd.MINER_RETRY_WINDOW_MS)
    # Gửi lại muộn nhất vẫn trong 600 s kênh còn lại khi SDK bắt đầu lượt; agent con chờ thêm cả lúc chờ block chốt (mở kênh
    # / nạp thêm nằm trong lượt), và phiên chừa đủ cho một lượt cuối như vậy + đóng kênh.
    # Agent con không bao giờ được bỏ lượt trước SDK: chờ hơn cả lượt đầu xấu nhất (mở kênh, xin vào kênh 8 phút, gửi lại, im lặng 10 phút).
    assert env["FLOP_CAP_WAIT_MS"] == "25000"
    assert (env["FLOP_MINER_BUSY_WINDOW_MS"], env["FLOP_TURN_SILENT_MS"], env["FLOP_ADMIT_WAIT_MS"]) == ("540000", "600000", "480000")
    assert cfg["turn_ms"] >= 90000 + fd.OFFER_WAIT_MS + 480000 + 90000 + fd.TURN_RETRY_MAX_MS + 600000
    assert f"Math.min({2700000}," in open(fd.MT_AGENT_JS, encoding="utf-8").read() and cfg["turn_ms"] <= 2700000
    assert f"TURN_MAX = {fd.TURN_RETRY_MAX_MS}" in fd._FEE_HOOK_MAIN
    assert 300000 + 30000 + fd.MINER_RETRY_WINDOW_MS <= 600000
    assert fd.mt_session_timeout(60) >= fd.mt_max_sec() + fd.mt_turn_ms() / 1000 + fd.MT_CLOSE_MARGIN_SEC + 60
    monkeypatch.setenv("FLOP_DIRECT_MINER_RETRIES", "99")
    assert fd.miner_retries() == 6
    monkeypatch.setenv("FLOP_DIRECT_MINER_RETRIES", "0")
    env = fd.mt_prepare(str(tmp_path), "/work", "mt-2", ["q"], 256)
    assert env["FLOP_MINER_RETRIES"] == "0"
    assert json.loads((tmp_path / "home" / "mt-2" / "mt.json").read_text())["turn_ms"] == 330000 + 90000 + fd.OFFER_WAIT_MS


def test_miner_retry_lines_are_logged_and_never_become_the_error(monkeypatch, tmp_path):
    logs = []
    chans = []
    monkeypatch.setattr(fd, "_mt_read_journal", lambda *a: chans)
    se = ("Error: the miner went away\n[miner-retry] bật trong x/transport-http.js\n"
          "[miner-retry] miner lỗi ở /session/info-proof (HTTP 502) — kết nối lại 1/3\n")
    run = fd._multiturn_runner(lambda c, e, t: (1, "", se), str(tmp_path), "mt-1", logs.append)
    rc, _so, err = run(["launch"], {"FLOP_MINER_RETRIES": "3"}, 700)
    assert rc == 1 and json.loads(err)["message"] == "the miner went away"
    assert [x for x in logs if "miner-retry" in x] == [
        "[direct] [miner-retry] miner lỗi ở /session/info-proof (HTTP 502) — kết nối lại 1/3"]
    assert fd.mt_result(1, "", se.split("\n", 1)[1], [])[2].find("miner-retry") < 0
    logs.clear()                                       # có kênh mà hook không khớp mã SDK -> cảnh báo
    chans.append({"channel": CH, "state": "closed", "turns": 3})
    fd._multiturn_runner(lambda c, e, t: (0, "", ""), str(tmp_path), "mt-1", logs.append)(
        ["launch"], {"FLOP_MINER_RETRIES": "3"}, 700)
    assert any("không khớp mã SDK" in x for x in logs)


_FAKE_TRANSPORT = """export class HttpSessionTransport {
  servedTurns = 0;
  constructor(answers, onFrame) { this.answers = answers; this.sent = 0; this.options = { onFrame }; }
  async serveTurn(input) {
    this.sent += 1; this.servedTurns += 1;
    const a = this.answers.shift();
    if (a === "ok") return input;
    if (a === "frame") { this.options.onFrame({ type: "chunk" }); throw new Error("https://m/session/turn → 502 x"); }
    if (a === "reset") throw Object.assign(new TypeError("fetch failed"), { cause: { code: "ECONNRESET" } });
    throw new Error("https://m/session/turn → " + a);
  }
}
//# sourceMappingURL=x.map"""

_RETRY_MAIN = """import http from "node:http";
import { HttpSessionTransport } from "./transport-http.js";
const real = setTimeout;                               // bỏ thời gian nghỉ giữa các lần thử
globalThis.setTimeout = (f, ms, ...a) => real(f, ms >= 2000 && ms <= 90000 ? 1 : ms, ...a);
const out = {};
for (const [k, answers] of Object.entries({
  flaky: ["500 {}", "502 <html>", "reset", "ok"], dead: Array(9).fill("503 x"), refused: ["401 x", "ok"],
  fence: ["429 {}", "ok"], partial: ["frame", "ok"] })) {
  let frames = 0;
  const t = new HttpSessionTransport([...answers], () => { frames += 1; });
  let r;
  try { r = await t.serveTurn("q"); } catch (e) { r = "ERR"; }
  out[k] = [r, t.sent, t.servedTurns, frames];
}
const hits = {};
const srv = http.createServer((q, s) => {
  q.resume();
  const n = hits[q.url] = (hits[q.url] || 0) + 1;
  if (q.url === "/a/session/close" && n === 1) return q.socket.destroy();       // có thể đang settle: không gửi lại
  if (q.url === "/b/session/offer") return s.writeHead(503).end();              // hết chỗ: không phải lỗi chớp nhoáng
  if (q.url === "/a/session/open" && n === 1) return q.socket.destroy();
  if (q.url === "/c/session/close") return s.writeHead(502).end("<html>bad gateway</html>");   // cổng của miner lỗi mãi
  s.writeHead(n < 3 && !q.url.endsWith("open") ? 502 : 200).end("{}");
});
await new Promise((r) => srv.listen(0, "127.0.0.1", r));
for (const p of ["/a/session/info-proof", "/a/session/open", "/a/session/close", "/b/session/close", "/b/session/offer", "/rpc",
                 "/c/session/close"]) {
  let st;
  try { st = (await fetch(`http://127.0.0.1:${srv.address().port}${p}`, { method: "POST", body: "{}" })).status; }
  catch (e) { st = e?.name === "TimeoutError" ? "WAIT" : "ERR"; }
  out[p] = [st, hits[p]];
}
srv.closeAllConnections(); srv.close();
console.log(JSON.stringify(out));
"""


_BUSY_MAIN = """import { HttpSessionTransport } from "./transport-http.js";
const real = setTimeout; let now = 0; Date.now = () => now;       // mỗi lần nghỉ / mỗi lần gửi đẩy đồng hồ giả
globalThis.setTimeout = (f, ms, ...a) => { now += ms; return real(f, 1, ...a); };
const out = {}, many = (x) => Array(99).fill(x), busy = '429 {"error":"gpu_busy","code":"turn_queue_timeout"}';
const late = '500 {"error":"TimeoutError: session inference deadline exceeded"}';
for (const [k, done, answers, step, blocks] of [["later", 7, many(busy), 1000], ["first", 0, many(busy), 1000], ["queue", 0, many(busy), 100000],
  ["mixed", 7, ["502 x", ...many(busy)], 1000], ["other429", 7, many("429 {}"), 1000], ["free", 7, [busy, busy, "ok"], 1000],
  ["temp", 0, many("502 x"), 1000], ["backend", 0, [...Array(6).fill('500 {"error":"backend down"}'), "ok"], 1000],
  ["late", 0, [late, "ok"], 250000], ["late2", 0, [late, late, "ok"], 250000], ["late7", 7, [late, "ok"], 250000],
  ["late7x2", 7, [late, late, "ok"], 250000], ["cf7x2", 7, ["524 <html>", late], 100000], ["busylate", 7, [busy, late, late], 1000], ["latebusy", 7, [late, ...many(busy)], 1000],
  ["latetemp", 7, [late, ...many("502 x")], 1000], ["cf", 0, ["524 <html>", "ok"], 100000], ["cf2", 0, ["524 <html>", "524 <html>", "ok"], 100000],
  ["ending", 7, [late, "ok"], 250000, 640], ["endbusy", 7, many(busy), 1000, 700]]) {
  const t = new HttpSessionTransport([...answers], () => {}); t.servedTurns = done; t.turnTimeoutMs = 300000;
  const serve = t.answers.shift.bind(t.answers), waits = [];
  t.answers.shift = () => { waits.push(t.turnTimeoutMs / 1000); now += step; return serve(); };
  await globalThis[Symbol.for("flop.admit")](async () => {}, blocks ?? 100000);
  const t0 = now; let r, full = "";
  try { r = await t.serveTurn("q"); } catch (e) { full = e.reason ?? ""; r = e.name + " " + (e.reason ?? "").slice(0, 28); }
  out[k] = [r, t.sent, t.servedTurns, Math.round((now - t0) / 1000), waits[0], t.turnTimeoutMs, full];
}
for (const [k, bad, msg] of [["in", 5, "https://m/session/open \\u2192 503 {}"], ["never", 999, "miner has no channel authentication challenge"],
  ["wrong", 9, "channel info no longer matches the proven miner identity"]]) {
  let n = 0, r; const t0 = now;
  try { r = await globalThis[Symbol.for("flop.admit")](async () => { if (n++ < bad) throw new Error(msg); return "vào"; }, 2400); } catch { r = "ERR"; }
  out[k] = [r, n, Math.round((now - t0) / 1000)];
}
console.log(JSON.stringify(out));
"""


_FAKE_PEER = """import { fetchMinerSessionInfo, u8aEq, modelIdentityHash } from "./info.js";
let nonce = 0;
export async function channelSessionAuth(endpoint, channelId, expected, fetchImpl) {
    const probe = await fetchImpl(`${endpoint}/session/info`, {});
    const challenge = probe.headers.get("x-flop-session-challenge");
    const headers = (method, path, body) => ({ "x-flop-channel": channelId, "x-flop-nonce": String(++nonce), "x-flop-challenge": challenge, "x-sig": path + body });
    const info = await fetchMinerSessionInfo(endpoint, headers("GET", "/session/info", ""), undefined, fetchImpl);
    if (info.minerAddress !== expected.minerAddress)
        throw new Error("channel info no longer matches the proven miner identity");
    return headers;
}
"""

_REAUTH_MAIN = """import http from "node:http";
import { channelSessionAuth } from "./peer-info.js";
const real = setTimeout; globalThis.setTimeout = (f, ms, ...a) => real(f, ms >= 1000 && ms <= 90000 ? 1 : ms, ...a);
let m, log; const srv = http.createServer((q, s) => { let b = ""; q.on("data", (x) => b += x); q.on("end", () => {
  const h = q.headers, info = q.url === "/session/info", no = () => { if (!info) log.push(401); s.writeHead(401, { "x-flop-session-challenge": m.code }).end("{}"); };
  if (!info && m.down > 0) { m.down--; log.push(502); return s.writeHead(502).end(); }
  if (h["x-flop-challenge"] !== m.code || m.seen.has(h["x-flop-nonce"]) || m.forgot || h["x-sig"] !== q.url + b) return no();
  m.seen.add(h["x-flop-nonce"]);
  if (info) return s.end(JSON.stringify({ minerAddress: m.name, enclaveKey: "k", modelIdentity: "i" }));
  if (m.drop > 0) { m.drop--; log.push("drop"); return q.socket.destroy(); }
  log.push(200); s.end("{}"); }); });
await new Promise((r) => srv.listen(0, "127.0.0.1", r));
const url = `http://127.0.0.1:${srv.address().port}`, out = {};
for (const [k, change] of Object.entries({ same: {}, code: { code: "b".repeat(64) }, restart: { code: "c".repeat(64), down: 4 }, lost: { drop: 1 },
  forgot: { code: "d".repeat(64), forgot: true }, other: { code: "e".repeat(64), name: "X" } })) for (const op of ["ack", "turn", "checkpoint", "close"]) {
  m = { code: "a".repeat(64), seen: new Set(), name: "M", down: 0, drop: 0 }; log = [];
  const sign = await channelSessionAuth(url, "0x" + k + op, { minerAddress: "M", enclaveKey: "k", modelIdentity: "i" }, (u, i) => fetch(u, i));
  Object.assign(m, change); let r;
  try { r = (await fetch(`${url}/session/${op}`, { method: "POST", body: "{}", headers: sign("POST", "/session/" + op, "{}") })).status; } catch { r = "ERR"; }
  out[k + "/" + op] = [r, log];
}
srv.closeAllConnections(); srv.close();
console.log(JSON.stringify(out));
"""


def test_a_session_survives_a_miner_that_changes_its_session_code(tmp_path):
    """31/12: kênh 0x5c696269 chạy tốt 15 lượt rồi /session/ack trả 401 và SDK bỏ cả kênh (cọc 3,87)."""
    import subprocess
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "peer-info.js").write_text(_FAKE_PEER)
    (tmp_path / "info.js").write_text("""export const u8aEq = (a, b) => a === b, modelIdentityHash = (x) => x;
export async function fetchMinerSessionInfo(url, headers, signal, fetchImpl) {
  const r = await fetchImpl(url + "/session/info", { headers, signal });
  if (!r.ok) throw new Error("miner /session/info \\u2192 " + r.status);
  return r.json();
}""")
    (tmp_path / "main.js").write_text(_REAUTH_MAIN)

    def run(tries):
        p = subprocess.run([_node(), f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                           env={"PATH": os.environ["PATH"], "FLOP_MINER_RETRIES": tries, "FLOP_TURN_TIMEOUT_MS": "300000"})
        assert p.returncode == 0, p.stderr
        return json.loads(p.stdout), p.stderr
    r, err = run("6")
    for op in ("ack", "turn", "checkpoint", "close"):
        assert r["same/" + op] == [200, [200]] and r["code/" + op] == [200, [401, 200]]
        assert r["forgot/" + op] == [401, [401]] and r["other/" + op] == [401, [401]]            # quên kênh / đổi danh tính: dừng như cũ
    for op in ("ack", "checkpoint"):
        assert r["restart/" + op] == [200, [502] * 4 + [401, 200]] and r["lost/" + op] == [200, ["drop", 200]]
    assert r["lost/close"] == ["ERR", ["drop"]]                                                   # có thể đang settle: không gửi lại
    assert "đã ký lại, phiên chạy tiếp" in err
    r, err = run("0")
    assert r["code/ack"] == [401, [401]] and "xin lại mã phiên" not in err                        # tắt gửi lại: SDK nguyên bản


@pytest.mark.parametrize("exported", [True, False])
def test_retry_table_agreed_with_the_owner(tmp_path, exported):
    """31/12: lỗi tạm 6 lần / ~4 phút, bận 20 lần / ~9 phút, quá giờ hoặc 524 một lần, im lặng 10 phút, chưa cho vào kênh 15 giây / 8 phút."""
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    cls = ("export class MinerTurnRejectedError extends Error { constructor(status, reason) { super(reason); this.reason = reason; "
           "this.name = 'MinerTurnRejectedError'; } }\n" if exported else "")
    (tmp_path / "transport-http.js").write_text(cls + _FAKE_TRANSPORT)
    (tmp_path / "main.js").write_text(_BUSY_MAIN)
    p = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                       env={"PATH": os.environ["PATH"], "FLOP_MINER_RETRIES": "6", "FLOP_TURN_SILENT_MS": str(fd.TURN_SILENT_MS)})
    assert p.returncode == 0, p.stderr
    r = json.loads(p.stdout)
    keep = "MinerTurnRejectedError enough work for this session"
    assert r["later"][0] == (keep if exported else "Error ") and r["later"][2] == (7 if exported else 8)    # giữ các lượt đã xong
    assert r["later"][1] == r["first"][1] and 18 <= r["first"][1] <= 21 and 480 <= r["first"][3] <= 600 and r["first"][0] == "Error "
    assert 5 <= r["queue"][1] <= 7                                                     # miner giữ mỗi lần 100 s: vẫn chỉ ~9 phút
    assert r["mixed"][0] == "Error " and r["other429"][0] == "Error "                  # không chắc miner chưa chạy: như cũ
    assert r["free"][:3] == ["q", 3, 8]
    assert r["temp"][:2] == ["Error ", 7] and 200 <= r["temp"][3] <= 260 and r["backend"][:3] == ["q", 7, 1]
    assert r["late"][:3] == ["q", 2, 1] and r["late2"][:2] == ["Error ", 2] and r["late7"][:3] == ["q", 2, 8]
    # 31/12: quá giờ hai lần mà đã có lượt xong -> đóng kênh trả miner; lượt đầu, hoặc lẫn lỗi không rõ miner đã chạy chưa: bỏ như cũ.
    for k, sent in (("late7x2", 2), ("cf7x2", 2), ("busylate", 3)):
        assert r[k][:3] == [keep if exported else "Error ", sent, 7 if exported else 8], k
        assert ("miner timed out" in r[k][6] and "deadline exceeded" in r[k][6]) == exported
    assert r["latetemp"][0] == "Error " and "GPU busy" in (r["later"][6] or "GPU busy")
    assert r["cf"][:3] == ["q", 2, 1] and r["cf2"][:2] == ["Error ", 2]
    assert all(r[k][4] == 600 and r[k][5] == 300000 for k in ("late", "temp", "first"))          # im lặng: 10 phút; trả lại mức của SDK
    # Kênh sắp hết hạn: không gửi lại, không chờ thêm; bận thì đóng kênh lấy tiền các lượt đã xong.
    # Quá giờ một lần rồi bận mãi, hay hết giờ phiên nên không gửi lại được: vẫn quyết toán các lượt đã xong.
    assert r["latebusy"][0] == r["later"][0] and r["latebusy"][1] >= 18 and ("miner timed out" in r["latebusy"][6]) == exported
    assert r["ending"][:2] == [keep if exported else "Error ", 1] and r["ending"][4] == 300 and r["endbusy"][0] == r["later"][0] and r["endbusy"][3] < 380
    assert r["in"] == ["vào", 6, 75] and r["never"][0] == "ERR" and r["never"][1] == 33 and r["never"][2] == 480 and r["wrong"][:2] == ["ERR", 1]
    assert ("quyết toán 7 lượt đã xong" in p.stderr) == exported and "miner đã cho vào kênh sau 5 lần" in p.stderr


@pytest.mark.parametrize("wrapped", [False, True])
def test_the_hook_lets_fetch_wait_through_ten_silent_minutes(tmp_path, wrapped):
    """31/12: Node 26 của image CLI bọc dispatcher .1 quanh .2; bản đầu dựng nhầm lớp bọc nên không nới được, lượt vẫn đứt ở 300 s."""
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "pre.mjs").write_text("""const k = (n) => Symbol.for("undici.globalDispatcher." + n);
globalThis.Agent = class { constructor(o) { this.o = o; } dispatch() {} };
globalThis.Wrap = class { constructor(d) { if (typeof d?.dispatch !== "function") throw new Error("must implement dispatch"); this.d = d; } };
const a = new Agent({});
if (process.env.WRAPPED === "1") { globalThis[k(2)] = a; globalThis[k(1)] = new Wrap(a); } else globalThis[k(1)] = a;""")
    (tmp_path / "main.mjs").write_text("""const [a, b] = [1, 2].map((n) => globalThis[Symbol.for("undici.globalDispatcher." + n)]);
console.log(JSON.stringify([a.constructor === Wrap, (a.d ?? a).o.headersTimeout, b?.o.headersTimeout ?? null, b ? a.d === b : null]));""")
    p = subprocess.run([n, f"--import={tmp_path / 'pre.mjs'}", f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.mjs"], cwd=tmp_path,
                       capture_output=True, text=True, timeout=30,
                       env={"PATH": os.environ["PATH"], "FLOP_MINER_RETRIES": "6", "FLOP_TURN_SILENT_MS": "600000", "WRAPPED": str(int(wrapped))})
    assert p.returncode == 0 and "không nới được" not in p.stderr and "fetch chờ im lặng tới 600 s" in p.stderr, p.stderr
    assert json.loads(p.stdout) == ([True, 660000, 660000, True] if wrapped else [False, 660000, None, None])


def test_the_hook_asks_the_miner_again_to_admit_an_open_channel(tmp_path):
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text("""export class L {
  rt = { n: 0, connect: async (...a) => { if (this.rt.n++ < 2) throw new Error("x"); return a.length; } };
  frame() {}
  async buy(channelId, key, info) { const opened = { maxDuration: 2400n };
            const transport = await this.rt.connect(channelId, key, info, (frame) => this.frame(frame)); return transport; }
}
""")
    (tmp_path / "main.js").write_text("""import { L } from "./long-session.js"; const real = setTimeout; globalThis.setTimeout = (f, ms, ...a) => real(f, 1, ...a);
const l = new L(); let r; try { r = await l.buy(1, 2, 3); } catch { r = "ERR"; } console.log(JSON.stringify([r, l.rt.n]));""")
    for on, want in (("6", [4, 3]), ("0", ["ERR", 1])):
        p = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                           env={"PATH": os.environ["PATH"], "FLOP_MINER_RETRIES": on, "FLOP_TURN_TIMEOUT_MS": "300000"})
        assert p.returncode == 0 and json.loads(p.stdout) == want, p.stderr


_STANDBY_MAIN = """import { signMortal } from "./flop-submitter.js";
await import("./capacity-reservation.js"); await import("./wallet-accounting.js");
const u8 = (s) => ({ toU8a: () => Buffer.from(s), toString: () => s, toJSON: () => s }), out = {};
const call = (k) => Object.assign(() => {}, { callIndex: Buffer.from(k) });
// pool: [miner, tip] của các lệnh mở thẳng đang chờ; rooms: số chỗ trống ở mỗi lần đọc
const go = async (name, rooms, pools, method = "openChannel") => {
  let reads = 0, polls = 0, beat;
  const one = (l, i) => l[Math.min(i, l.length - 1)];
  const api = { room: async () => { const n = one(rooms, reads++); if (n === null) throw new Error("ws"); return { fits: n > 0, reason: "fully_reserved", block: 9n, free: BigInt(n), rate: 1n }; },
    tx: { computeChannel: { openChannel: call("OC"), openChannelWithOffer: call("OO"), openChannelWithProfiledOffer: call("OP") } },
    registry: { createType: (_, x) => { const [m, tip] = JSON.parse(Buffer.from(x, "hex").toString().slice(2 + 6)); return { tip, method: { args: [u8(m), ...Array(8).fill(0), tip + m] } }; } },
    rpc: { author: { pendingExtrinsics: { raw: async () => one(pools, polls++).map(([m, tip]) => Buffer.from("OC" + m + JSON.stringify([m, tip])).toString("hex")) } },
      chain: { getFinalizedHead: async () => 5, getHeader: async () => ({ number: 1 }), getBlockHash: async () => "best",
        subscribeNewHeads: async (f) => { beat = setInterval(() => f({ hash: "h" }), 5); return () => clearInterval(beat); } } } };
  const tx = { method: { method, args: [u8("5Miner"), ...Array(8).fill({ toJSON: () => 1 }), { toJSON: () => 7 }] } };
  let r;
  try { r = await signMortal(api, tx, 64n); } catch (e) { r = e.message; }
  clearInterval(beat);
  out[name] = [r, reads];
};
const M = "5Miner", T = 15;
await go("waits", [0, 0, 0, 1], [[]]);
await go("rpc_blip", [null, 0, 1], [[]]);
await go("lower_tip", [1], [[[M, 14]]]);
await go("same_tip", [1], [[[M, T]], [[M, T]], []]);
await go("other_miner", [1], [[["5Other", 99]]]);
await go("lost_then_again", [1, 0, 0, 1], [[]]);
await go("never", [0], [[]]);
await go("outbid", [1], [[[M, 99]]]);
console.log(JSON.stringify(out));
"""


def test_a_prepared_session_signs_as_soon_as_the_chain_shows_room(tmp_path):
    """02/01 (chủ ví duyệt): 5G6A3jc7 còn 1 chỗ lúc 12:16Z và 12:40Z, bot tới nơi sau hơn 20 giây thì đã có ví khác chờ trước."""
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text(_FAKE_SUBMITTER, encoding="utf-8")
    (tmp_path / "capacity-reservation.js").write_text("export async function readMinerCapacity(api, miner, blockHash) { return api.room(); }\n", encoding="utf-8")
    (tmp_path / "wallet-accounting.js").write_text("export const f = (atoms, tx, tip) => atoms(tx.tip) !== 0n || atoms(tip) !== 0n;\n", encoding="utf-8")
    (tmp_path / "main.js").write_text(_STANDBY_MAIN, encoding="utf-8")
    env = {"PATH": os.environ["PATH"], "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_OPEN_PRIORITY_ATOMS": "15", "FLOP_SIGN_SLOT_MS": "10"}

    def go(**more):
        p = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={**env, **more})
        assert p.returncode == 0, p.stderr
        return json.loads(p.stdout), p.stderr
    out, err = go(FLOP_STANDBY_MS="2500")
    assert {k: v[0] for k, v in out.items() if k not in ("never", "outbid")} == dict.fromkeys(
        ("waits", "rpc_blip", "lower_tip", "same_tip", "other_miner", "lost_then_again"), 5), (out, err)
    assert out["waits"][1] == 5 and "bỏ qua 1 lệnh trả phí ưu tiên thấp hơn mình" in err          # 4 lần chờ + 1 lần ngay trước khi ký
    assert "standby is over" in out["never"][0] and "taken by pending opens" in out["outbid"][0]
    assert all(any(x in out[k][0] for x in fd.CHAIN_FULL_ERRORS) for k in ("never", "outbid"))
    out, err = go()                                                                                # không chờ sẵn: như trước
    assert out["waits"] == ["miner capacity is fully_reserved at the best block; not signing", 1]
    assert "taken by pending opens" in out["lower_tip"][0] and "chờ sẵn" not in err


def test_the_hook_prepares_a_session_while_the_miner_is_full(tmp_path):
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text(_WAIT_CAPACITY, encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { L } from "./long-session.js"; const out = [];
for (const cap of [{ fits: false, reason: "fully_reserved", rate: 1n, cap: 8n }, { fits: false, reason: "no_cap", rate: 0n, cap: 0n }, { fits: true }]) {
  const l = new L(99); l.rt.capacity = async () => cap; try { out.push((await l.waitCapacity()).fits); } catch (e) { out.push(e.message); } out.push(l.n); }
console.log(JSON.stringify(out));""")
    p = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                       env={"PATH": os.environ["PATH"], "FLOP_CAP_WAIT_MS": "400", "FLOP_STANDBY_MS": "60000"})
    assert p.returncode == 0 and json.loads(p.stdout) == [True, 0, "miner has no live calibrated capacity", 0, True, 0], (p.stdout, p.stderr)


_WAIT_CAPACITY = """export class L {
    cfg = { miner: "m", turnTimeoutSeconds: 40 };
    constructor(at) { this.n = 0; this.rt = { capacity: async () => ({ fits: this.n >= at, reason: "fully_reserved" }), pause: async () => { this.n++; await new Promise((r) => setTimeout(r, 50)); } }; }
    async waitCapacity() {
        for (let attempt = 0;; attempt++) {
            const capacity = await this.rt.capacity(this.cfg.miner);
            if (!capacity || capacity.fits)
                return capacity;
            if (capacity.reason === "no_cap")
                throw new Error("miner has no live calibrated capacity");
            if (attempt >= this.cfg.turnTimeoutSeconds)
                throw new Error(`miner capacity still ${capacity.reason} at finality`);
            await this.rt.pause();
        }
    }
}
"""


class StandbyCLI(LaunchCLI):
    """CLI giả cho phiên chuẩn bị sẵn: `script` = kết cục từng lần: "full" hết giờ chờ, "lost" ký rồi hỏng, "ok" mở được."""

    def __init__(self, script, clk):
        super().__init__(channels=(CH,), turns=1)
        self.script, self.clk = list(script), clk

    def __call__(self, cmd, env, timeout):
        if "launch" not in cmd:
            return super().__call__(cmd, env, timeout)
        how = self.script.pop(0) if self.script else "full"
        signed = "[priority] ký mở kênh với phí ưu tiên 1.5 FLOP"
        self.err, self.error, self.turns, self.channels, self.rc = signed, None, 1, [CH], 0
        if how != "ok":
            self.turns, self.channels, self.rc = 0, [], 1
            self.err = "" if how == "full" else signed
            self.error = ("turn 1: HTTP 422 FLOP turn failed: " + ("standby is over, miner capacity is still full at the best block; not signing" if how == "full"
                          else "computeChannel.MinerCapacityFullyReserved"))
        self.clk[0] += int(env.get("FLOP_STANDBY_MS", "0")) / 1000 if how == "full" else 20
        return super().__call__(cmd, env, timeout)


def _standby(monkeypatch, script, miners=MINER[:8], watch="900", st=None, boost=True, used=80001, **kw):
    monkeypatch.setenv("FLOP_DIRECT_STANDBY_MINERS", miners)
    monkeypatch.setenv("FLOP_DIRECT_LONG_ONLY", "on")
    monkeypatch.setenv("FLOP_DIRECT_LONG_FIRST_SEC", "3600")
    _boost(monkeypatch, group=MINER[:8]) if boost else _bare_env(monkeypatch)
    if not boost:
        monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", MINER[:8])
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", watch)
    clk, logs = [float(NOW)], []
    monkeypatch.setattr(fd, "_sleep", lambda s: clk.__setitem__(0, clk[0] + s))

    def ask(ep):
        fd.OFFER_STATUS[ep.rstrip("/")] = kw.get("why") or "HTTP 503 no free capacity for another offer"
        return []
    st = st or _share(MINER, cap=100000.0, ekey=[KEY1, MH])
    st[fd.KEY]["image"] = fd.DEFAULT_IMAGE
    cli = StandbyCLI(script, clk)
    step(st, cli, offers_fn=_gone, prompts=["Q?"], log=logs.append, clock=lambda: clk[0], request_offer_fn=ask, watch_offer_fn=ask,
         chain_reserved_fn=lambda m: used, balance_fn=lambda a: Decimal("54.06"), deadline=kw.get("deadline"))
    return cli.sessions(), logs, st


def test_a_full_standby_miner_gets_a_prepared_session(monkeypatch):
    s, logs, st = _standby(monkeypatch, ["full", "ok"])
    assert len(s) == 2 and all(x["env"]["FLOP_STANDBY_MS"] == "300000" for x in s), logs
    assert s[0]["cmd"][s[0]["cmd"].index("--enclave-key") + 1] == KEY1 and s[0]["env"]["FLOP_MT_TURNS"] == "1"
    assert s[0]["timeout"] >= fd.mt_session_timeout(60) + 295                       # giờ chờ sẵn không ăn vào giờ của phiên
    assert any("không có chỗ sau 300 giây chờ sẵn (chưa ký, không mất phí)" in x for x in logs)
    assert "standby_loss" not in st[fd.KEY] and [p["channel"] for p in st[fd.KEY]["pending"]] == [CH]
    s, logs, st = _standby(monkeypatch, [])                                          # hết 900 giây canh thì thôi
    assert [x["env"]["FLOP_STANDBY_MS"] for x in s][:2] == ["300000"] * 2 and 2 <= len(s) <= 3, logs
    assert st[fd.KEY]["pending"] == [] and st[fd.KEY]["day"]["escrow"] == 0


@pytest.mark.parametrize("kw", [{"miners": ""}, {"miners": "-"}, {"miners": "5Another"}, {"boost": False}, {"why": 'HTTP 503 {"error":"miner_temporarily_paused"}'},
                                {"watch": "50"}, {"deadline": NOW + 3080}])
def test_no_session_is_prepared_when_it_is_not_allowed(monkeypatch, kw):
    s, logs, _ = _standby(monkeypatch, ["ok"], **kw)
    assert s == [], logs
    said = [x for x in logs if "chưa chuẩn bị sẵn được" in x]                # lý do phải có trong log, mỗi lý do một lần
    if "why" in kw:
        assert len(said) == 1 and fd.PAUSED_WHY in said[0], logs
    assert len(said) == len(set(said))


def test_prepared_sessions_stop_for_the_day_after_two_signed_opens_that_failed(monkeypatch):
    """Chủ ví chốt 02/01: dừng sau 2 lần mất phí mỗi ngày."""
    s, logs, st = _standby(monkeypatch, ["lost", "lost", "ok"])
    assert len(s) == 2 and st[fd.KEY]["standby_loss"][1] == 2 == fd.STANDBY_MAX_LOSS, logs
    assert any("thôi chuẩn bị sẵn tới hết ngày UTC" in x for x in logs)
    for k in ("wait_until", "wait_why"):
        mst(st).pop(k, None)
    mst(st)["ccap"] = [NOW, 1, 1, 0.5, 3, 20000]
    assert _standby(monkeypatch, ["ok"], st=st)[0] == []
    st[fd.KEY]["standby_loss"][0] = "2000-01-01"                                     # ngày mới: lại được
    mst(st)["ccap"] = [NOW, 1, 1, 0.5, 3, 20000]
    for k in ("wait_until", "wait_why"):
        mst(st).pop(k, None)
    assert len(_standby(monkeypatch, ["ok"], st=st)[0]) == 1


def test_two_standby_miners_take_turns_also_across_runs(monkeypatch, three_miners):
    """02/01 (chủ ví): thêm 5H9RRm2d. Không luân phiên thì miner đứng đầu chiếm hết các đợt chờ."""
    _boost(monkeypatch, group=f"{MINER} {M2}")
    for k, v in {"STANDBY_MINERS": f"{MINER[:8]} {M2[:8]}", "LONG_ONLY": "on", "LONG_FIRST_SEC": "3600", "SLOT_WATCH_SEC": "700"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    clk, seen = [float(NOW)], []
    monkeypatch.setattr(fd, "_sleep", lambda s: clk.__setitem__(0, clk[0] + s))

    def ask(ep):
        fd.OFFER_STATUS[ep.rstrip("/")] = "HTTP 503 no free capacity for another offer"
        return []
    st = _share(MINER, M2, M3, cap=100000.0, ekey=[KEY1, MH])
    st[fd.KEY]["image"] = fd.DEFAULT_IMAGE
    for _ in range(2):
        for m in (MINER, M2):
            for k in ("wait_until", "wait_why"):
                st[fd.KEY]["miners"][fd._mkey(m)].pop(k, None)
        cli = StandbyCLI([], clk)
        step(st, cli, offers_fn=_gone, prompts=["Q?"], clock=lambda: clk[0], request_offer_fn=ask, watch_offer_fn=ask,
             chain_reserved_fn=lambda m: 80001, balance_fn=lambda a: Decimal("54.06"))
        seen += [next(n for n, m in enumerate((MINER, M2, M3)) if m in s["cmd"]) for s in cli.sessions()]
    assert len(seen) >= 4 and set(seen) == {0, 1} and all(a != b for a, b in zip(seen, seen[1:])), seen


def test_the_workflow_blocks_the_two_miners_that_refuse_our_deposit_size():
    """03/01 (chủ ví): 5GKJR2qA nhận cọc 48,148 FLOP rồi mới từ chối phiên; 5GpTgUTb cùng chủ."""
    bad = _wf("FLOP_DIRECT_DENY_MINERS")
    assert bad.split(",") == ["5GKJR2qAWXmDYn9qWaBFjtFoTWx95ATUCyXLizP7s5XHFigU", "5GpTgUTbTHmvRY47SaPDrHx68vfj1YFExTe1n8gagisdehyd"]
    assert all(fd.fg.account_pubkey(x) is not None for x in bad.split(","))            # địa chỉ sai thì bot lặng lẽ bỏ qua
    assert not any(x[:8] in _wf(f"FLOP_DIRECT_{k}") for x in bad.split(",")
                   for k in ("MINERS", "MINERS_MORE", "BOOST_MINERS", "STANDBY_MINERS"))


def test_the_workflow_prepares_sessions_only_at_the_approved_miner():
    names = _wf("FLOP_DIRECT_STANDBY_MINERS").split()
    assert names == ["5G6A3jc7", "5H9RRm2d"] and set(names) <= set(_wf("FLOP_DIRECT_BOOST_MINERS").split())


def test_the_hook_gives_up_quickly_when_the_slot_is_gone_before_signing(tmp_path):
    """02/01 11:50Z, 12:49Z: 5EoCfs2L mất chỗ trước khi ký, SDK ngồi chờ 504 s và 703 s."""
    import subprocess
    n = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text("""export class L {
    cfg = { miner: "m", turnTimeoutSeconds: 40 };
    constructor(at) { this.n = 0; this.rt = { capacity: async () => ({ fits: this.n >= at, reason: "fully_reserved" }), pause: async () => { this.n++; await new Promise((r) => setTimeout(r, 50)); } }; }
    async waitCapacity() {
        for (let attempt = 0;; attempt++) {
            const capacity = await this.rt.capacity(this.cfg.miner);
            if (!capacity || capacity.fits)
                return capacity;
            if (capacity.reason === "no_cap")
                throw new Error("miner has no live calibrated capacity");
            if (attempt >= this.cfg.turnTimeoutSeconds)
                throw new Error(`miner capacity still ${capacity.reason} at finality`);
            await this.rt.pause();
        }
    }
}
""")
    (tmp_path / "main.js").write_text("""import { L } from "./long-session.js"; const out = [];
for (const at of [2, 99]) { const l = new L(at); try { out.push((await l.waitCapacity()).fits); } catch (e) { out.push(e.message); } out.push(l.n < 30); }
console.log(JSON.stringify(out));""")
    gone = "miner capacity still fully_reserved at finality"
    for wait, want in (("400", [True, True, gone, True]), ("0", [True, True, gone, False])):
        p = subprocess.run([n, f"--import={tmp_path / fd.FEE_HOOK_FILE}", "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                           env={"PATH": os.environ["PATH"], "FLOP_CAP_WAIT_MS": wait, "FLOP_TURN_TIMEOUT_MS": "300000"})
        assert p.returncode == 0 and json.loads(p.stdout) == want, (p.stdout, p.stderr)
    assert any(x in gone for x in fd.CHAIN_FULL_ERRORS) and 16_000 < fd.CAP_WAIT_MS <= 30_000


def _node():
    import shutil
    n = shutil.which("node")
    if not n:
        pytest.skip("không có node")
    return n


def _run_retry_hook(tmp_path, retries):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "transport-http.js").write_text(_FAKE_TRANSPORT, encoding="utf-8")
    (tmp_path / "main.js").write_text(_RETRY_MAIN, encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_MINER_RETRIES": str(retries)}
    p = subprocess.run([node, "main.js"], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout), p.stderr


def test_sdk_hook_reconnects_to_a_failing_miner(tmp_path):
    out, err = _run_retry_hook(tmp_path, 3)
    assert out["flaky"] == ["q", 4, 1, 0]              # 3 lần kết nối lại, kênh vẫn đếm MỘT lượt
    assert out["dead"][:2] == ["ERR", 4]               # hết lần thử thì báo lỗi như cũ
    assert out["refused"][:2] == ["ERR", 1]            # từ chối rõ ràng: không gửi lại
    assert out["fence"][:2] == ["q", 2]
    assert out["partial"] == ["ERR", 1, 1, 1]          # đã nhận một phần câu trả lời: không gửi lại
    assert out["/a/session/info-proof"] == [200, 3] and out["/a/session/open"] == [200, 2]
    assert out["/a/session/close"] == ["ERR", 1] and out["/b/session/close"] == [200, 3]
    assert out["/b/session/offer"] == [503, 1] and out["/rpc"] == [502, 1]
    assert out["/c/session/close"] == ["WAIT", 4]      # 502 mãi ở close: SDK chờ kết quả trên chain, không bỏ kênh ngay
    assert "chờ miner quyết toán trên chain" in err
    assert "[miner-retry] bật trong" in err and "kết nối lại 3/3" in err


def test_sdk_hook_leaves_the_sdk_alone_when_retries_are_off(tmp_path):
    out, err = _run_retry_hook(tmp_path, 0)
    assert out["flaky"][:2] == ["ERR", 1] and out["/a/session/info-proof"] == [502, 1] and "miner-retry" not in err


def test_child_agent_talks_to_the_local_proxy(tmp_path):
    import http.server
    import subprocess
    import threading
    node, seen = _node(), []

    class H(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            seen.append((self.path, self.headers["authorization"],
                         json.loads(self.rfile.read(int(self.headers["content-length"])))))
            ok = len(seen) < 3
            body = json.dumps({"choices": [{"message": {"content": "đáp"}}], "usage": {"completion_tokens": 7}}
                              if ok else {"error": "turn_failed"}).encode()
            self.send_response(200 if ok else 422)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    (tmp_path / "mt.json").write_text(json.dumps({"turns": 5, "max_tokens": 64}))
    try:
        p = subprocess.run([node, fd.MT_AGENT_JS], capture_output=True, text=True, timeout=60, env={
            "PATH": os.environ.get("PATH", ""), "HOME": str(tmp_path), "ANTHROPIC_AUTH_TOKEN": "tok",
            "ANTHROPIC_MODEL": "m", "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{srv.server_address[1]}"})
    finally:
        srv.shutdown()
        srv.server_close()
    ev = fd._mt_lines(p.stdout)
    assert [e["ev"] for e in ev] == ["turn", "turn", "done"] and ev[0]["completion_tokens"] == 7
    assert ev[-1]["turns"] == 2 and "turn 3: HTTP 422" in ev[-1]["error"] and "turn_failed" in ev[-1]["error"]
    assert seen[0][:2] == ("/v1/chat/completions", "Bearer tok") and seen[0][2]["max_tokens"] == 64
    assert any("đáp" in m["content"] for m in seen[1][2]["messages"])


@pytest.mark.parametrize("cfg,fail_at,turns,gaps,total", [
    ({"turns": 4, "min_sec": 4, "max_sec": 60}, 0, 4, (0.8, 1.3), (3.9, 6)),       # giãn đều, chờ đủ rồi mới thoát
    ({"turns": 4, "min_sec": 0, "max_sec": 60}, 0, 4, (0, 0.5), (0, 2)),
    ({"turns": 4, "min_sec": 4, "max_sec": 60}, 2, 1, (0.8, 1.3), (0.9, 2.5))])    # lượt hỏng: đóng kênh ngay
def test_child_agent_keeps_the_session_open_for_the_minimum_time(tmp_path, cfg, fail_at, turns, gaps, total):
    import http.server
    import subprocess
    import threading
    node, at = _node(), []

    class H(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            at.append(time.time())
            self.rfile.read(int(self.headers["content-length"]))
            body = b'{"choices": [{"message": {"content": "ok"}}]}'
            self.send_response(422 if len(at) == fail_at else 200)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    # max_sec nhỏ nhất của agent con là 60 giây; min_sec không có sàn.
    (tmp_path / "mt.json").write_text(json.dumps({**cfg, "max_tokens": 64}))
    t0 = time.time()
    try:
        p = subprocess.run([node, fd.MT_AGENT_JS], capture_output=True, text=True, timeout=60, env={
            "PATH": os.environ.get("PATH", ""), "HOME": str(tmp_path), "ANTHROPIC_AUTH_TOKEN": "tok",
            "ANTHROPIC_MODEL": "m", "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{srv.server_address[1]}"})
    finally:
        srv.shutdown()
        srv.server_close()
    took = time.time() - t0
    assert fd._mt_lines(p.stdout)[-1]["turns"] == turns and total[0] <= took <= total[1] + 1, took
    assert all(gaps[0] <= b - a <= gaps[1] + 0.5 for a, b in zip(at, at[1:])), at


def test_child_agent_stops_cleanly_when_the_channel_has_enough_work(tmp_path):
    import http.server
    import subprocess
    import threading
    node, seen = _node(), []

    class H(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["content-length"]))
            seen.append(1)
            full = len(seen) == 3
            body = json.dumps({"error": {"message": "FLOP turn failed: enough work for this session: x", "code": "turn_failed"}}
                              if full else {"choices": [{"message": {"content": "ok"}}]}).encode()
            self.send_response(422 if full else 200)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    (tmp_path / "mt.json").write_text(json.dumps({"turns": 5, "max_tokens": 64}))
    try:
        p = subprocess.run([node, fd.MT_AGENT_JS], capture_output=True, text=True, timeout=60, env={
            "PATH": os.environ.get("PATH", ""), "HOME": str(tmp_path), "ANTHROPIC_AUTH_TOKEN": "tok",
            "ANTHROPIC_MODEL": "m", "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{srv.server_address[1]}"})
    finally:
        srv.shutdown()
        srv.server_close()
    ev = fd._mt_lines(p.stdout)
    assert [e["ev"] for e in ev] == ["turn", "turn", "stop", "done"] and len(seen) == 3
    assert ev[-1]["turns"] == 2 and ev[-1]["error"] is None and ev[2]["reason"].startswith("enough work for this session: x")


def test_minimum_session_time_never_passes_the_stop_mark_of_a_short_offer(monkeypatch, tmp_path):
    assert fd.mt_min_sec(1200) == 0                                        # mặc định trong code: tắt
    monkeypatch.setenv("FLOP_DIRECT_MT_MAX_SEC", "1200")
    monkeypatch.setenv("FLOP_DIRECT_MT_MIN_SEC", "900")
    assert fd.mt_min_sec(1200) == fd.mt_min_sec() == 900 and fd.mt_min_sec(570) == 570
    fd.mt_prepare(str(tmp_path), "/work", "mt-1", ["q"], 256, 570)
    assert json.loads((tmp_path / "home" / "mt-1" / "mt.json").read_text())["min_sec"] == 570


def test_multiturn_launch_passes_the_rpc_timeout_as_a_global_option(monkeypatch):
    def cmd():
        return fd.mt_command(["flop"], "ks", "testnet", {"miner": MINER, "endpoint": "https://m", "model": "x"},
                             "1", 64, "http://i", "mt-1")
    c = cmd()
    i = c.index("--rpc-timeout")
    assert c[i + 1] == "60000" and i < c.index("launch")          # tuỳ chọn chung của CLI: đứng trước lệnh con
    monkeypatch.setenv("FLOP_DIRECT_RPC_TIMEOUT_MS", "90000")
    assert "90000" in cmd()


def test_multiturn_session_limit_is_3000s_and_fits_the_run_and_the_job(monkeypatch):
    import re
    assert fd.mt_session_timeout(60) == 3000
    monkeypatch.setenv("FLOP_DIRECT_MT_SESSION_SEC", "700")       # thấp hơn mức cần để đóng kênh: giữ mức cần
    monkeypatch.setenv("FLOP_DIRECT_MT_MAX_SEC", "1200")
    assert fd.mt_session_timeout(60) == 1200 + 900 + 600 + 60      # lượt đầu 750 = 300 + 30 + 240 + 90 chờ block + 90 xin lại offer
    monkeypatch.setenv("FLOP_DIRECT_MT_SESSION_SEC", "9999")
    assert fd.mt_session_timeout(60) == 3000
    monkeypatch.setattr(ac, "_RUN_STARTED", 0.0)
    monkeypatch.delenv("FLOP_DIRECT_RUN_BUDGET_SEC", raising=False)
    assert ac.direct_deadline() - (3000 + fd.IMPORT_RESERVE_SEC + 30) >= 600     # còn >= 10 phút đầu lượt để mở phiên
    here = os.path.dirname(os.path.abspath(fd.__file__))
    with open(os.path.join(here, ".github", "workflows", "agent_cron.yml"), encoding="utf-8") as f:
        yml = f.read()
    mins = int(re.search(r"^    timeout-minutes: (\d+)", yml, re.M).group(1))
    dflt = lambda k: re.search(rf"{k}: .*\|\| '(\d+)'", yml).group(1)
    monkeypatch.setenv("FLOP_DIRECT_RUN_BUDGET_SEC", dflt("FLOP_DIRECT_RUN_BUDGET_SEC"))
    monkeypatch.setenv("FLOP_DIRECT_LONG_GROUP_SEC", dflt("FLOP_DIRECT_LONG_GROUP_SEC"))
    assert ac.direct_deadline() == 5600.0 and fd.long_group_sec() == 5200
    assert ac.direct_deadline() - (4400 + fd.IMPORT_RESERVE_SEC + 30 + 60) >= 13 * 60   # canh chỗ 13 phút thì phiên thu lại, vẫn còn 4400 s
    assert mins * 60 - ac.direct_deadline() >= 300


# --- chờ block chốt mới thay vì bỏ phiên (22/12) ---------------------------------------------------------------

def _lag(s):
    return f"block finalized của RPC lệch {s}s so với giờ máy (SDK chỉ ký khi <= 16s)"


def test_step_waits_for_a_fresh_finalized_head_before_opening(monkeypatch):
    naps, logs = [], []
    monkeypatch.setattr(fd, "_sleep", naps.append)
    answers = [_lag(26), _lag(21), ""]
    cli = CLI()
    r = step({}, cli, rpc_ready_fn=lambda: answers.pop(0), log=logs.append)
    assert r["outcome"] == "opened" and naps == [fd.RPC_LAG_POLL_SEC] * 2
    assert any("đầu tiên lệch 26s, sau 10s đủ mới" in x for x in logs)
    naps.clear()                                                   # trễ mãi: chờ tối đa 90 s rồi nghỉ chung như cũ
    st, cli = {}, CLI()
    r = step(st, cli, rpc_ready_fn=lambda: _lag(22))
    assert r["outcome"] == "rpc_down" and cli.sessions() == [] and sum(naps) == 90
    assert st[fd.KEY]["wait_until"] == NOW + fd.RPC_LAG_BACKOFF_SEC


def test_rpc_wait_gives_up_at_once_when_waiting_cannot_help(monkeypatch):
    naps = []
    monkeypatch.setattr(fd, "_sleep", naps.append)
    for why in (_lag(3000), "không đọc được block finalized từ RPC (Timeout)", _lag(-40)):
        assert fd.wait_rpc_fresh(lambda w=why: w, 90, clock=lambda: 0) == why
    assert fd.wait_rpc_fresh(lambda: _lag(20), -5, clock=lambda: 0) == _lag(20)       # lượt không còn thời gian để chờ
    monkeypatch.setenv("FLOP_DIRECT_RPC_LAG_WAIT_SEC", "0")
    assert step({}, CLI(), rpc_ready_fn=lambda: _lag(20))["outcome"] == "rpc_down"
    assert naps == []


_FAKE_SUBMITTER = """export async function assertFinalizedHeadFresh(api, head, nowMs, eraPeriod) {
  if (head > 16) throw new Error(`the RPC node's finalized head is ${head} s old (limit 16 s`);
}
export async function signMortal(api, tx, eraPeriod) {
    const head = await api.rpc.chain.getFinalizedHead();
    await assertFinalizedHeadFresh(api, head, Date.now(), eraPeriod);
    const finalized = head;
    return finalized;
}
"""


@pytest.mark.parametrize("wait_ms,want", [(90000, {"heals": [5, 3], "stuck": ["ERR", 1], "down": ["ERR", 1], "expiring": ["ERR", 1], "lasting": [5, 2],
                                                  "fresh_expiring": [5, 1]}),
                                          (0, {"heals": ["ERR", 1], "stuck": ["ERR", 1], "down": ["ERR", 1], "expiring": ["ERR", 1], "lasting": ["ERR", 1],
                                               "fresh_expiring": [5, 1]})])
def test_sdk_hook_waits_for_a_fresh_head_before_signing(tmp_path, wait_ms, want):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text(_FAKE_SUBMITTER, encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
const real = setTimeout;
globalThis.setTimeout = (f, ms, ...a) => real(f, ms === 3000 ? 1 : ms, ...a);
const out = {};
for (const [k, heads] of Object.entries({ heals: [28, 21.5, 5], stuck: [3000, 5], down: [null, 5],
    expiring: [28, 5], lasting: [28, 5], fresh_expiring: [5] })) {
  let n = 0, r;
  const api = { rpc: { chain: { getFinalizedHead: async () => {
    const h = heads[n++]; if (h === null) throw new Error("WebSocket is not connected"); return h; } } } };
  // Offer miner: hết hạn ở block 105 / 500, chain đang ở 100. Không phải chờ thì không xét (SDK đã tự kiểm hạn).
  api.rpc.chain.getHeader = async () => ({ number: { toString: () => "100" } });
  const expiry = k.endsWith("expiring") ? 105 : k === "lasting" ? 500 : null;
  const tx = { method: { args: [{ toJSON: () => (expiry ? { miner: "5x", expiry } : "0x00") }, { toJSON: () => 1 }] } };
  try { r = await signMortal(api, tx, 64n); } catch (e) { r = /finalized head is|not connected/.test(e.message) ? "ERR" : e.message; }
  out[k] = [r, n];
}
console.log(JSON.stringify(out));
""", encoding="utf-8")
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={
        "PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
        "FLOP_FRESH_HEAD_WAIT_MS": str(wait_ms), "FLOP_SIGN_SLOT_MS": "10"})      # các ca nối nhau không chờ lượt ký
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout) == want
    assert ("[fresh-head] bật trong" in p.stderr) == bool(wait_ms)


def test_sdk_hook_checks_the_miners_room_at_the_best_block_before_signing(tmp_path):
    """22/12 20:03Z: 5CyBfeAD kín chỗ giữa lúc SDK kiểm (block chốt) và lúc ký -> giao dịch mở hỏng, mất 1,17 FLOP phí."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text(_FAKE_SUBMITTER, encoding="utf-8")
    (tmp_path / "capacity-reservation.js").write_text(
        "export async function readMinerCapacity(api, miner, blockHash, proposedLapsesAt) { return api.room(miner, blockHash); }\n",
        encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
if (!process.env.NO_READER) await import("./capacity-reservation.js");
const full = { fits: false, reason: "fully_reserved", block: 9n }, out = {};
const offer = { method: { args: [{ toJSON: () => ({ miner: "5Miner", expiry: 500 }) }, { toJSON: () => 1 }] } };
const topUp = { method: { args: [{ toJSON: () => "0x00" }, { toJSON: () => 1 }] } };
for (const [k, tx, room] of [["fits", offer, async () => ({ fits: true })], ["full", offer, async () => full],
    ["old_runtime", offer, async () => undefined], ["rpc_error", offer, async () => { throw new Error("WebSocket is not connected"); }],
    ["hangs", offer, () => new Promise(() => {})],
    ["second_try", offer, async () => { if (!globalThis.again) { globalThis.again = 1; throw new Error("slow"); } return { fits: true }; }],
    ["second_full", offer, async () => { if (globalThis.again < 2) { globalThis.again = 2; throw new Error("slow"); } return full; }], ["top_up", topUp, async () => full]]) {
  const asked = [];
  const api = { room: (m, h) => { asked.push([m, h]); return room(); },
    rpc: { chain: { getFinalizedHead: async () => 5, getHeader: async () => ({ number: 1 }), getBlockHash: async () => "best" } } };
  let r;
  try { r = await signMortal(api, tx, 64n); } catch (e) { r = e.message; }
  out[k] = [r, asked];
}
console.log(JSON.stringify(out));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_SIGN_SLOT_MS": "10", "FLOP_ROOM_CHECK_MS": "200"}

    def go(**more):
        p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={**env, **more})
        assert p.returncode == 0, p.stderr
        return json.loads(p.stdout), p.stderr
    out, err = go()
    asked = [["5Miner", "best"]]
    why = "miner capacity is fully_reserved at the best block; not signing"
    blind = "miner capacity is unreadable at the best block; not signing"     # 31/12 10:04Z: ký mù, miner đã kín, mất 1,37 FLOP
    assert out == {"fits": [5, asked], "full": [why, asked], "old_runtime": [5, asked], "rpc_error": [blind, asked * 2],
                   "hangs": [blind, asked * 2], "second_try": [5, asked * 2], "second_full": [why, asked * 2], "top_up": [5, []]}
    assert all(any(x in w for x in fd.CHAIN_FULL_ERRORS) for w in (why, blind))
    assert "[fresh-head] kiểm chỗ trống bật trong" in err and "không ký, không mất phí" in err and "quá 200 ms" in err
    out, err = go(NO_READER="1")                                    # mã SDK đổi: ký như cũ, có báo trong log
    assert out["full"] == [5, []] and "không kiểm được chỗ trống" in err


@pytest.mark.parametrize("why,free", [
    ("Transaction outcome unconfirmed (Invalid, 0xab); reconcile finalized state before retrying the original intent", True),
    ("Transaction outcome unconfirmed (Timeout, 0xab); reconcile finalized state before retrying the original intent", True),
    ("computeChannel.OfferExpired: The standing offer expired against the finalized head.", False)])
def test_an_open_the_chain_dropped_is_not_the_miners_fault(monkeypatch, why, free):
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "0")
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st, blamed, fails = {}, [], []
    monkeypatch.setattr(fd, "breaker_fail", lambda *a: fails.append(a))
    r = step(st, LaunchCLI(turns=0, error=_TURN1 % why, note="never opened"), offers=[offer(min_escrow=5 * 10 ** 17)],
             prompts=["Q?"], log=blamed.append)
    s = mst(st)
    assert r["opened"] == 0 and st[fd.KEY]["pending"] == [] and st[fd.KEY]["day"]["escrow"] == 0 and fails == []
    assert not s.get("fail_streak") and not s.get("own_fail") and s["wait_until"] == NOW + 180
    assert any("không mất phí" in x for x in blamed) is free


def test_sdk_hook_shortens_opens_and_refuses_used_or_expiring_offers(tmp_path):
    """24/12 15:57Z: giao dịch mở kênh chờ 42 block, offer đã bị ví khác dùng -> OfferNonceUsed, mất 1,27 FLOP phí."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text("""export async function assertFinalizedHeadFresh() {}
export async function signMortal(api, tx, checkpoint, eraPeriod = 64n) {
    const head = await api.rpc.chain.getFinalizedHead();
    await assertFinalizedHeadFresh(api, head, Date.now(), eraPeriod);
    const finalized = 100n;
    const eraBirth = checkpoint?.height ?? finalized;
    return Number(eraPeriod);
}
""", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
const out = {};
const go = async (k, method, expiry, used, checkpoint, period) => {
  const o = { miner: "5Miner", nonce: "7", expiry }, asked = [];
  const tx = { method: { method, args: [expiry ? { ...o, toJSON: () => o } : { toJSON: () => "0x00" }, { toJSON: () => 1 }] } };
  const api = { rpc: { chain: { getFinalizedHead: async () => "fin", getHeader: async () => ({ number: 100 }), getBlockHash: async () => "best" } },
    at: async (h) => ({ query: { computeChannel: { usedOfferNonces: async (m, n) => { asked.push([h, m, n]); return used(); } } } }) };
  try { out[k] = [await signMortal(api, tx, checkpoint, period), asked.length]; } catch (e) { out[k] = [e.message, asked.length]; }
  if (k === "open" && String(asked) !== "best,5Miner,7") out[k] = asked;
};
const free = async () => ({ isSome: false }), OPEN = "openChannelWithProfiledOffer";
await go("open", OPEN, 132, free);
await go("used", OPEN, 200, async () => ({ isSome: true }));
await go("expiring", OPEN, 131, free);
await go("rpc_error", OPEN, 200, async () => { throw new Error("WebSocket is not connected"); });
await go("hangs", OPEN, 200, () => new Promise(() => {}));
await go("top_up", "topUpEscrow", null, free);
await go("wallet_quote", OPEN, 200, free, { height: 90n });
await go("already_short", OPEN, 200, free, undefined, 32n);
console.log(JSON.stringify(out));
""", encoding="utf-8")
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={
        "PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
        "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_SIGN_SLOT_MS": "10", "FLOP_ROOM_CHECK_MS": "200"})
    assert p.returncode == 0, p.stderr
    used, dying = "the miner offer was already taken; not signing", "the miner offer is about to expire; not signing"
    assert json.loads(p.stdout) == {"open": [32, 1], "used": [used, 1], "expiring": [dying, 1], "rpc_error": [32, 1], "hangs": [32, 1],
                                    "top_up": [64, 0], "wallet_quote": [64, 1], "already_short": [32, 1]}
    assert "[open-era] bật trong" in p.stderr and "không xem được offer đã bị dùng chưa" in p.stderr
    soft = [x[0] for x in fd.PRE_OPEN_SOFT]
    assert all(any(x in why for x in soft) for why in (used, dying))


def test_sdk_hook_opens_live_16_blocks_only_when_the_sdk_can_reconcile_them(tmp_path):
    """27/12: 5FYxaLeE hai lần OfferNonceUsed, mất 2,53 FLOP phí. Hạn 16 block vào chain trước nên ví khác khó chen."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text("""export async function assertFinalizedHeadFresh() {}
export async function signMortal(api, tx, checkpoint, eraPeriod = 64n) {
    const head = await api.rpc.chain.getFinalizedHead();
    await assertFinalizedHeadFresh(api, head, Date.now(), eraPeriod);
    const finalized = 100n;
    const best = api.best;
    const eraBirth = checkpoint?.height ?? finalized;
    return Number(eraPeriod);
}
""", encoding="utf-8")
    (tmp_path / "wallet-accounting.js").write_text(
        'export const ledger = (entry) => !["32", "64"].includes(entry.eraPeriod);\n', encoding="utf-8")
    (tmp_path / "wallet-reconciliation.js").write_text(
        "export const proof = (period) => ![32n, 64n].includes(period);\n", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
const go = async (best, expiry, method = "openChannelWithProfiledOffer") => {
  const o = { miner: "5Miner", nonce: "7", expiry };
  const api = { best, rpc: { chain: { getFinalizedHead: async () => "fin", getHeader: async () => ({ number: 100 }), getBlockHash: async () => "best" } },
    at: async () => ({ query: { computeChannel: { usedOfferNonces: async () => ({ isSome: false }) } } }) };
  try { return await signMortal(api, { method: { method, args: [{ ...o, toJSON: () => o }] } }); } catch (e) { return e.message; }
};
const out = [await go(102n, 200)];
const { ledger } = await import("./wallet-accounting.js");
out.push(await go(102n, 200));
const { proof } = await import("./wallet-reconciliation.js");
out.push(await go(102n, 200), await go(105n, 200), await go(106n, 200), await go(undefined, 200), await go(102n, 116), await go(102n, 115), await go(102n, 200, "topUpEscrow"));
out.push(["16", "32", "64", "8"].map((p) => ledger({ eraPeriod: p })), [16n, 32n, 64n, 8n].map((p) => proof(p)));
console.log(JSON.stringify(out));
""", encoding="utf-8")
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={
        "PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
        "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_SIGN_SLOT_MS": "10", "FLOP_ROOM_CHECK_MS": "200"})
    assert p.returncode == 0, p.stderr
    dying, known = "the miner offer is about to expire; not signing", [False, False, False, True]
    assert json.loads(p.stdout) == [32, 32, 16, 16, 32, 32, 16, dying, 64, known, known], p.stderr
    assert "chỉ có hiệu lực 16 block" in p.stderr


def test_sdk_hook_reads_the_pending_pool_before_signing(tmp_path):
    """25/12 08:05Z: ví khác dùng cùng offer trước 1 block; giao dịch của họ nằm trong hàng chờ mà bot không nhìn."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text("""export async function assertFinalizedHeadFresh() {}
export async function signMortal(api, tx, checkpoint, eraPeriod = 64n) {
    const head = await api.rpc.chain.getFinalizedHead();
    await assertFinalizedHeadFresh(api, head, Date.now(), eraPeriod);
    const finalized = 100n;
    const eraBirth = checkpoint?.height ?? finalized;
    return Number(eraPeriod);
}
""", encoding="utf-8")
    (tmp_path / "capacity-reservation.js").write_text("""export async function readMinerCapacity(api) { return api.room; }
""", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
await import("./capacity-reservation.js");
const out = {}, A = "aa".repeat(32), B = "bb".repeat(32), HEAD = { W: "2a0c", P: "2a0d", X: "2a01" };
const id = (h) => ({ toU8a: () => Buffer.from(h, "hex") });
const px = (call, miner, nonce) => "0x99" + HEAD[call] + miner + nonce;          // giao dịch giả: đầu + mã lệnh + miner + nonce
const registry = { createType: (_t, x) => { if (x.endsWith("zz")) throw new Error("mã hoá lạ"); return { method: { args: [{ miner: id(x.slice(8, 72)), nonce: x.slice(72) }] } }; } };
const go = async (k, pool, room, method = "openChannelWithProfiledOffer") => {
  const o = { miner: "5Miner", nonce: "07", expiry: 500 }; let asked = 0;
  const arg = method.startsWith("open") ? { ...o, miner: id(A), toJSON: () => o } : { toJSON: () => "0x00" };
  const api = { room, registry, tx: { computeChannel: { openChannelWithOffer: { callIndex: [0x2a, 0x0c] }, openChannelWithProfiledOffer: { callIndex: [0x2a, 0x0d] } } },
    rpc: { author: { pendingExtrinsics: { raw: async () => { asked++; return typeof pool === "function" ? pool() : pool; } } },
      chain: { getFinalizedHead: async () => "fin", getHeader: async () => ({ number: 100 }), getBlockHash: async () => "best" } },
    at: async () => ({ query: { computeChannel: { usedOfferNonces: async () => ({ isSome: false }) } } }) };
  try { out[k] = [await signMortal(api, { method: { method, args: [arg] } }, undefined), asked]; } catch (e) { out[k] = [e.message, asked]; }
};
const room = (slots) => ({ fits: true, free: 10n * BigInt(slots) + 9n, rate: 10n, block: 9n });
const noise = [px("P", B, "07"), px("X", A, "07"), "0x1234"];                     // miner khác, lệnh khác, giao dịch lạ
await go("clear", noise, room(1));
await go("same_offer", [...noise, px("P", A, "07")], room(9));
await go("same_offer_old_call", [px("W", A, "07")], room(9));
await go("room_left", [px("P", A, "01"), px("P", A, "02")], room(3));
await go("one_offer_twice", [px("P", A, "01"), px("P", A, "01")], room(2));
await go("queue_fills_it", [px("P", A, "01"), px("W", A, "02")], room(2));
await go("no_capacity_data", [px("P", A, "01"), px("P", A, "02")], undefined);
await go("rpc_error", () => { throw new Error("Method not found"); }, room(1));
await go("hangs", () => new Promise(() => {}), room(1));
await go("bad_entry", [px("P", A, "zz")], room(1));
await go("top_up", [px("P", A, "07")], room(1), "topUpEscrow");
console.log(JSON.stringify(out));
""", encoding="utf-8")
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={
        "PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
        "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_SIGN_SLOT_MS": "10", "FLOP_ROOM_CHECK_MS": "200"})
    assert p.returncode == 0, p.stderr
    used, full = "the miner offer was already taken; not signing", "miner capacity is taken by pending opens at the best block; not signing"
    assert json.loads(p.stdout) == {"clear": [32, 1], "same_offer": [used, 1], "same_offer_old_call": [used, 1], "room_left": [32, 1],
                                    "one_offer_twice": [32, 1], "queue_fills_it": [full, 1], "no_capacity_data": [32, 1],
                                    "rpc_error": [32, 1], "hangs": [32, 1], "bad_entry": [32, 1], "top_up": [64, 0]}, p.stderr
    assert "không xem được hàng chờ (Method not found) — ký như cũ" in p.stderr and "miner còn 2 chỗ mà 2 ví đang chờ" in p.stderr
    assert any(x in full for x in fd.CHAIN_FULL_ERRORS)


@pytest.mark.parametrize("why", ["the miner offer was already taken; not signing", "the miner offer is about to expire; not signing"])
def test_an_open_refused_before_signing_costs_nothing_and_does_not_blame_the_miner(monkeypatch, why):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st, logs = {}, []
    r = step(st, LaunchCLI(turns=0, error=_TURN1 % why, note="never opened"), offers=[offer(min_escrow=5 * 10 ** 17)],
             prompts=["Q?"], log=logs.append)
    s = mst(st)
    assert r["opened"] == 0 and st[fd.KEY]["pending"] == [] and st[fd.KEY]["day"]["escrow"] == 0
    assert not s.get("fail_streak") and not s.get("own_fail") and s["wait_until"] == NOW + 60
    assert any("chưa ký, không mất phí" in x for x in logs), logs


_TURN1 = 'turn 1: HTTP 422 {"error":{"type":"api_error","message":"FLOP turn failed: %s","code":"turn_failed"}}'


@pytest.mark.parametrize("why,chain_full,common_wait", [
    ("miner capacity is fully_reserved at the best block; not signing", True, False),
    ("miner capacity is taken by pending opens at the best block; not signing", True, False),
    ("computeChannel.MinerCapacityFullyReserved: the miner's live capacity reservations leave no room", True, False),
    ("computeChannel.OfferNonceUsed: This miner-scoped offer nonce was already accepted.", False, False),
    ("the RPC node's finalized head is 32.076 s old (limit 16 s, a quarter of the 64-block spend era)", False, False)])
def test_a_channel_that_never_opened_is_not_counted_as_a_session(monkeypatch, why, chain_full, common_wait):
    """SDK ghi kênh vào journal trước khi ký; bị từ chối thì ghi "never opened". Trước đây agent coi là phiên 0 lượt đã mở."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st, logs = {}, []
    cli = LaunchCLI(turns=0, error=_TURN1 % why, note="never opened")
    r = step(st, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
    s, g = mst(st), st[fd.KEY]
    assert len(cli.sessions()) == 1 and r["opened"] == 0 and g["pending"] == []
    assert g["day"]["escrow"] == 0                                              # trả lại phần đã giữ trong trần ngày
    assert not s.get("fail_streak") and not s.get("own_hist") and not s.get("own_fail") and not s.get("empty_streak")
    assert (fd.chain_cap_block(s, NOW + 60) == "chain_full") is chain_full
    assert (int(g.get("wait_until") or 0) > NOW) is common_wait
    if chain_full:
        assert s["wait_why"] == fd.BUSY_WHY and any("vừa kín chỗ trên chain" in x for x in logs)
        assert any("mất phí" in x and "không mất phí" not in x for x in logs) is ("MinerCapacity" in why)


_FULL = "miner capacity is fully_reserved at the best block; not signing"
_STALE = "the RPC node's finalized head is 32.076 s old (limit 16 s)"


def _refused(why):
    return 1, "", json.dumps({"ok": False, "message": _TURN1 % why})


def test_a_stale_rpc_does_not_burn_through_every_miner(monkeypatch, three_miners):
    """Phiên không ký được vì RPC trễ không chiếm suất: kiểm lại RPC một lần, trễ tiếp thì dừng cả lượt."""
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    checks, st = [], {}
    cli = MultiCLI(by_miner={x: _refused(_STALE) for x in (MINER, M2, M3)})
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), rpc_ready_fn=lambda: checks.append(1) or "")
    assert len(cli.sessions()) == 2 and len(checks) == 2 and r["outcome"] == "rpc_down"
    assert st[fd.KEY]["wait_until"] == NOW + fd.RPC_BACKOFF_SEC
    first = cli.miners()[0]
    st, cli = {}, MultiCLI(by_miner={first: _refused(_STALE)})                  # trễ thoáng qua: miner kế tiếp vẫn mở
    r = step(st, cli, offers_fn=_offers_for(MINER, M2, M3), rpc_ready_fn=lambda: "")
    assert r["opened"] == 1 and int(st[fd.KEY].get("wait_until") or 0) <= NOW


@pytest.mark.parametrize("why,opened", [(_FULL, 2), ("computeChannel.MinerCapacityFullyReserved: no room", 1)])
def test_an_unsigned_open_gives_its_deposit_and_fee_back_once(monkeypatch, three_miners, why, opened):
    """Ví vừa đủ 2 phiên cọc 1 + phí 1. Không ký: phiên thay thế dùng lại được cả cọc lẫn phí; hỏng trên chain: phí đã mất."""
    for k, v in {"MAX_FLOP": "1", "MAX_PER_RUN": "2", "PARALLEL": "2", "FEE_RESERVE": "0", "FEE_PER_SESSION": "1"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)
    gate, bal = threading.Event(), [Decimal("4.1")]

    class Par(MultiCLI):
        def __call__(self, cmd, env, timeout):
            if "session" not in cmd:
                return super().__call__(cmd, env, timeout)
            nth = len(self.sessions())
            res = super().__call__(cmd, env, timeout)
            if nth == 0:                                    # phiên đầu mở được, chạy tới khi phiên thay thế đã xong / bị bỏ
                bal[0] -= 2
                gate.wait(3)
            elif nth == 1:
                if "computeChannel" in why:
                    bal[0] -= 1
                return _refused(why)
            else:
                gate.set()
            return res
    cli, st = Par(), {}
    r = step(st, cli, balance_fn=lambda a: bal[0], offers_fn=_offers_for(MINER, M2, M3))
    assert r["opened"] == opened, r


_UNCONFIRMED = 'turn 1: HTTP 422 {"error":{"message":"FLOP turn failed: Transaction outcome unconfirmed (Timeout, 0x21)"}}'


@pytest.mark.parametrize("old_record", [False, True])
def test_an_unconfirmed_open_is_not_a_session_and_leaves_once_the_chain_has_no_channel(monkeypatch, old_record):
    """24/12: chain nghẽn, giao dịch mở không vào block: kênh ma ghi "xong", tính miner nuốt cọc, chiếm chỗ chờ 48 giờ."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st, logs = {}, []
    step(st, LaunchCLI(state="opening", turns=0, error=_UNCONFIRMED), offers=[offer(min_escrow=5 * 10 ** 17)],
         prompts=["Q?"], log=logs.append)
    s, g = mst(st), st[fd.KEY]
    p = g["pending"][0]
    assert p["error"] == fd.OPEN_UNCONFIRMED_ERR and p["no_blame"] and "own_ok" not in s
    assert not s.get("empty_streak") and not s.get("own_hist") and not s.get("own_fail")
    assert any("chưa mở được" in x for x in logs) and not any("xong, kênh" in x or "KHÔNG có câu trả lời" in x for x in logs)
    if old_record:
        g["pending"] = [{k: v for k, v in p.items() if k not in ("error", "no_blame")} | {"empty": True}]
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "off")
    cli = RecoverCLI(recover={CH: {"state": "none", "action": "none"}})
    step(st, cli, explorer={}, now=NOW + fd.RECOVER_AFTER_SEC + 60)
    g = st[fd.KEY]
    assert len(cli.recover_calls) == 1 and g["stats"]["never_opened"] == 1
    assert not any(x.get("error") for x in g["pending"]) and fd._short(CH) in g["done"]


def test_the_channels_checked_longest_ago_go_first_so_every_channel_gets_its_turn():
    """24/12: 38 kênh chờ, mỗi lượt hỏi 8 theo thứ tự cố định: các kênh cuối danh sách không bao giờ được hỏi chain."""
    ids = ["0x" + f"{i:02x}" * 32 for i in range(1, 21)]
    st = {fd.KEY: {"pending": [{"channel": c, "ts": NOW - 7200, "network": "testnet", "miner": M2, "error": "x", "rec_at": NOW - 3600}
                               for c in ids]}}
    asked = []
    for k in range(3):
        cli = RecoverCLI(recover={c: {"state": "open", "action": "timeout"} for c in ids})
        step(st, cli, explorer={}, now=NOW + k * 660)
        asked += cli.recover_calls[0]["env"]["FLOP_RECOVER_CHANNELS"].split(",")
    assert set(ids) <= set(asked), len(set(asked) & set(ids))


def test_an_unconfirmed_open_that_did_reach_the_chain_stays_tracked(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    st = {}
    step(st, LaunchCLI(state="opening", turns=0, error=_UNCONFIRMED), offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    step(st, RecoverCLI(recover={CH: {"state": "open", "action": "wait"}}), explorer={}, now=NOW + fd.RECOVER_AFTER_SEC + 60)
    assert CH in [p["channel"] for p in st[fd.KEY]["pending"]] and "never_opened" not in (st[fd.KEY].get("stats") or {})


def test_only_the_never_opened_channel_is_dropped():
    ghost, real = {"channel": CH, "state": "closed", "note": "never opened"}, {"channel": CH2, "state": "closed"}
    done = '{"mt":1,"ev":"done","turns":2,"error":null}'
    rc, so, _ = fd.mt_result(0, done, "", [ghost, real])
    assert rc == 0 and json.loads(so)["channel"] == CH2 and json.loads(so)["extra_channels"] == []
    rc, so, _ = fd.mt_result(0, done, "", [{**real, "note": "other"}])
    assert rc == 0 and json.loads(so)["channel"] == CH2


_FAKE_LONG_SESSION = """export class LongSession {
    async settleAllowed(live) {
        const gn = live.session.aggregateGn();
        for (let attempt = 0; attempt <= this.cfg.turnTimeoutSeconds; attempt++) {
            const { block, channel } = await this.rt.channel(live.channelId);
            if (block > channel.openedAt + channel.maxDuration)
                return false;
            const cap = channel.snapshotCap;
            if (gn > 0n && (cap <= 0n || gn > cap * channel.maxDuration))
                return false;
            const elapsed = block - channel.authoredOpenedAt;
            if (gn <= cap * min(elapsed, channel.maxDuration))
                return true;
            await this.rt.pause();
        }
        return false;
    }
}
const min = (a, b) => (a < b ? a : b);
"""


@pytest.mark.parametrize("ahead_ms,drops,want", [
    (None, 0, [False, 61]), (600_000, 0, [True, 178]), (-300_000, 0, [False, 61]),
    (600_000, 3, [True, 178]), (-300_000, 3, ["WebSocket is not connected", 20]),
    ("grace", 0, [True, 178])])
def test_sdk_hook_waits_for_the_settlement_allowance(tmp_path, ahead_ms, drops, want):
    """22/12: 8 lượt xong trong 151 s; chain chỉ cho quyết toán sau ~30 phút mà SDK bỏ kênh sau 10 phút."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text(_FAKE_LONG_SESSION, encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
let b = 100n + BigInt(process.env.START ?? 0);
const channel = { openedAt: 100n, authoredOpenedAt: 100n, maxDuration: 240n, snapshotCap: 150n };
const s = new LongSession();
s.cfg = { turnTimeoutSeconds: 60 };
let drops = Number(process.env.DROPS);                    // RPC đứt vài lần giữa lúc chờ: không được mất kênh
s.rt = { channel: async () => { if (b === 120n && drops-- > 0) throw new Error("WebSocket is not connected"); return { block: b, channel }; },
         pause: async () => { b += 1n; } };
const ok = await s.settleAllowed({ session: { aggregateGn: () => 26700n } }).catch((e) => e.message);
console.log(JSON.stringify([ok, Number(b - 100n)]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}", "FLOP_TURN_TIMEOUT_MS": "300000",
           "FLOP_SETTLE_POLL_MS": "1", "DROPS": str(drops)}
    if ahead_ms == "grace":           # hết giờ chờ khi còn thiếu ít block (< 4 phút): chờ nốt thay vì bỏ kênh
        env["FLOP_SETTLE_UNTIL_MS"] = str(int(time.time() * 1000) - 1000)
        env["START"] = "150"
    elif ahead_ms is not None:
        env["FLOP_SETTLE_UNTIL_MS"] = str(int(time.time() * 1000) + ahead_ms)
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout) == want
    assert ("[settle-wait] bật trong" in p.stderr) == (ahead_ms is not None)
    assert ("cần kênh mở 178 block" in p.stderr) == (ahead_ms is not None)
    assert ("đủ hạn mức ở block thứ 178" in p.stderr) == (want[0] is True)
    assert ("RPC đọc lại được sau 3 lần lỗi" in p.stderr) == (want[0] is True and drops > 0)


_FAKE_PLAN = _FAKE_LONG_SESSION.replace("    async settleAllowed(live) {", """    async servable(worstGn) {
        const live = this.live;
        if (live && !live.retire) {
            const next = await this.planLive(live, worstGn);
            if (!next.reason) return live;
            live.retire = next.reason;
        }
        return this.buy(worstGn);
    }
    async planLive(live, worstGn) {
        if (live.session.aggregateGn() + worstGn > settleableAllowance(await this.liveSnapshot(live))) {
            return { reason: "calibrated allowance cannot settle another worst-case turn" };
        }
        return { amount: 0n };
    }
    async settleAllowed(live) {""", 1) + "const settleableAllowance = (c) => c.snapshotCap * c.maxDuration;\n"


@pytest.mark.parametrize("on,cap,dur,worst,want", [
    (True, 1000, 3600, 45000, "ok"), (True, 105, 3600, 45000, "another turn could not settle before the session ends"),
    (True, 130, 1590, 45000, "another turn could not settle before the session ends"),     # vừa hạn kênh, không chừa chỗ để chốt
    (True, 170, 1590, 101000, "calibrated allowance cannot settle another worst-case turn"),
    (False, 105, 3600, 45000, "ok"), (False, 130, 1590, 45000, "buy")])
def test_sdk_hook_stops_taking_turns_that_cannot_settle_in_time(tmp_path, on, cap, dur, worst, want):
    """22/12: offer 3600 block nhưng phiên chỉ chờ được ~2400 s; và hết hạn mức thì SDK mở kênh thứ hai."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text(_FAKE_PLAN, encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
const [cap, maxDuration] = process.env.CH.split(",").map(BigInt);
const channel = { authoredOpenedAt: 100n, maxDuration, snapshotCap: cap, currentCap: cap };
const s = new LongSession();
// đã mở 700 block, 5 lượt x 34 000 Gn; phiên còn chờ được 1700 giây nữa = ~944 block thật (1,8 s/block), không phải 1700
s.live = { channelId: "0x", session: { turnsVerified: () => 5, aggregateGn: () => 170000n } };
s.rt = { blockMs: 1000n, channel: async () => ({ block: 800n, channel }) };
s.liveSnapshot = async () => channel;
s.buy = async () => { throw new Error("buy"); };
const r = await s.servable(BigInt(process.env.WORST)).then(() => "ok", (e) => e.message);
console.log(JSON.stringify([r, s.live.retire ?? null]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_TURN_TIMEOUT_MS": "300000", "CH": f"{cap},{dur}", "WORST": str(worst)}
    if on:
        env["FLOP_SETTLE_UNTIL_MS"] = str(int(time.time() * 1000) + 1_730_000)
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    msg, retire = json.loads(p.stdout)
    assert msg == (f"enough work for this session: {want}" if on and want != "ok" else want)
    assert (retire is None) == (msg != "buy")                       # kênh còn nguyên để CLI đóng bình thường
    assert ("[settle-wait] giới hạn việc bật trong" in p.stderr) == on


_FAKE_TURN = _FAKE_LONG_SESSION.replace("    async settleAllowed(live) {", """    async runTurn(worstGn) {
        const live = await this.servable(worstGn);
        const { channel } = await this.rt.channel(live.channelId);
        return [live.channelId, channel.state];
    }
    async servable() {
        await this.rt.finalizedBlock();
        await this.rt.assertMinerAdmitted();
        return this.live;
    }
    async settleAllowed(live) {""", 1)


@pytest.mark.parametrize("on,want", [
    (True, [["0x", "Open"], ["0x", "Open"], "miner registration is not active at finality", 1, True, 1000, False, 1]),
    (False, ["WebSocket is not connected", "WebSocket is not connected",
             "miner registration is not active at finality", 1, False, 0, False, 1])])
def test_sdk_hook_rereads_the_chain_in_a_turn_and_waits_for_a_lapsed_allowance(tmp_path, on, want):
    """22/12: phiên dài hơn nên RPC hay đứt giữa lượt (đã mất kênh ở lượt 3), và chứng nhận công suất có thể hết hạn lúc chờ."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text(_FAKE_TURN, encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
const real = setTimeout;
globalThis.setTimeout = (f, ms, ...a) => real(f, ms >= 60000 ? ms : 1, ...a);
const channel = { state: "Open", openedAt: 100n, authoredOpenedAt: 100n, maxDuration: 3600n, snapshotCap: 200n, currentCap: 200n };
const make = (cut, admitted = true) => {
  const n = { channel: 0, finalizedBlock: 0, assertMinerAdmitted: 0 };
  const read = (k, f) => async () => { if (n[k]++ < (cut === k ? 2 : 0)) throw new Error("WebSocket is not connected"); return f(); };
  const s = new LongSession();
  s.live = { channelId: "0x" };
  s.rt = { channel: read("channel", () => ({ block: 900n, channel })), finalizedBlock: read("finalizedBlock", () => 900n),
    assertMinerAdmitted: read("assertMinerAdmitted", () => { if (!admitted) throw new Error("miner registration is not active at finality"); }) };
  return [s, n];
};
const turn = (s) => s.runTurn(1n).catch((e) => e.message);
const out = [await turn(make("finalizedBlock")[0]), await turn(make("channel")[0])];
const [bad, n] = make("", false);                          // lỗi thật thì báo ngay, không thử lại
out.push(await turn(bad), n.assertMinerAdmitted);
// hạn mức trống ở 3 lần đọc đầu rồi được gia hạn
let b = 1000n, reads = 0;
const s = new LongSession();
s.cfg = { turnTimeoutSeconds: 60 };
s.rt = { channel: async () => ({ block: b, channel: { ...channel, snapshotCap: ++reads > 3 ? 200n : 0n, currentCap: reads > 3 ? 200n : null } }),
  pause: async () => { b += 1n; } };
const ok = await s.settleAllowed({ channelId: "0x", session: { aggregateGn: () => 26700n } });
out.push(ok, ok ? Number(b) : 0);
// 31/12: miner tự bỏ chỗ của kênh (mức ghim 0, chứng nhận còn hạn) -> một lần đọc là thôi
let asked = 0;
const d = new LongSession();
d.cfg = { turnTimeoutSeconds: 60 };
d.rt = { channel: async () => (asked++, { block: 1000n, channel: { ...channel, snapshotCap: 0n } }), pause: async () => {} };
out.push(await d.settleAllowed({ channelId: "0x", session: { aggregateGn: () => 26700n } }), asked);
console.log(JSON.stringify(out));
process.exit(0);
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_TURN_TIMEOUT_MS": "300000", "FLOP_SETTLE_POLL_MS": "1"}
    if on:
        env["FLOP_SETTLE_UNTIL_MS"] = str(int(time.time() * 1000) + 600_000)
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout) == want
    assert ("đọc lại RPC trong lượt bật trong" in p.stderr) == on and ("chờ miner gia hạn" in p.stderr) == on
    assert ("miner đã bỏ chỗ của kênh" in p.stderr) == on


@pytest.mark.parametrize("only", [False, True])
def test_sdk_hook_blocks_an_open_without_an_offer(tmp_path, only):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text("""export class LongSession {
    async planPurchase(chosen) {
        const cfg = { maxChannelPlanck: 7n }, block = 100n, rate = 5n, worstGn = 9n, offers = [];
        const listed = [{ offer: { expiry: 90n, maxDuration: 1200n, minEscrow: 3n } }];
        if (chosen) {
            return "offer";
        }
        else {
            if (!this.rt.unconsented)
                throw new Error("runtime has no unconsented open constants to price a bare open");
            return "bare";
        }
    }
}
""", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
const s = new LongSession(); s.rt = { unconsented: {} };
const go = (x) => s.planPurchase(x).catch((e) => e.message);
console.log(JSON.stringify([await go(true), await go(false)]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}"}
    if only:
        env["FLOP_OFFER_ONLY"] = "1"
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    a, b = json.loads(p.stdout)
    assert a == "offer" and (b == "bare") is not only
    if only:                                          # chỉ nghỉ ngắn miner đó, không tính là lỗi
        assert "listed 1, valid 0, rate 5, turn 9, cap 7; expiry in -10, window 1200, minEscrow 3" in b
        assert any(key in b.lower() for key, _, _ in fd.PRE_OPEN_SOFT)


@pytest.mark.parametrize("on,left,replies,now,want", [
    (True, 20, [None, None, 500], 0, [500, 3]),    # miner nhả chỗ ở lần xin thứ ba
    (True, -55, [25, 500], 0, [500, 2]),           # offer trả về cũng sắp hết hạn: xin tiếp
    (True, -55, [31], 0, [31, 1]),                 # vừa đủ hạn theo block thật: nhận, không vứt offer tốt
    (True, -55, [70, 80], 45, [80, 2]),            # block đã trôi 45: 70 chỉ còn 25
    (True, -55, [500], None, [500, 1]),            # không đọc được block: ước theo thời gian đã chờ
    (True, -55, [], 0, ["none", "many"]),          # miner không ký nữa: dừng khi hết giờ
    (True, 474, [None, 500], 0, ["none", 1]),      # offer cũ còn hạn, hỏng vì lý do khác: một lần như SDK
    (False, 20, [None, 500], 0, ["none", 1]),
])
def test_sdk_hook_asks_again_when_the_offer_expired(tmp_path, on, left, replies, now, want):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text("""export class LongSession {
    async planPurchase(listed, block) {
            let requested = [];
            try {
                requested = await this.rt.requestOffer();
            }
            catch { /* the miner has none to give */ }
            return requested[0]?.offer.expiry - block;
    }
}
""", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
const [left, replies, now] = JSON.parse(process.argv[2]);
const block = now === null ? null : 1000n + BigInt(now);
let n = 0;
const s = new LongSession();
s.rt = { finalizedBlock: async () => { if (block === null) throw new Error("rpc"); return block; }, requestOffer: async () => { const r = replies[n++]; if (r === undefined) throw new Error("503"); return r === null ? [] : [{ offer: { expiry: 1000n + BigInt(r) } }]; } };
let got;
try { got = Number(await s.planPurchase([{ offer: { expiry: 1000n + BigInt(left) } }], 1000n)); } catch { got = "none"; }
console.log(JSON.stringify([got, n]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}", "FLOP_OFFER_POLL_MS": "10"}
    if on:
        env["FLOP_OFFER_WAIT_MS"] = "300"
    p = subprocess.run([node, "main.js", json.dumps([left, replies, now])], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    got, n = json.loads(p.stdout)
    assert got == want[0] and (n > 3 if want[1] == "many" else n == want[1])
    assert ("[fresh-offer] bật trong" in p.stderr) is on
    assert ("miner không ký offer mới" in p.stderr) is (want[1] == "many")


def test_first_turn_deadline_covers_the_offer_wait(monkeypatch):
    # Kết nối lại bắt đầu muộn nhất + SDK chờ miner + chờ block chốt + xin lại offer: agent không được bỏ lượt trước SDK.
    for k, v in {"TURN_TIMEOUT_MS": "300000", "RPC_LAG_WAIT_SEC": "90", "MINER_RETRIES": "3", "MT_MAX_SEC": "1200", "MT_SESSION_SEC": "3000"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    assert fd.mt_turn_ms() >= 300000 + 90000 + fd.MINER_RETRY_WINDOW_MS + fd.OFFER_WAIT_MS
    assert fd.mt_session_timeout(60) == 3000


def test_multiturn_sessions_ask_for_a_fresh_offer(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    cli = LaunchCLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert cli.sessions() and all(c["env"]["FLOP_OFFER_WAIT_MS"] == str(fd.OFFER_WAIT_MS) for c in cli.sessions())


@pytest.mark.parametrize("via,want", [("offer", "1"), ("auto", None)])
def test_multiturn_channels_are_offer_only_when_configured(monkeypatch, via, want):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_VIA", via)
    monkeypatch.setenv("FLOP_DIRECT_ALLOW_FORCE", "on")
    cli = LaunchCLI()
    step({}, cli, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert cli.sessions() and all(c["env"].get("FLOP_OFFER_ONLY") == want for c in cli.sessions())


def test_session_leaves_time_to_close_after_the_allowance_wait(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    cli, seen = LaunchCLI(state="closed", turns=4), []

    def spy(cmd, env, timeout):
        if "launch" in cmd:
            seen.append((int(env["FLOP_SETTLE_UNTIL_MS"]) / 1000 - time.time(), timeout))
        return cli(cmd, env, timeout)
    step({}, spy, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"])
    assert seen and all(abs(timeout - left - fd.MT_CLOSE_MARGIN_SEC) < 30 for left, timeout in seen)


def test_a_missing_settle_wait_patch_is_reported(monkeypatch, tmp_path):
    note = "calibrated allowance cannot cover the verified work; left for timeout refund"
    monkeypatch.setattr(fd, "_mt_read_journal", lambda *a: [{"channel": CH, "state": "orphaned", "turns": 8, "note": note}])
    for se, bad in (("", True), ("[settle-wait] bật trong a/b.js\n[settle-wait] việc đã làm cần kênh mở 9 block\n", False)):
        logs = []
        fd._multiturn_runner(lambda c, e, t: (0, "", se), str(tmp_path), "mt-1", logs.append)(
            ["launch"], {"FLOP_SETTLE_UNTIL_MS": "1"}, 700)
        assert any("chờ hạn mức quyết toán không khớp" in x for x in logs) is bad
        assert any("cần kênh mở 9 block" in x for x in logs) is not bad


def test_fresh_head_lines_are_logged_and_a_missing_patch_is_reported(monkeypatch, tmp_path):
    logs = []
    monkeypatch.setattr(fd, "_mt_read_journal", lambda *a: [])
    env = fd.mt_prepare(str(tmp_path), "/work", "mt-1", ["q"], 256)
    assert env["FLOP_FRESH_HEAD_WAIT_MS"] == "90000"
    se = "[fresh-head] bật trong a/b.js\n[fresh-head] chờ 90 s block chốt vẫn cũ — thôi\n"
    out = '{"mt":1,"ev":"done","turns":0,"error":"turn 1: the RPC node\'s finalized head is 28 s old"}'

    def go(stderr):
        logs.clear()
        fd._multiturn_runner(lambda c, e, t: (1, out, stderr), str(tmp_path), "mt-1", logs.append)(["launch"], env, 700)
        return "\n".join(logs)
    text = go(se)
    assert "chờ 90 s block chốt vẫn cũ" in text and "không khớp mã SDK" not in text and "bật trong" not in text
    assert "bản vá chờ block chốt không khớp" in go("")


def _busy_everywhere(asked):
    def req(endpoint):
        asked.append(endpoint)
        fd.OFFER_STATUS[endpoint.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    return req


def test_multiturn_gates_use_the_real_session_length(monkeypatch, three_miners):
    """22/12: phiên nâng lên 3000 s nhưng các cổng còn tính theo FLOP_DIRECT_TIMEOUT_SEC=2700 -> xin offer / canh chỗ khi
    lượt không còn đủ giờ cho phiên nào, và hỏi lần lượt MỌI miner thay vì dừng."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_TIMEOUT_SEC", "2700")
    naps, asked, cli = [], [], MultiCLI()
    monkeypatch.setattr(fd, "_sleep", naps.append)
    kw = dict(offers_fn=_no_indexer, clock=lambda: 1000.0)
    r = step({}, cli, request_offer_fn=lambda e: asked.append(e) or [offer(miner=MINER, model_hash=MH)],
             deadline=1000.0 + 2900, **kw)                                  # đủ cho 2700, không đủ cho 3000 + nạp keystore
    assert r["outcome"] == "run_budget" and asked == [] and cli.calls == []
    # Còn đủ giờ mở ngay nhưng không đủ để canh thêm một vòng: hỏi mỗi miner một lần, không ngủ canh chỗ.
    step({}, MultiCLI(), request_offer_fn=_busy_everywhere(asked), deadline=1000.0 + 3000 + fd.IMPORT_RESERVE_SEC + 32, **kw)
    assert len(asked) == 3 and fd.SLOT_WATCH_EVERY not in naps


def test_real_docker_is_blocked_in_tests():
    import subprocess
    with pytest.raises(FileNotFoundError):
        subprocess.run(["docker", "--version"], capture_output=True)
    assert subprocess.run([sys.executable, "-c", "print(1)"], capture_output=True, text=True).stdout == "1\n"


def test_parallel_clis_never_sign_at_the_same_moment(tmp_path):
    """Các phiên song song chung ví: block chốt mới về thì chỉ một phiên ký mỗi lúc (cùng ký = trùng nonce)."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text(_FAKE_SUBMITTER, encoding="utf-8")
    heal = int(time.time() * 1000) + 2500
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
const real = setTimeout, heal = Number(process.env.HEAL);
globalThis.setTimeout = (f, ms, ...a) => real(f, ms === 3000 ? 20 : ms, ...a);
const api = { rpc: { chain: { getFinalizedHead: async () => (Date.now() < heal ? 28 : 5),
                              getHeader: async () => ({ number: 1 }) } } };
await signMortal(api, {}, 64n);
console.log(Date.now());
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_SIGN_SLOT_MS": "800", "HEAL": str(heal)}
    ps = [subprocess.Popen([node, "main.js"], cwd=tmp_path, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
          for _ in range(4)]
    outs = [p.communicate(timeout=60) for p in ps]
    at = sorted(int(o) for o, _ in outs)
    assert at[0] >= heal and all(b - a >= 500 for a, b in zip(at, at[1:])), (at, [e for _, e in outs])


def test_failed_session_does_not_claim_the_turn_patch_is_missing():
    logs, env, cmd = [], {"FLOP_TURN_TIMEOUT_MS": "300000"}, ["launch"]

    def go(rc, se):
        logs.clear()
        fd._turn_check_runner(lambda c, e, t: (rc, "", se), env, logs.append)(cmd, env, 1)
        return " ".join(logs)
    assert go(1, '{"ok": false, "message": "the live model catalog is malformed"}') == ""
    assert "không khớp" in go(0, "") and "300 s" in go(0, "[turn-timeout] x")


def test_multiturn_stops_before_the_sdk_would_need_a_second_channel(monkeypatch, tmp_path):
    monkeypatch.setenv("FLOP_DIRECT_MT_MAX_SEC", "1200")

    def o(d):
        return {"offer": {"maxDuration": str(d)}}
    assert fd.mt_stop_sec([o(1200)]) == 810 and fd.mt_stop_sec([o(1800)]) == 1200   # 1,4 giây/block, không phải 1
    assert fd.mt_stop_sec([o(2400)]) == fd.mt_stop_sec([o(3600)]) == 1200
    assert fd.mt_stop_sec([o(3600), o(1200)]) == 810                     # SDK có thể chọn offer nào cũng được
    assert fd.mt_stop_sec([]) == fd.mt_stop_sec([{}, {"offer": {"maxDuration": "x"}}]) == 1200
    fd.mt_prepare(str(tmp_path), "/work", "mt-1", ["q"], 256, fd.mt_stop_sec([o(1200)]))
    assert json.loads((tmp_path / "home" / "mt-1" / "mt.json").read_text())["max_sec"] == 810


def test_turn_limit_leaves_room_to_settle_inside_the_channel_window(tmp_path):
    """Miner cần thêm thời gian để chốt: lượt mới chỉ được nhận nếu đủ điều kiện sớm hơn hạn kênh 300 block."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "main.mjs").write_text("""
const ask = (turns, dur, cap) => globalThis[Symbol.for("flop.tooLong")](
  { channelId: "0x", session: { turnsVerified: () => turns, aggregateGn: () => BigInt(turns) * 1000n } },
  { channel: async () => ({ block: 200n, channel: { snapshotCap: cap, currentCap: cap, maxDuration: dur, authoredOpenedAt: 100n } }) });
console.log(JSON.stringify([await ask(7, 1200n, 10n), await ask(8, 1200n, 10n), await ask(10, 1200n, 13n),
  await ask(10, 3600n, 10n), await ask(2, 300n, 10n), await ask(1, 300n, 10n), await ask(0, 1200n, 1n)]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_SETTLE_UNTIL_MS": str(int((time.time() + 9000) * 1000))}
    r = subprocess.run([node, str(tmp_path / "main.mjs")], env=env, capture_output=True, text=True, timeout=30)
    # 900 block dùng được trong 1200: lượt 8 cần 805 (nhận), lượt 9 cần 905 (thôi); hạn 300 -> chừa 90 (3/10)
    assert json.loads(r.stdout) == [False, True, False, False, True, False, False], r.stderr


def test_turn_limit_uses_the_size_of_the_last_turn_after_a_short_warmup(tmp_path):
    """Hai lượt đầu gửi đề ngắn: tính theo trung bình thì lượt chót (cỡ đủ) được nhận dù không kịp quyết toán."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "main.mjs").write_text("""
const size = [50n, 350n, ...Array(20).fill(1000n)], sum = (n) => size.slice(0, n).reduce((a, b) => a + b, 0n);
const ask = (id, n) => globalThis[Symbol.for("flop.tooLong")]({ channelId: id, session: { turnsVerified: () => n, aggregateGn: () => sum(n) } },
  { channel: async () => ({ block: 200n, channel: { snapshotCap: 10n, currentCap: 10n, maxDuration: 1200n, authoredOpenedAt: 100n } }) });
const out = [];
for (let n = 0; n < 12; n++) out.push(await ask("0xa", n));
out.push(await ask("0xa", 11), await ask("0xb", 0));          // hỏi lại cùng số lượt: không quên cỡ lượt; kênh mới: tính lại từ đầu
console.log(JSON.stringify(out));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_SETTLE_UNTIL_MS": str(int((time.time() + 9000) * 1000))}
    r = subprocess.run([node, str(tmp_path / "main.mjs")], env=env, capture_output=True, text=True, timeout=30)
    # Dùng được 900 block x 10 = 9000. Sau 9 lượt đã 7400: thêm 1050 = 8450 (nhận). Sau 10 lượt 8400: thêm 1050 = 9450 (thôi).
    assert json.loads(r.stdout) == [False] * 10 + [True, True, True, False], r.stderr


def test_long_session_survives_a_chain_that_slows_down(tmp_path):
    """27/12: 25 lượt nhận lúc chain 2,13 s/block, sau đó chain chậm tới 2,56 -> hụt 118 block, cả phiên không được trả."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "main.mjs").write_text("""
const T0 = 1e12, S = (n) => Symbol.for("flop." + n);
let now = T0;
Date.now = () => now;
globalThis.setTimeout = (f, ms) => { now += ms; queueMicrotask(f); return 0; };
const ask = globalThis[S("tooLong")];
// kênh thật: 19.076 Gn/block, ~1,45 triệu Gn/lượt, ~38 s/lượt; chain 2,13 s/block trong 1000 s đầu, sau đó 2,3
const cap = 19076n, gn = 1456000n;
const session = (turns) => ({ channelId: "0x", session: { turnsVerified: () => turns, aggregateGn: () => BigInt(turns) * gn } });
const block = (t) => BigInt(Math.floor(t <= 1000 ? t / 2.13 : 1000 / 2.13 + (t - 1000) / 2.3));
let turns = 0, t = 40;
for (; turns < 60; turns++, t += 38) {
  now = T0 + t * 1000;
  const at = block(t);
  if (await ask(session(turns), { channel: async () => ({ block: 5000n + at, channel: { snapshotCap: cap, currentCap: cap, maxDuration: 2400n, authoredOpenedAt: 5000n } }) })) break;
}
const need = (BigInt(turns) * gn + cap - 1n) / cap;
let ready = t;
while (block(ready) < need) ready++;
// còn thiếu 118 block lúc hết giờ chờ, chain 2,25 s/block: vẫn chờ nốt; thiếu 200 block thì thôi
const until = T0 + 4000 * 1000, wait = [];
for (const miss of [118n, 200n]) {
  now = until;
  await globalThis[S("settleNote")](cap * 1908n, cap, 1908n - miss, 1000n);
  wait.push(globalThis[S("settleLimit")](600) === Infinity);
}
process.stdout.write(JSON.stringify([turns, ready, wait]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
           "FLOP_SETTLE_UNTIL_MS": str(10 ** 12 + 4000 * 1000)}
    r = subprocess.run([node, str(tmp_path / "main.mjs")], env=env, capture_output=True, text=True, timeout=30)
    turns, ready, wait = json.loads(r.stdout)
    assert turns >= 20 and ready <= 4000 and wait == [True, False], (r.stdout, r.stderr[-300:])


def test_multiturn_step_passes_the_offer_window_to_the_child_agent(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    monkeypatch.setenv("FLOP_DIRECT_MT_MAX_SEC", "1200")
    seen, real = [], fd.mt_prepare
    monkeypatch.setattr(fd, "mt_prepare", lambda *a: seen.append(a[5]) or real(*a))
    row = offer(min_escrow=5 * 10 ** 17)
    row["offer"]["maxDuration"] = "1200"
    assert step({}, LaunchCLI(), offers=[row], prompts=["Q?"])["outcome"] == "opened"
    assert seen == [810]


def _live_turn_env(monkeypatch):
    for k, v in {"MULTITURN": "on", "MT_TURNS": "10", "MT_MIN_TURNS": "8", "LONG_PROMPT_BYTES": "120000",
                 "MT_MAX_SEC": "1200", "MT_SESSION_SEC": "3000"}.items():
        monkeypatch.setenv("FLOP_DIRECT_" + k, v)


def test_turns_fit_matches_real_channels(monkeypatch):
    """Số lượt ước so với kênh thật 22-23/12: miner chạy 3-6 lượt bị loại, miner chạy từ 8 lượt thì không."""
    _live_turn_env(monkeypatch)
    st = lambda share, dur=0: {"ccap": [NOW, 1, 1, 0.5, 3, share], **({"offer_dur": [dur, NOW]} if dur else {})}
    for share, dur in ((3628, 2400), (6090, 2400), (6170, 2400), (5229, 1200)):
        assert "cần ít nhất 8" in fd.few_turns_block(st(share, dur), NOW), share
    for share, dur in ((8528, 2400), (8577, 2400), (9854, 2400), (10231, 2400), (14094, 1200), (14619, 1200)):
        assert fd.few_turns_block(st(share, dur), NOW) == "", share
    assert fd.few_turns_block(st(9854, 1200), NOW) and not fd.few_turns_block(st(9854), NOW)     # hạn offer ngắn
    old = {**st(9854), "offer_dur": [1200, NOW - fd.CHAIN_CAPS_KEEP_SEC - 1]}
    assert fd.few_turns_block(old, NOW) == ""                                   # hạn offer cũ: hỏi lại miner
    assert fd.few_turns_block({}, NOW) == "" and fd.few_turns_block(st(0), NOW) == ""            # chưa biết: không chặn
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS", "3")
    assert fd.mt_min_turns() == 3                                               # không đòi nhiều hơn số lượt tối đa
    monkeypatch.setenv("FLOP_DIRECT_MT_MIN_TURNS", "0")
    assert fd.few_turns_block(st(100), NOW) == ""


def test_short_offer_without_time_to_settle_ten_turns_is_skipped(monkeypatch):
    """24/12: 5CcavRqX (14.509 Gn/block, offer 1200 block) đủ điều kiện ở block 1003 rồi không kịp chốt."""
    _live_turn_env(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_MT_MIN_TURNS", "10")
    st = lambda share, dur: {"ccap": [NOW, 1, 1, 0.5, 3, share], "offer_dur": [dur, NOW]}
    assert "khoảng 8 lượt, cần ít nhất 10" in fd.few_turns_block(st(14509, 1200), NOW)
    assert fd.few_turns_block(st(14509, 1800), NOW) == fd.few_turns_block(st(14509, 2400), NOW) == ""
    assert fd.few_turns_block(st(18810, 1200), NOW) == ""
    with open(fd.__file__, encoding="utf-8") as f:
        assert f"3n / 10n : {fd.CLOSE_SPARE_BLOCKS}n;" in f.read()              # SDK vá chừa cùng mức


def _fund_run(monkeypatch, ask, g=None, **kw):
    _live_turn_env(monkeypatch)
    for k, v in {"MT_MIN_TURNS": "10", "ESCROW_BY_OFFER": "on", "MAX_FLOP": "1.25"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    st, cli, logs = {fd.KEY: dict(g or {})}, LaunchCLI(channels=(CH,), turns=10), []
    r = step(st, cli, offers=[offer(min_escrow=ask)], prompts=["Q?"], log=logs.append, **kw)
    s = cli.sessions()
    return r, st, (s[0] if s else None), logs


def test_deposit_is_raised_to_pay_for_all_turns(monkeypatch):
    """24/12: 5EUSknVn đòi cọc 0,1 FLOP, chỉ trả đủ 3/10 lượt (4,32 triệu Gn x 2e-8 = 0,086)."""
    r, st, s, logs = _fund_run(monkeypatch, 10 ** 17)
    assert [s["cmd"][s["cmd"].index(o) + 1] for o in ("--budget-flop", "--max-channel-flop")] == ["0.32", "0.32"]
    assert s["env"]["FLOP_OPEN_ATOMS"] == "320000000000000000"
    assert r["escrow"] == "0.32" and float(st[fd.KEY]["day"]["escrow"]) == 0.32
    assert any("chỉ đòi cọc 0.1 FLOP, không đủ trả 10 lượt — đặt 0.32 FLOP" in x for x in logs), logs
    r, _, s, logs = _fund_run(monkeypatch, 5 * 10 ** 17)                         # đã đủ: giữ đúng mức miner đòi
    assert r["escrow"] == "0.5" and "FLOP_OPEN_ATOMS" not in s["env"] and not any("không đủ trả" in x for x in logs)
    monkeypatch.setenv("FLOP_DIRECT_MT_MIN_TURNS", "0")
    assert fd.turns_deposit({}) == 0


def test_deposit_follows_the_chain_price_and_never_passes_the_cap_or_balance(monkeypatch):
    g = {}
    fd.note_gn_prices(g, {"prices": {MH.upper().replace("0X", "0x"): "40000000000", "0xbad": "0", "x": "abc"}})
    assert list(g["gn_price"]) == [MH.lower()]
    fd.note_gn_prices(g, {"prices": {}})                                         # lần đọc hỏng: giữ giá đã lưu
    r, _, s, _ = _fund_run(monkeypatch, 10 ** 17, g)
    assert r["escrow"] == "0.64" and s
    r, _, s, logs = _fund_run(monkeypatch, 10 ** 17, {"gn_price": {MH.lower(): "0.0000001"}})
    assert s is None and any("trên trần 1.25" in x for x in logs), logs           # 1,6 FLOP mới đủ 10 lượt
    for bad in ("abc", "0", "-1", "nan", None):
        assert fd.turns_deposit({"gn_price": {MH.lower(): bad}}, MH) == fd.Decimal("0.32"), bad
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    r, _, s, _ = _fund_run(monkeypatch, 10 ** 17, balance_fn=lambda a: 2.2)       # khả dụng 0.2: đủ mức đòi, không đủ 10 lượt
    assert r["outcome"] == "low_balance" and s is None
    r, _, s, _ = _fund_run(monkeypatch, 10 ** 17, balance_fn=lambda a: 2.32)
    assert r["escrow"] == "0.32" and s
    asked = []
    g = {"miners": {fd._mkey(MINER): {"offer_min": [0.1, NOW - 60]}}}
    r, _, s, _ = _fund_run(monkeypatch, 10 ** 17, g, balance_fn=lambda a: 2.2, request_offer_fn=lambda *a: asked.append(a))
    assert r["outcome"] == "low_balance" and not asked                           # dừng ngay đầu lượt, không dò miner


def _long_offer(turns=64, dur=2400, ask=46 * 10 ** 16):
    row = offer(min_escrow=ask)
    row["offer"].update(maxDuration=str(dur), maxTurns=turns)
    return row


def _long_st(share=53412, **kw):
    return {"ccap": [NOW, 1, 1, 0.5, 3, share], "offer_dur": [2400, NOW], **kw}


def test_long_plan_only_for_miners_that_can_settle_it(monkeypatch):
    _live_turn_env(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_MT_MIN_TURNS", "10")
    D, ask = fd.Decimal, fd.Decimal("0.46")

    def plan(st=None, offers=None, ask=ask, room="1.25", sec=3400):
        return fd.long_plan(st or _long_st(), NOW, offers or [_long_offer()], ask, D(room), sec, {}, MH)
    assert plan() is None                                                        # chưa bật
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS_MAX", "36")
    speed = lambda s: {"turn_s": s, "turn_at": NOW - 60}
    assert plan(_long_st(**speed(40))) == (36, D("1.15"))                        # 36 x 0,0319
    n, dep = plan()                                                              # chưa đo tốc độ: vẫn đủ 36 lượt
    assert n == 36 and dep == fd.turns_deposit({}, MH, 36)
    n, dep = plan(_long_st(**speed(80)))
    assert n == 26 and dep == fd.turns_deposit({}, MH, 26)                       # chỉ cọc cho số lượt kịp chạy
    assert plan(_long_st(**speed(80)), ask=D("1.25")) == (36, D("1.25"))         # cọc miner đòi đã trả đủ 36 lượt
    assert plan(_long_st(**speed(115))) is None                                  # chậm: phiên thường 10 lượt
    assert plan(_long_st(slow_fails=[NOW - 60, NOW - 30])) is None
    assert plan(_long_st(14500)) is None and plan({"offer_dur": [2400, NOW]}) is None    # phần chia nhỏ / chưa biết
    assert plan(_long_st(24000)) is None and plan(_long_st(32000))               # chain phải kịp quyết toán đủ 36 lượt
    n, dep = plan(_long_st(32000, **speed(20)), sec=3000)
    assert 20 <= n == fd.turns_fit(_long_st(32000), NOW, 3000) < 36              # lượt chạy còn ít giờ: bớt lượt
    assert plan(offers=[_long_offer(turns=16)]) is None                          # quá maxTurns là SDK đòi mở kênh mới
    assert plan(offers=[_long_offer(), _long_offer(turns=25)])[0] == 25
    assert plan(offers=[_long_offer(dur=1200)]) is None                          # hết hạn trước khi chạy đủ 20 lượt
    assert plan(offers=[{"offer": {}}]) is None and plan(offers=[{}]) is None
    n, dep = plan(room="0.7")
    assert n == 21 and dep <= D("0.7") < fd.turns_deposit({}, MH, n + 1)         # số dư ít: bớt lượt
    assert plan(room="0.5") is None
    assert plan(sec=3000)[0] == 31
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS_MAX", "10")
    assert plan() is None


def test_long_session_leaves_time_for_the_last_turn_and_the_close():
    for sec in (3000, 3400, 4600, 5200):
        worst = fd.FEW_TURNS_START_SEC + fd.long_stop_sec(sec) + (fd.MINER_RETRY_WINDOW_MS + 300_000 + 30_000) / 1000
        assert worst + fd.MT_CLOSE_MARGIN_SEC <= sec
    import agent_cron
    assert fd.LONG_SESSION_SEC + fd.IMPORT_RESERVE_SEC + 30 < 3700 and "5600" in __import__("inspect").getsource(agent_cron.direct_deadline)


def _long_run(monkeypatch, share=53412, ask=46 * 10 ** 16, on="36", turn_s=40, max_flop="1.25", **kw):
    _live_turn_env(monkeypatch)
    for k, v in {"MT_MIN_TURNS": "10", "ESCROW_BY_OFFER": "on", "MAX_FLOP": max_flop, "MT_TURNS_MAX": on}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    seen, times, logs, real = [], [], [], fd.mt_prepare
    monkeypatch.setattr(fd, "mt_prepare", lambda *a: seen.append((a[5], a[6], len(a[3]))) or real(*a))
    cli = LaunchCLI(channels=(CH,), turns=10)

    def runner(cmd, env, t):
        if "launch" in cmd:
            times.append(t)
        return cli(cmd, env, t)
    st = {fd.KEY: {"miners": {fd._mkey(MINER): _long_st(share, turn_s=turn_s, turn_at=NOW - 60)}}}
    r = step(st, runner, offers=[_long_offer(ask=ask)], prompts=kw.pop("prompts", ["Q?"]), log=logs.append, **kw)
    s = cli.sessions()
    return r, (s[0] if s else None), seen, times, logs


def test_fast_miner_gets_a_long_session_and_others_keep_ten_turns(monkeypatch):
    import long_prompts as lp
    monkeypatch.setenv("FLOP_DIRECT_PROMPT_MAX_CHARS", "130000")
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "120000")
    big = lp.build_all(NOW, extras=["x?"])
    r, s, seen, times, logs = _long_run(monkeypatch, prompts=big)
    assert r["outcome"] == "opened" and r["escrow"] == "1.15"
    assert seen == [(fd.long_stop_sec(3400), 36, 36)] and 3395 <= times[0] <= 3400        # đủ 36 câu hỏi khác nhau
    assert s["env"]["FLOP_MT_TURNS"] == "36" and s["env"]["FLOP_OPEN_ATOMS"] == "1150000000000000000"
    assert any("phiên dài tối đa 36 lượt, cọc 1.15 FLOP" in x for x in logs), logs
    # Miner khác giữ mức cọc họ đòi (0,46 trả đủ 14 lượt) và thời gian phiên thường.
    for kw, n in (({"share": 14500}, 14), ({"on": "0"}, 10), ({"turn_s": 115}, 14)):
        r, s, seen, times, logs = _long_run(monkeypatch, **kw)
        assert r["escrow"] == "0.46" and s["env"]["FLOP_MT_TURNS"] == str(n), kw
        assert seen[0][:2] == ((1200, 0) if n == 10 else (fd.long_stop_sec(3000), n)) and 2995 <= times[0] <= 3000 and not any("phiên dài" in x for x in logs)


def test_a_session_below_the_minimum_turns_is_not_opened(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MIN_SESSION_TURNS", "60")
    r, s, seen, times, logs = _long_run(monkeypatch, share=110000, turn_s=100)  # đủ công suất nhưng chậm: chỉ kịp 21 lượt
    assert s is None and not seen and r["outcome"] != "opened"
    assert any("chỉ chạy được 21 lượt, cần ít nhất 60" in x and "chưa mở kênh" in x for x in logs), logs
    monkeypatch.setenv("FLOP_DIRECT_MIN_SESSION_TURNS", "30")
    r, s, *_ = _long_run(monkeypatch)                                            # 36 lượt: đủ
    assert r["outcome"] == "opened" and s["env"]["FLOP_MT_TURNS"] == "36"
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    assert "FLOP_DIRECT_MIN_SESSION_TURNS: ${{ vars.FLOP_DIRECT_MIN_SESSION_TURNS || '10' }}" in yml


def test_miners_that_never_reach_the_minimum_are_not_asked_for_an_offer(monkeypatch):
    """31/12: 30/70 miner của nhóm không đủ sức 60 lượt mà bot vẫn xin offer rồi bỏ: offer đã ký vẫn chiếm chỗ của miner."""
    monkeypatch.setenv("FLOP_DIRECT_MIN_SESSION_TURNS", "60")
    asked = []
    def run(share, offer_dur=3600, on="156"):
        asked.clear()
        _live_turn_env(monkeypatch)
        for k, v in {"MT_MIN_TURNS": "10", "ESCROW_BY_OFFER": "on", "MAX_FLOP": "5", "MT_TURNS_MAX": on}.items():
            monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
        logs, st = [], {fd.KEY: {"miners": {fd._mkey(MINER): {**_long_st(share), "offer_dur": [offer_dur, NOW]}}}}
        r = step(st, LaunchCLI(channels=(CH,), turns=60), prompts=["Q?"], log=logs.append,
                 request_offer_fn=lambda *a, **k: asked.append(a) or [_long_offer(turns=1024, dur=3600)])
        return r, logs
    r, logs = run(20000)
    assert not asked and r["outcome"] != "opened" and any("0/1 miner đủ sức" in x for x in logs), logs
    r, logs = run(110000, offer_dur=1200)                                         # hạn offer cũ ngắn không loại oan
    assert asked and any("1/1 miner đủ sức" in x for x in logs), (r, logs)


def test_a_wallet_that_cannot_fund_the_minimum_stops_at_once(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    asked = []
    for turns, want in (("0", True), ("60", False)):                              # khả dụng 1,5 FLOP; 60 lượt cần 1,92
        asked.clear()
        monkeypatch.setenv("FLOP_DIRECT_MIN_SESSION_TURNS", turns)
        g = {"miners": {fd._mkey(MINER): {"offer_min": [0.1, NOW - 60]}}}
        r, _, s, _ = _fund_run(monkeypatch, 10 ** 17, g, balance_fn=lambda a: 3.5, request_offer_fn=lambda *a: asked.append(a))
        assert bool(asked) is want, (turns, r)
        assert want or (r["outcome"] == "low_balance" and s is None and "1.92" in r["reason"]), r


@pytest.mark.parametrize("left_ms,want", [(None, 600), (600_000, 600), (-480_000, 0), (-479_000, None)])
def test_waiting_for_the_miner_to_settle_ends_before_the_session_is_killed(tmp_path, left_ms, want):
    """Mã SDK thật của closedAtFinality: phiên bị ngắt ở UNTIL + 600 s thì mất cả kết quả; phải thôi chờ trước đó."""
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "long-session.js").write_text(_FAKE_LONG_SESSION.replace("    async settleAllowed(live) {", """    async closedAtFinality(live, pauses, windowCapped = false) {
        for (let attempt = 0; attempt <= pauses; attempt++) {
            const { channel } = await this.rt.channel(live.channelId);
            if (channel?.state === "Closed")
                return true;
            await this.rt.pause();
        }
        return false;
    }
    async settleAllowed(live) {""", 1), encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { LongSession } from "./long-session.js";
const real = Date.now; let add = 0, n = 0; Date.now = () => real() + add;
const s = new LongSession();
s.cfg = { turnTimeoutSeconds: 60 };
s.rt = { channel: async () => ({ block: 1n, channel: { state: "Open" } }), pause: async () => { n += 1; add += 1000; } };
const ok = await s.closedAtFinality({}, 599).catch((e) => e.message);
console.log(JSON.stringify([ok, n]));
""", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}", "FLOP_TURN_TIMEOUT_MS": "300000"}
    if left_ms is not None:
        env["FLOP_SETTLE_UNTIL_MS"] = str(int(time.time() * 1000) + left_ms)
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env=env)
    assert p.returncode == 0, p.stderr
    ok, n = json.loads(p.stdout)
    if want == 600:
        assert ok is False and n == 600
    else:
        assert "did not finalize before the session limit" in ok and 1 <= n <= 3        # luôn đọc chain ít nhất một lần


def _agent_run(tmp_path, delays, **cfg):
    """Chạy thật tools/mt_agent.mjs với proxy giả trả lời lượt i sau delays[i] giây -> (các dòng, giây chạy)."""
    import http.server
    import subprocess
    import threading
    node, seen = _node(), []

    class H(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["content-length"]))
            seen.append(1)
            time.sleep(delays[len(seen) - 1])
            b = json.dumps({"choices": [{"message": {"content": f"a{len(seen)}"}}], "usage": {}}).encode()
            self.send_response(200)
            self.send_header("content-length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    (tmp_path / "mt.json").write_text(json.dumps({"turns": len(delays), "max_sec": 60, **cfg}))
    env = {"PATH": os.environ.get("PATH", ""), "HOME": str(tmp_path), "ANTHROPIC_AUTH_TOKEN": "t",
           "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{srv.server_port}"}
    t0 = time.time()
    try:
        r = subprocess.run([node, fd.MT_AGENT_JS], env=env, capture_output=True, text=True, timeout=40)
    finally:
        srv.shutdown()
    return fd._mt_lines(r.stdout), time.time() - t0


def test_agent_closes_the_channel_when_the_miner_turns_slow(tmp_path):
    slow = {"slow_sec": 1, "slow_max_sec": 2}
    L, sec = _agent_run(tmp_path, [0, 1.2, 0, 1.2, 0, 0], min_sec=30, **slow)
    assert [d["ev"] for d in L] == ["turn"] * 4 + ["stop", "done"] and L[-1]["turns"] == 4       # lượt chậm thứ hai
    assert L[-1]["error"] is None and "slow miner: turn 4" in L[-2]["reason"]                    # không phải lỗi: đóng hợp tác


def test_agent_slow_rule_ignores_the_first_turn_and_can_be_off(tmp_path):
    slow = {"slow_sec": 1, "slow_max_sec": 2}
    L, _ = _agent_run(tmp_path, [2.3, 1.2, 0], **slow)                           # lượt 1 gồm cả mở kênh; mới một lượt chậm
    assert L[-1]["turns"] == 3 and not any(d["ev"] == "stop" for d in L)
    L, _ = _agent_run(tmp_path, [0, 2.3, 0, 0], **slow)                          # một lượt quá lâu
    assert L[-1]["turns"] == 2 and L[-1]["error"] is None
    L, _ = _agent_run(tmp_path, [0, 1.2, 1.2, 0])
    assert L[-1]["turns"] == 4


def test_first_turns_send_a_short_prompt_then_the_whole_one(tmp_path):
    # 30/12: đề 120 KB ngay lượt 1 -> miner quá giờ, 0 lượt, kẹt cọc.
    big = "Q? " + "x" * 119000
    (tmp_path / "p.json").write_text(json.dumps([big, "follow"]))
    run = lambda delays, **kw: [d.get("in_chars") for d in _agent_run(
        tmp_path, delays, prompts=str(tmp_path / "p.json"), ctx_chars=130000, **kw)[0] if d["ev"] == "turn"]
    n = run([0, 0, 0, 0], warmup=[4000, 40000])
    assert 4000 <= n[0] < 4400 and 40000 <= n[1] < 41500 and all(x > 119000 for x in n[2:]), n
    # Lượt 2 chậm (quá nửa slow_max_sec): giữ cỡ đề đó, nhanh lại mới tăng. Lượt 1 gồm cả mở kênh nên không xét.
    n = run([1.5, 1.5, 0, 0], warmup=[4000, 40000], slow_sec=2, slow_max_sec=2)
    assert n[0] < 4400 and n[1] < 41500 and n[2] < 42500 and n[3] > 119000, n
    assert run([0, 0]) == [len(big), run([0, 0])[1]]                              # không cấu hình: cả đề từ lượt 1


def test_warmup_setting_reaches_the_agent(monkeypatch, tmp_path):
    big, cfg = "x" * 120000, lambda n: json.loads((tmp_path / "home" / n / "mt.json").read_text())["warmup"]
    fd.mt_prepare(str(tmp_path), "/work", "a", [big], 256, turns=36)
    fd.mt_prepare(str(tmp_path), "/work", "b", ["q"], 256, turns=36)               # đề vốn đã ngắn
    fd.mt_prepare(str(tmp_path), "/work", "c", [big], 256, turns=3)                # phiên ngắn
    assert (cfg("a"), cfg("b"), cfg("c")) == ([4000, 40000], [], [])
    for v, want in (("off", []), ("8000", [8000]), ("30000,3000", [3000, 30000]), ("abc", [4000, 40000])):
        monkeypatch.setenv("FLOP_DIRECT_MT_WARMUP", v)
        assert fd.mt_warmup(big, 36) == want


def test_a_session_closed_early_rests_the_slow_miner(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    secs, reasons = [400, 20, 218.4], ["slow miner: turn 3 took 218.4s, closing to get the finished work paid", "time 1200s"]
    for why in reasons:
        cli = LaunchCLI(turns=3)

        def runner(cmd, env, t):
            rc, so, se = cli(cmd, env, t)
            if "launch" not in cmd:
                return rc, so, se
            L = [{"mt": 1, "ev": "turn", "i": i + 1, "completion_tokens": 9, "secs": x} for i, x in enumerate(secs)]
            L += [{"mt": 1, "ev": "stop", "reason": why}, {"mt": 1, "ev": "done", "turns": 3, "error": None}]
            return rc, "\n".join(map(json.dumps, L)), se
        st, logs, slow = {}, [], why == reasons[0]
        r = step(st, runner, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
        s = mst(st)
        assert r["outcome"] == "opened" and s["turn_s"] < 120 and not s.get("own_fail")          # trung bình chưa tới mức "chậm"
        assert (NOW + 6 * 3600 <= s.get("wait_until", 0) <= NOW + 6 * 3600 + 60) is slow
        assert (s.get("wait_why") == "slow turns") is slow
        assert any("đóng kênh sớm" in x and "218.4" in x for x in logs) is slow, logs
        cli2 = LaunchCLI(turns=3)
        step(st, cli2, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], now=NOW + 5 * 3600, explorer={CH: paid()})
        assert not (slow and cli2.sessions())                                    # còn nghỉ: không mở lại


def test_a_session_closed_after_timeouts_is_paid_and_rests_the_operator(monkeypatch):
    """31/12 (chủ ví chốt): miner quá giờ hai lần mà đã có lượt xong -> đóng kênh trả miner, miner nghỉ 6 giờ, cả cụm 3 giờ như khi bỏ kênh."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_MAX_FLOP", "1")
    timed = "miner timed out (TimeoutError: session inference deadline exceeded)"
    for text, late, state in ((timed, True, "closed"), (timed, True, "orphaned"), ("miner GPU busy", False, "closed")):
        cli = LaunchCLI(turns=1, state=state)

        def runner(cmd, env, t):
            rc, so, se = cli(cmd, env, t)
            if "launch" not in cmd:
                return rc, so, se
            L = [{"mt": 1, "ev": "turn", "i": 1, "completion_tokens": 9, "secs": 60},
                 {"mt": 1, "ev": "stop", "reason": f"enough work for this session: {text}, 1 turns done"},
                 {"mt": 1, "ev": "done", "turns": 1, "error": None}]
            return rc, "\n".join(map(json.dumps, L)), se
        st, logs = {}, []
        r = step(st, runner, offers=[offer(min_escrow=5 * 10 ** 17)], prompts=["Q?"], log=logs.append)
        s = mst(st)
        assert r["outcome"] == "opened" and not any("bỏ dở" in x for x in logs)
        assert (NOW + 6 * 3600 <= s.get("wait_until", 0) <= NOW + 6 * 3600 + 60) is late
        assert any("đóng kênh trả 1 lượt đã xong" in x for x in logs) is (late and state == "closed"), logs
        assert any("không đóng được kênh" in x for x in logs) is (state == "orphaned"), logs
        assert bool(st[fd.KEY].get("op_hold")) is late


def test_slow_rule_settings_reach_the_agent(monkeypatch, tmp_path):
    cfg = lambda n: json.loads((tmp_path / "home" / n / "mt.json").read_text())
    fd.mt_prepare(str(tmp_path), "/work", "a", ["q"], 256)
    assert (cfg("a")["slow_sec"], cfg("a")["slow_max_sec"]) == (150, 200)
    monkeypatch.setenv("FLOP_DIRECT_MT_SLOW_SEC", "0")
    fd.mt_prepare(str(tmp_path), "/work", "b", ["q"], 256)
    assert (cfg("b")["slow_sec"], cfg("b")["slow_max_sec"]) == (0, 0)


def test_deposit_already_paid_buys_more_turns_at_no_extra_cost(monkeypatch):
    r, s, seen, times, logs = _long_run(monkeypatch, share=17925, ask=125 * 10 ** 16)
    n = fd.turns_fit(_long_st(17925), NOW)
    assert 10 < n < 20 and s["env"]["FLOP_MT_TURNS"] == str(n)                    # tới mức chain kịp quyết toán
    assert r["escrow"] == "1.25" and "FLOP_OPEN_ATOMS" not in s["env"]            # không cọc thêm
    assert seen[0][:2] == (fd.long_stop_sec(3000), n) and 2995 <= times[0] <= 3000                # phiên không dài hơn thường
    assert any(f"chạy tối đa {n} lượt, không cọc thêm" in x for x in logs), logs
    r, s, *_ = _long_run(monkeypatch, share=17925, ask=40 * 10 ** 16)
    assert r["escrow"] == "0.4" and s["env"]["FLOP_MT_TURNS"] == "12"             # 0,4 FLOP trả đủ 12 lượt
    for kw in ({"ask": 10 ** 17}, {"ask": 125 * 10 ** 16, "on": "0"}, {"ask": 125 * 10 ** 16, "share": 10500}):
        r, s, seen, *_ = _long_run(monkeypatch, **{"share": 17925, **kw})
        assert s["env"]["FLOP_MT_TURNS"] == "10" and seen[0][:2] == (1200, 0), kw


def _dir_row(**kw):
    return {"miner": "x", "endpoint": "https://m1.example.com", "ready": True, "model": "qwen/qwen3-14b", "minEscrowFlop": 1.25,
            "successRate6h": 95, "settled6h": 50, **kw}


def test_directory_only_yields_safe_useful_endpoints():
    f = lambda rows, cap=1.25: fd.directory_endpoints(rows, "qwen/qwen3-14b", cap)
    assert f([_dir_row(), _dir_row(endpoint="https://P12.88-216-68-121.sslip.io/", successRate6h="98.3", minEscrowFlop="1")]) == \
        ["https://p12.88-216-68-121.sslip.io", "https://m1.example.com"]          # tốt trước
    for kw in ({"ready": "true"}, {"ready": False}, {"model": "qwen/qwen3-4b"}, {"minEscrowFlop": 10.5}, {"minEscrowFlop": None},
               {"minEscrowFlop": "nan"}, {"successRate6h": 79}, {"settled6h": 9}, {"settled6h": "inf"}, {"successRate6h": None}):
        assert f([_dir_row(**kw)]) == [], kw
    for u in ("http://m1.example.com", "https://m1.example.com/x", "https://m1.example.com?x", "https://a.com; 5X https://b.com",
              "https://127.0.0.1", "https://localhost", "https://x.internal", "https://u@m1.example.com", "https://a.com\nx", None, 5, ["x"]):
        assert f([_dir_row(endpoint=u)]) == [], u
    assert f([_dir_row(minEscrowFlop=10.5)], None) and f(None) == f([None, 1, "x"]) == []
    assert len(f([_dir_row(endpoint=f"https://m{i}.example.com") for i in range(400)])) == fd.DIRECTORY_MAX_NEW


def test_directory_endpoints_are_proved_like_any_other():
    a1, a2 = bytes([41]) * 32, bytes([42]) * 32
    ans = lambda pk, model="qwen/qwen3-14b": {"ready": True, "account_id": pk.hex(), "model_identity": {"registry_model": model}}
    web = {"https://new.sslip.io": ans(a1), "https://liar.sslip.io": ans(a2, "qwen/qwen3-4b")}
    asked = []
    known = [{"miner": MINER, "endpoint": "https://plain.example.com"}]
    found, st = fd.discover_miners(known, None, model="qwen/qwen3-14b", probe=lambda u: asked.append(u) or web.get(u),
                                   extra_urls=["https://plain.example.com", *web, "https://dead.sslip.io"])
    assert found == [{"miner": fd.fg.ss58_encode(a1), "endpoint": "https://new.sslip.io", "model": "qwen/qwen3-14b"}]
    assert sorted(asked) == sorted([*web, "https://dead.sslip.io"]) and st["probed"] == 3          # đã biết thì không dò lại


def test_long_session_shrinks_to_the_time_left_in_the_run(monkeypatch):
    r, s, seen, times, _ = _long_run(monkeypatch, turn_s=60, deadline=NOW + 3700, clock=lambda: NOW)
    assert 3395 <= times[0] <= 3400 and r["outcome"] == "opened"
    r, s, seen, times, _ = _long_run(monkeypatch, turn_s=60, deadline=NOW + 3450, clock=lambda: NOW)
    assert 3000 < times[0] < 3400 and NOW + times[0] + 90 <= NOW + 3450
    assert 0 <= seen[0][0] - fd.long_stop_sec(times[0]) <= 5 and 20 <= seen[0][1] < 36
    r, s, seen, times, _ = _long_run(monkeypatch, turn_s=60, deadline=NOW + 3000, clock=lambda: NOW)
    assert r["outcome"] == "run_budget" and s is None                            # không đủ cả cho phiên thường: như cũ


def test_long_group_miners_get_a_longer_session(monkeypatch):
    """27/12 (chủ ví): miner nhóm nhiều lượt chia 24 nghìn Gn/block chỉ chạy ~20 lượt trong 50 phút; cho tới 4600 giây, không cọc thêm."""
    kw = dict(share=24000, ask=10 ** 18, turn_s=60, clock=lambda: NOW)
    r, s, seen, times, _ = _long_run(monkeypatch, deadline=NOW + 5600, **kw)      # chưa đặt: như cũ
    assert int(s["env"]["FLOP_MT_TURNS"]) == fd.turns_fit(_long_st(24000), NOW) < 24 and times[0] <= 3000
    monkeypatch.setenv("FLOP_DIRECT_LONG_GROUP_SEC", "4600")
    assert _long_run(monkeypatch, deadline=NOW + 5600, **kw)[3][0] <= 3000        # không thuộc nhóm: như cũ
    monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", MINER[:8])
    r, s, seen, times, _ = _long_run(monkeypatch, deadline=NOW + 5600, **kw)
    n = int(s["env"]["FLOP_MT_TURNS"])
    assert n == 31 <= fd.turns_fit(_long_st(24000), NOW, 4600) and 4595 <= times[0] <= 4600 and r["escrow"] == "1"
    until = int(s["env"]["FLOP_SETTLE_UNTIL_MS"]) / 1000 - __import__("time").time()
    assert 3950 <= until <= 4000
    assert fd.turns_deposit({}, MH, 31) <= 1 < fd.turns_deposit({}, MH, 32)       # cọc 1 FLOP trả được đúng 31 lượt
    r, s, seen, times, _ = _long_run(monkeypatch, deadline=NOW + 3600, **kw)      # mở muộn trong lượt: thu lại, vẫn kịp đóng kênh
    assert 3000 < times[0] <= 3600 - 90 and 20 <= int(s["env"]["FLOP_MT_TURNS"]) < n
    r, s, seen, times, _ = _long_run(monkeypatch, deadline=NOW + 5600, turn_s=60, clock=lambda: NOW)   # miner nhanh: đủ 36 lượt
    assert s["env"]["FLOP_MT_TURNS"] == "36" and 4595 <= times[0] <= 4600


def _wf(name):
    import re
    with open(os.path.join(os.path.dirname(os.path.abspath(fd.__file__)), ".github", "workflows", "agent_cron.yml"), encoding="utf-8") as f:
        return re.search(rf"^ +{name}: .*\|\| '([^']*)'", f.read(), re.M).group(1)


def test_five_flop_sessions_run_more_than_120_turns_only_where_the_chain_allows(monkeypatch):
    """30/12 (chủ ví): trần 5 FLOP, hơn 120 lượt. Miner yếu hơn vẫn chạy như cũ, chỉ cọc cho số lượt kịp quyết toán."""
    _live_turn_env(monkeypatch)
    for k in ("MT_TURNS_MAX", "MT_MIN_TURNS", "LONG_GROUP_SEC", "MAX_FLOP", "LONG_PROMPT_BYTES"):
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", _wf(f"FLOP_DIRECT_{k}"))
    D, cap, sec = fd.Decimal, fd.Decimal(_wf("FLOP_DIRECT_MAX_FLOP")), fd.long_group_sec()
    assert (cap, sec, fd.mt_turns_max()) == (5, 5200, 156) and _wf("FLOP_DIRECT_MAX_PER_RUN") == "5"
    assert fd.turns_deposit({}, MH, 156) <= cap < fd.turns_deposit({}, MH, 157)

    def plan(share, room=cap, ask="3", sec=sec, **kw):
        st = _long_st(share, **kw)
        st["offer_dur"] = [3600, NOW]
        return fd.long_plan(st, NOW, [_long_offer(turns=1024, dur=3600)], D(ask), D(room), sec, {}, MH, 5200)
    speed = lambda s: {"turn_s": s, "turn_at": NOW - 60}
    n, dep = plan(117000)                                                        # nhóm latent-financial, ví chưa đo tốc độ
    assert 120 < n <= 156 and D("3.8") < dep <= cap and dep == fd.turns_deposit({}, MH, n)
    assert plan(117000, **speed(25))[0] > 150
    n, dep = plan(117000, **speed(45))                                           # chậm hơn: cọc đúng mức đòi, chạy hết mức đó trả được
    assert n == 93 and dep == 3
    n, dep = plan(117000, room="3.4")
    assert n > 100 and dep <= D("3.4")
    n, dep = plan(40000, ask="1")                                                # miner cũ của nhóm: không loại, không cọc cho 156 lượt
    assert 36 < n < 60 and dep == fd.turns_deposit({}, MH, n) < 2
    assert n * 120000 * 12.1 <= 40000 * (5200 - 600 - 90) / 2.3
    assert plan(117000, sec=3000)[0] < n * 3 and plan(15000) is None
    assert fd.many_turns(_long_st(117000, offer_dur=[3600, NOW]), NOW, 5200)
    assert not fd.many_turns(_long_st(67000, offer_dur=[3600, NOW]), NOW, 5200)
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS_MAX", "36")
    assert not fd.many_turns(_long_st(117000, offer_dur=[3600, NOW]), NOW, 5200)


def test_a_156_turn_session_reaches_the_driver_with_distinct_questions(monkeypatch):
    import long_prompts as lp
    monkeypatch.setenv("FLOP_DIRECT_PROMPT_MAX_CHARS", "130000")
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "120000")
    monkeypatch.setenv("FLOP_DIRECT_LONG_GROUP_SEC", "5200")
    monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", MINER[:8])
    big, real, sent = lp.build_all(NOW, extras=["x?"]), fd.mt_prompts, []
    monkeypatch.setattr(fd, "mt_prompts", lambda *a: sent.append(real(*a)) or sent[-1])
    real_long = fd.long_plan
    monkeypatch.setattr(fd, "long_plan", lambda *a: (monkeypatch.setattr(fd, "long_plan", real_long), (156, fd.Decimal("4.99")))[1])
    r, s, seen, times, logs = _long_run(monkeypatch, share=117000, ask=3 * 10 ** 18, on="156", turn_s=25, prompts=big, deadline=NOW + 5600,
                                        clock=lambda: NOW, max_flop="5")
    assert r["outcome"] == "opened" and r["escrow"] == "4.99" and s["env"]["FLOP_MT_TURNS"] == "156", logs
    assert s["env"]["FLOP_OPEN_ATOMS"] == "4990000000000000000" and len(set(sent[0])) == 156 and 5000 < times[0] <= 5200


def test_long_session_respects_the_balance(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "1")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1")
    r, s, *_ = _long_run(monkeypatch, balance_fn=lambda a: 2.8)
    assert r["escrow"] == "0.8" and 20 <= int(s["env"]["FLOP_MT_TURNS"]) < 36
    r, s, *_ = _long_run(monkeypatch, balance_fn=lambda a: 2.5)
    assert r["escrow"] == "0.46" and s["env"]["FLOP_MT_TURNS"] == "14"            # không đủ phiên dài: chạy hết mức cọc này trả được


def test_weak_share_miner_is_skipped_before_and_after_the_offer(monkeypatch, three_miners):
    _live_turn_env(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", MINER[:8])
    cc = lambda s: {"ccap": [NOW - 60, 1, 1, 0.5, 3, s]}

    def run(shares, dur=2400):
        asks, logs, cli = [], [], LaunchCLI()
        state = {fd.KEY: {"miners": {fd._mkey(a): cc(s) for a, s in shares.items()}}}

        def offers(miner, mh):
            asks.append(miner)
            row = offer(miner=miner, model_hash=mh or MH)
            row["offer"]["maxDuration"] = str(dur)
            return [row]
        out = step(state, cli, log=logs.append, offers_fn=offers, prompts=["Q?"])
        ran = [c["cmd"][c["cmd"].index("--miner") + 1] for c in cli.calls if "launch" in c["cmd"]]
        return out, asks, ran, logs
    _, asks, ran, logs = run({MINER: 3628, M2: 14500, M3: 14500})
    assert MINER not in asks and ran and MINER not in ran                       # không xin offer (khỏi giữ chỗ)
    assert sum("khoảng 3 lượt" in x for x in logs) == 1, logs
    _, asks, ran, logs = run({MINER: 9854, M2: 9854, M3: 9854}, dur=1200)
    assert ran == [] and len(asks) == len(set(asks)) == 3                       # mỗi miner hỏi đúng một lần rồi thôi
    assert any("hạn offer 1200 block" in x for x in logs), logs
    assert run({MINER: 9854, M2: 3628, M3: 3628})[2] == [MINER]


def test_unknown_deposit_is_estimated_from_paid_channels(monkeypatch, three_miners):
    """Miner chưa từng ký offer cho ví: cọc ước từ kênh PAID trên explorer, để miner cọc 0.5 mới thêm không xếp sau miner 1.15."""
    import miner_stability
    rows = lambda *esc: [{"paymentStatus": "PAID", "escrow": str(int(e * 10**18))} for e in esc]
    assert miner_stability.paid_deposit(rows(0.5, 0.5, 0.5, *[3.0] * 8)) == 0.5
    assert miner_stability.paid_deposit(rows(0.5, *[3.0] * 10)) == 3.0            # một kênh cọc lạ không tính
    assert miner_stability.paid_deposit(rows(0.5, 0.5, 0.5)) is None and miner_stability.paid_deposit([{}, None]) is None
    assert fd.deposit_est({"offer_min": [1.15, 5]}, {"dep": 0.5}) == (1.15, "offer")
    assert fd.deposit_est({}, {"dep": 0.5}) == (0.5, "ước") and fd.deposit_est({}, None) == (None, "")
    assert fd.cheap_fast_cost({}, {"dep": 0.5}, NOW, "1.25") == 1.4 and fd.cheap_fast_cost({}, {"dep": 9}, NOW, "1.25") == 2.0
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    monkeypatch.setenv("FLOP_DIRECT_PREFER_MINERS", f"{MINER[:8]} {M2[:8]}")
    paid = lambda e: [{**r, "escrow": str(int(e * 10**18))} for r in _paid_rows(40, age=3700)]
    hist = {MINER: paid(1.15), M2: paid(0.5), M3: _paid_rows(3)}
    logs, cli = [], MultiCLI()
    ms = {fd._mkey(MINER): {"offer_min": [1.15, NOW - 60]}}
    step({fd.KEY: {"miners": ms}}, cli, log=logs.append, offers_fn=_any_offer, miner_history_fn=lambda a: hist[a])
    assert cli.miners()[0] == M2 and any("cọc ~0.5" in x for x in logs), logs


def test_a_4b_miner_is_judged_by_the_work_of_its_own_model(monkeypatch):
    """31/12: 5ENY3o7z (qwen3-4b) chia 9.153 Gn/block, kênh 2400 block: tính như 14B chỉ ~8-13 lượt, thật ra hơn gấp đôi."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "on")
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPT_BYTES", "120000")
    big = {"ccap": [NOW, 1, 0, 0.0, 16, 9153], "offer_dur": [2400, NOW]}
    small = {**big, "gnb": fd.MODEL_GN_PER_BYTE["qwen/qwen3-4b"]}
    a, b = fd.turns_fit(big, NOW, 5000), fd.turns_fit(small, NOW, 5000)
    assert a == int(9153 * 2100 / (120000 * 12.1) - 0.05) and b == int(9153 * 2100 / (120000 * 5.1) - 0.05) and b > 2 * a
    assert fd.gn_per_byte({}) == fd.gn_per_byte(None) == fd.gn_per_byte({"gnb": 0}) == fd.GN_PER_PROMPT_BYTE
    monkeypatch.setenv("FLOP_DIRECT_MT_MIN_TURNS", "10")
    monkeypatch.setenv("FLOP_DIRECT_MT_TURNS", "10")
    h4, h14 = next(iter(fd.HASH_GN_PER_BYTE)), "0x" + "ab" * 32
    g = {"gn_price": {h4: 0.00000002, h14: 0.00000002}}
    assert 0 < fd.turns_deposit(g, h4) < fd.turns_deposit(g, h14) == fd.turns_deposit(g)


def test_the_model_of_each_miner_sets_its_work_per_byte(monkeypatch, three_miners):
    st, ms = {}, os.environ["FLOP_DIRECT_MINERS"]
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "0")
    monkeypatch.setenv("FLOP_DIRECT_MINERS", ms.replace("https://m2.example qwen/qwen3-14b", "https://m2.example Qwen/Qwen3-4B"))
    step(st, MultiCLI(), offers_fn=_gone, request_offer_fn=_busy_everywhere([]))
    got = st[fd.KEY]["miners"]
    assert got[fd._mkey(M2)]["gnb"] == 5.1 and all("gnb" not in v for k, v in got.items() if k != fd._mkey(M2)), got


def _watch_then_open(monkeypatch, **kw):
    """Mọi miner kín chỗ, M2 ký sau 9 giây canh -> (thứ tự sự kiện, CLI, log)."""
    clock, events, logs, cli = [0.0], [], [], MultiCLI()
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "120")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: clock.__setitem__(0, clock[0] + s))

    def req(ep):
        if "m2" in ep and clock[0] >= 9:
            events.append("signed")
            return [offer(miner=M2, model_hash=MH)]
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []

    def run(cmd, env, timeout):
        events.append("import" if "import" in cmd else "open" if "run" in cmd and "session" in cmd else "cli")
        return cli(cmd, env, timeout)
    note = lambda name, v: lambda *a: events.append(name) or v
    kw = {"rpc_ready_fn": note("rpc", ""), "fee_mult_fn": note("fee", 1.0), **kw}
    kw = {k: (v(events) if getattr(v, "wants_events", False) else v) for k, v in kw.items()}
    step({}, run, offers_fn=_gone, request_offer_fn=req, log=logs.append, clock=lambda: clock[0], **kw)
    return events, cli, logs


def test_everything_not_tied_to_a_miner_is_ready_before_a_slot_frees(monkeypatch, three_miners):
    """31/12: chỗ trống mất sau 13-22 giây; nạp khoá, kiểm RPC và đọc phí làm trong lúc canh, không làm sau khi miner đã ký."""
    events, cli, logs = _watch_then_open(monkeypatch)
    i = events.index("signed")
    assert cli.miners() == [M2] and events[:i].count("import") == 1 and "rpc" in events[:i] and "fee" in events[:i], (events, logs)
    assert not {"import", "rpc", "fee"} & set(events[i:]), events


def test_a_warm_check_is_thrown_away_when_the_rpc_changes_or_was_bad(monkeypatch, three_miners):
    events, cli, _ = _watch_then_open(monkeypatch, rpc_pick_fn=lambda avoid=False: "other.example")
    assert cli.miners() == [M2] and {"rpc", "fee"} <= set(events[events.index("signed"):]), events
    events, cli, _ = _watch_then_open(monkeypatch, fee_mult_fn=lambda: 1e9)                      # phí vượt trần: vẫn dừng trước khi ký
    assert cli.miners() == []
    events, cli, _ = _watch_then_open(monkeypatch, rpc_ready_fn=lambda: "RPC đang đồng bộ")
    assert cli.miners() == []


def test_a_failed_early_key_import_leaves_nothing_behind_and_is_retried(monkeypatch, three_miners, tmp_path):
    made, real, n = [], fd.tempfile.mkdtemp, [0]
    monkeypatch.setattr(fd.tempfile, "mkdtemp", lambda *a, **k: made.append(real(*a, dir=str(tmp_path), **k)) or made[-1])
    clock, cli = [0.0], MultiCLI()
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", "120")
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setattr(fd, "_sleep", lambda s: clock.__setitem__(0, clock[0] + s))

    def run(cmd, env, timeout):
        if "import" in cmd:
            n[0] += 1
            if n[0] == 1:
                return 1, "", '{"code":"boom"}'
        return cli(cmd, env, timeout)

    def req(ep):
        if "m2" in ep and clock[0] >= 9:
            return [offer(miner=M2, model_hash=MH)]
        fd.OFFER_STATUS[ep.rstrip("/")] = 'HTTP 503 {"error":"no free capacity for another offer"}'
        return []
    step({}, run, offers_fn=_gone, request_offer_fn=req, clock=lambda: clock[0])
    assert n[0] == 2 and cli.miners() == [M2] and made and not any(os.path.exists(d) for d in made), (n, made)


def test_a_parallel_opening_is_on_disk_before_the_cli_and_backed_up_right_after(monkeypatch, three_miners):
    """Mốc phiên phải xuống đĩa TRƯỚC khi CLI chạy; bản KV chậm qua mạng ghi ngay sau đó, không chặn việc mở."""
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_RUN", "1")
    monkeypatch.setenv("FLOP_DIRECT_PARALLEL", "2")
    ev, st, real = [], {}, fd._Flight.start
    monkeypatch.setattr(fd._Flight, "start", lambda self: ev.append("start") or real(self))
    step(st, MultiCLI(), checkpoint=lambda: ev.append("kv"),
         checkpoint_disk=lambda: ev.append(("disk", bool(st[fd.KEY].get("attempt")))))
    i = ev.index("start")
    assert ev[i - 1] == ("disk", True) and ev[i + 1] == "kv", ev
    ev.clear()
    step({}, MultiCLI(), checkpoint=lambda: ev.append("kv"))                                    # caller cũ: vẫn lưu trước khi chạy
    assert ev[ev.index("start") - 1] == "kv", ev


def test_workflow_watches_longer_and_lists_no_4b_miner():
    """01/01 (chủ ví): bỏ miner Qwen3-4B; mọi miner trong nhóm mở phiên vẫn phải có trong danh sách miner."""
    wf = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    line = next(x for x in wf.splitlines() if x.strip().startswith("FLOP_DIRECT_LONG_MINERS:"))
    group = line.split("|| '")[1].split("'")[0].split()
    pool = "\n".join(x for x in wf.splitlines() if x.strip().startswith(("FLOP_DIRECT_MINERS:", "FLOP_DIRECT_MINERS_MORE:")))
    assert "vars.FLOP_DIRECT_SLOT_WATCH_SEC || '900'" in wf and len(group) == len(set(group)) == 69
    assert "qwen3-4b" not in pool.lower() and all(re.search(rf"\b{p}\w+ https://", pool) for p in group)


def _floor_run(monkeypatch, floor, ask, cap="5", **kw):
    for k, v in {"MULTITURN": "on", "ESCROW_BY_OFFER": "on", "MAX_FLOP": cap, "MT_TURNS": "10", "MT_MIN_TURNS": "10",
                 "LONG_PROMPT_BYTES": "20000", "MIN_DEPOSIT_FLOP": floor}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    st, cli, logs = {}, LaunchCLI(channels=(CH,), turns=10), []
    r = step(st, cli, offers=[offer(min_escrow=ask)], prompts=["Q?"], log=logs.append, **kw)
    s = cli.sessions()
    return r, st, (s[0] if s else None), logs


def test_every_session_deposits_enough_for_the_next_faucet_claim(monkeypatch):
    """31/12: hai phiên cọc 0.25 chỉ trả miner 0.2125 mỗi phiên, trong khi faucet đòi 0.425 từ lần cấp trước."""
    r, st, s, logs = _floor_run(monkeypatch, "0.5", 25 * 10 ** 16)
    assert r["escrow"] == "0.5" and s["env"]["FLOP_OPEN_ATOMS"] == "500000000000000000"
    assert float(st[fd.KEY]["day"]["escrow"]) == 0.5 and any("dưới mức cọc sàn — đặt 0.5 FLOP" in x for x in logs), logs
    import flop_agent_claim as fc
    assert Decimal("0.5") * Decimal("0.85") >= Decimal(str(fc.DEFAULT_MIN_REFILL_SPEND))
    r, _, s, _ = _floor_run(monkeypatch, "0.5", 2 * 10 ** 18)                       # miner đòi nhiều hơn: giữ đúng mức họ đòi
    assert r["escrow"] == "2" and "FLOP_OPEN_ATOMS" not in s["env"]
    r, _, s, _ = _floor_run(monkeypatch, "0", 25 * 10 ** 16)                        # tắt: như cũ
    assert r["escrow"] == "0.25"
    assert _floor_run(monkeypatch, "0.5", 25 * 10 ** 16, cap="0.4")[2] is None      # trần thấp hơn sàn: không mở
    for bad in ("abc", "nan", "-1", "inf", ""):
        monkeypatch.setenv("FLOP_DIRECT_MIN_DEPOSIT_FLOP", bad)
        assert fd.min_deposit_flop() == 0
    assert "FLOP_DIRECT_MIN_DEPOSIT_FLOP || '0.5' }}" in open(".github/workflows/agent_cron.yml", encoding="utf-8").read()


def test_a_wallet_short_of_the_deposit_floor_opens_nothing(monkeypatch):
    monkeypatch.setenv("FLOP_DIRECT_FEE_RESERVE", "1.61")
    monkeypatch.setenv("FLOP_DIRECT_FEE_PER_SESSION", "1.4")
    assert _floor_run(monkeypatch, "0.5", 25 * 10 ** 16, balance_fn=lambda a: Decimal("3.4"))[2] is None
    assert _floor_run(monkeypatch, "0.5", 25 * 10 ** 16, balance_fn=lambda a: Decimal("3.6"))[2] is not None


# ---- mở thẳng (01/01): miner ký offer đòi trên trần, mở bằng openChannel với cọc sàn của chain ----

def _bare_env(monkeypatch, n="1", **kw):
    _live_turn_env(monkeypatch)
    for k, v in {"ESCROW_BY_OFFER": "on", "MAX_FLOP": "5", "BARE_OPEN": n, "VIA": "offer", "MIN_SESSION_TURNS": "10", "MT_TURNS_MAX": "156", **kw}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)


def _share(*miners, share=20000, **kw):
    return {fd.KEY: {"miners": {fd._mkey(m): {"ccap": [NOW, 1, 1, 0.5, 3, share], **kw} for m in miners}}}


def test_bare_deposit_is_the_chain_floor_within_the_cap(monkeypatch):
    st = {"ccap": [NOW, 1, 1, 0.5, 3, 20000]}
    assert fd.bare_deposit(st, NOW, "5") is None                                 # mặc định tắt
    _bare_env(monkeypatch)
    assert fd.bare_deposit(st, NOW, "5") == Decimal("3.04")                      # 20000 x 3600 x 4,1336e-8 = 2,976, dư 2%
    assert fd.bare_deposit(st, NOW, "3") is None and fd.bare_deposit({}, NOW, "5") is None and fd.bare_deposit(st, NOW, None) is None
    assert fd.bare_deposit({"ccap": [NOW, 1, 1, 0.5, 3, 64633]}, NOW, "5") is None
    old = {**st, "offer_min": [10.0, NOW]}                                       # giá 10 FLOP nhớ từ trước không còn chặn miner
    assert not fd.over_cap(old, NOW, "5") and fd.over_cap(old, NOW, "3") and fd.over_cap({"offer_min": [10.0, NOW]}, NOW, "5")
    fd.note_ask(st, Decimal(10), NOW, "5")
    assert st["offer_min"][0] == 3.04 and st["offer_bare"] == 1
    fd.note_ask(st, Decimal(1), NOW, "5")
    assert st["offer_min"][0] == 1 and "offer_bare" not in st
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "off")
    assert fd.bare_open_max() == 0


def test_an_offer_above_the_cap_is_opened_without_it(monkeypatch):
    _bare_env(monkeypatch)
    row, seen, logs = offer(min_escrow=10 ** 19, max_turns=1), [], []
    put = fd.OfferRelay.put
    monkeypatch.setattr(fd.OfferRelay, "put", lambda self, m, rows: (seen.append(rows), put(self, m, rows))[1])
    cli = LaunchCLI(channels=(CH,), turns=10)
    r = step(_share(MINER), cli, offers=[row], prompts=["Q?"], log=logs.append)
    s, = cli.sessions()
    assert [s["cmd"][s["cmd"].index(o) + 1] for o in ("--budget-flop", "--max-channel-flop")] == ["3.04", "3.04"], logs
    assert s["env"]["FLOP_OPEN_ATOMS"] == "3040000000000000000" and "FLOP_OFFER_ONLY" not in s["env"]
    assert r["opened"] == 1 and r["escrow"] == "3.04"
    assert seen[-1] == [row]                                                     # SDK nhận đúng offer miner ký, không bị sửa
    assert any("mở thẳng với cọc 3.04 FLOP" in x for x in logs)


def test_offers_within_the_cap_still_use_the_offer(monkeypatch):
    _bare_env(monkeypatch)
    cli = LaunchCLI(channels=(CH,), turns=10)
    row = offer(min_escrow=3 * 10 ** 18, max_turns=1024)
    row["offer"]["maxDuration"] = "3600"
    step(_share(MINER), cli, offers=[row], prompts=["Q?"])
    s, = cli.sessions()
    assert s["env"]["FLOP_OFFER_ONLY"] == "1" and s["cmd"][s["cmd"].index("--max-channel-flop") + 1] == "3"


@pytest.mark.parametrize("n,share,bal", [("0", 20000, None), ("1", 64633, None), ("1", 20000, 3.0)])
def test_no_bare_open_when_off_too_dear_or_unaffordable(monkeypatch, n, share, bal):
    _bare_env(monkeypatch, n, FEE_RESERVE="0", FEE_PER_SESSION="0")
    cli = LaunchCLI(channels=(CH,), turns=10)
    step(_share(MINER, share=share), cli, offers=[offer(min_escrow=10 ** 19)], prompts=["Q?"], **({"balance_fn": lambda a: bal} if bal else {}))
    assert cli.sessions() == []


@pytest.mark.parametrize("par", ["1", "3"])
@pytest.mark.parametrize("n,want", [("1", 1), ("2", 2), ("3", 3)])
def test_bare_opens_are_limited_per_run(monkeypatch, three_miners, n, want, par):
    _bare_env(monkeypatch, n, MAX_PER_RUN="3", PARALLEL=par)
    monkeypatch.setattr(fd, "_sleep", lambda s: None)

    cli, logs = _ParLaunchCLI(turns=10), []
    r = step(_share(MINER, M2, M3), cli, offers_fn=lambda a, mh: [offer(miner=a, min_escrow=10 ** 19, model_hash=mh or MH)], prompts=["a", "b", "c"],
             log=logs.append)
    assert len(cli.sessions()) == r["opened"] == want, logs


def test_slot_watch_accepts_a_bare_miner_above_the_cap():
    rows, asked = {"a": [offer(min_escrow=10 ** 19)], "b": [offer(min_escrow=10 ** 19)]}, []
    monkey = fd.SLOT_WATCH_BATCH
    eps = ["a"] + [f"x{i}" for i in range(monkey)] + ["b"]
    fd.poll_offers(lambda e: (asked.append(e), rows.get(e, []))[1], eps, 1, "5", lambda e: e == "a")
    assert "b" not in asked                                                      # đã có miner mở thẳng được: dừng
    asked.clear()
    fd.poll_offers(lambda e: (asked.append(e), rows.get(e, []))[1], eps, 1, "5")
    assert "b" in asked


def test_sdk_hook_checks_room_and_queue_before_a_bare_open(tmp_path):
    import subprocess
    node = _node()
    assert fd._write_sdk_hook(str(tmp_path))
    (tmp_path / "package.json").write_text('{"type":"module"}')
    (tmp_path / "flop-submitter.js").write_text("""export async function assertFinalizedHeadFresh() {}
export async function signMortal(api, tx, checkpoint, eraPeriod = 64n) {
    const head = await api.rpc.chain.getFinalizedHead();
    await assertFinalizedHeadFresh(api, head, Date.now(), eraPeriod);
    const finalized = 100n;
    const eraBirth = checkpoint?.height ?? finalized;
    return Number(eraPeriod);
}
""", encoding="utf-8")
    (tmp_path / "capacity-reservation.js").write_text("""export async function readMinerCapacity(api, miner) { api.seen = miner; return api.room; }
""", encoding="utf-8")
    (tmp_path / "main.js").write_text("""import { signMortal } from "./flop-submitter.js";
await import("./capacity-reservation.js");
const out = {}, A = "aa".repeat(32), B = "bb".repeat(32);
const id = (h) => ({ toU8a: () => Buffer.from(h, "hex"), toJSON: () => "5" + h.slice(0, 2) });
const bare = (h, n) => [id(h), ...Array(8).fill(0), n, "Standard"];
const px = (call, miner, nonce) => "0x99" + call + miner + nonce;
const registry = { createType: (_t, x) => { const m = x.slice(8, 72), n = x.slice(72);
  return { method: { args: x.slice(4, 8) === "6700" ? bare(m, n) : [{ miner: id(m), nonce: n }] } }; } };
const go = async (k, pool, room) => {
  const c = (i) => ({ callIndex: [0x67, i] });
  const api = { room, registry, tx: { computeChannel: { openChannel: c(0), openChannelWithOffer: c(1), openChannelWithProfiledOffer: c(2) } },
    rpc: { author: { pendingExtrinsics: { raw: async () => pool } },
      chain: { getFinalizedHead: async () => "fin", getHeader: async () => ({ number: 100 }), getBlockHash: async () => "best" } } };
  try { out[k] = [await signMortal(api, { method: { method: "openChannel", args: bare(A, "07") } }, undefined), api.seen]; } catch (e) { out[k] = e.message; }
};
const room = (slots, fits = true) => ({ fits, reason: "fully_reserved", free: 10n * BigInt(slots) + 9n, rate: 10n, block: 9n });
await go("clear", [px("6700", B, "07")], room(1));
await go("full", [], room(0, false));
await go("queued", [px("6700", A, "07"), px("6702", A, "07")], room(2));
await go("room_left", [px("6700", A, "01")], room(2));
console.log(JSON.stringify(out));
""", encoding="utf-8")
    p = subprocess.run([node, "main.js"], cwd=tmp_path, capture_output=True, text=True, timeout=60, env={
        "PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": f"--import={tmp_path}/{fd.FEE_HOOK_FILE}",
        "FLOP_FRESH_HEAD_WAIT_MS": "90000", "FLOP_SIGN_SLOT_MS": "10", "FLOP_ROOM_CHECK_MS": "200"})
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout) == {"clear": [32, "5aa"], "full": "miner capacity is fully_reserved at the best block; not signing",
                                    "queued": "miner capacity is taken by pending opens at the best block; not signing",
                                    "room_left": [32, "5aa"]}, p.stderr


def test_workflow_follows_the_busiest_wallets():
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    for k, v in {"OPEN_PRIORITY_FLOP": "3.1", "BARE_OPEN": "1", "MAX_FLOP": "5"}.items():
        assert re.search(rf" FLOP_DIRECT_{k}: .*vars\.FLOP_DIRECT_{k} \|\| '{re.escape(v)}' }}}}", yml), k


# ---- tăng tốc (01/01): dồn gần cả ví vào một phiên một lượt ----

def _boost(monkeypatch, on="on", group=""):
    for k in fd.BOOST_ENV:
        monkeypatch.setenv(k, os.environ.get(k, ""))                             # để monkeypatch trả lại sau khi apply_boost đè
    _bare_env(monkeypatch)
    for k, v in {"BOOST": on, "BOOST_MINERS": group, "LONG_MINERS": "5Oldgrp1", "FEE_RESERVE": "0.02", "FEE_PER_SESSION": "1.2",
                 "OPEN_PRIORITY_FLOP": "0.9"}.items():
        monkeypatch.setenv(f"FLOP_DIRECT_{k}", v)
    return fd.apply_boost()


def test_boost_puts_the_whole_wallet_into_one_single_turn_session(monkeypatch):
    assert _boost(monkeypatch) is True and fd.mt_turns() == 1 and fd.long_miners() == ("5Oldgrp1",)
    row, logs, cli = offer(min_escrow=3 * 10 ** 18, max_turns=1024), [], LaunchCLI(channels=(CH,), turns=1)
    row["offer"]["maxDuration"] = "3600"
    r = step(_share(MINER), cli, offers=[row], prompts=["Q?"], log=logs.append, balance_fn=lambda a: Decimal("16.78"))
    s, = cli.sessions()
    assert r["opened"] == 1 and s["cmd"][s["cmd"].index("--max-channel-flop") + 1] == "14.66", logs      # 16,78 - 0,02 - 1,2 - 0,9
    assert s["env"]["FLOP_OPEN_ATOMS"] == "14660000000000000000" and s["env"]["FLOP_MT_TURNS"] == "1"


def test_boost_opens_bare_when_the_offer_is_above_the_wallet(monkeypatch):
    _boost(monkeypatch)
    cli = LaunchCLI(channels=(CH,), turns=1)
    step(_share(MINER), cli, offers=[offer(min_escrow=23 * 10 ** 18)], prompts=["Q?"], balance_fn=lambda a: Decimal("16.78"))
    s, = cli.sessions()
    assert s["cmd"][s["cmd"].index("--max-channel-flop") + 1] == "14.66" and "FLOP_OFFER_ONLY" not in s["env"]


@pytest.mark.parametrize("day,want", [("10000", "2000"), ("25", "25")])
def test_boost_never_passes_the_session_or_daily_cap(monkeypatch, day, want):
    _boost(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_MAX_PER_DAY", day)
    cli = LaunchCLI(channels=(CH,), turns=1)
    step(_share(MINER), cli, offers=[offer(min_escrow=3 * 10 ** 18)], prompts=["Q?"], balance_fn=lambda a: Decimal("5000"))
    s, = cli.sessions()
    assert s["cmd"][s["cmd"].index("--max-channel-flop") + 1] == want


def test_boost_off_keeps_every_normal_setting(monkeypatch):
    assert _boost(monkeypatch, "off", "5Newgrp1") is False
    assert os.environ["FLOP_DIRECT_MAX_FLOP"] == "5" and fd.mt_turns() == 10 and fd.long_miners() == ("5Oldgrp1",)
    assert _boost(monkeypatch, "on", "5Newgrp1") is True and fd.long_miners() == ("5Newgrp1",)


def test_workflow_boost_group_has_known_endpoints():
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    val = lambda k: re.search(rf" FLOP_DIRECT_{k}: .*?\|\| '([^']*)'", yml).group(1)
    pool = val("MINERS") + ";" + val("MINERS_MORE")
    assert val("BOOST") in ("on", "off") and val("BOOST_MINERS").split()
    assert all(re.search(rf"\b{p}\w+ https://", pool) for p in val("BOOST_MINERS").split())


def test_a_bare_open_pins_the_key_from_the_signed_offer(monkeypatch):
    """01/01 10:49Z: offer hết hạn lúc mở, SDK mất khoá của miner ("no miner-signed offer or pinned enclave key") sau 86 s chờ vô ích."""
    _bare_env(monkeypatch)
    row = offer(min_escrow=10 ** 19)
    row["offer"]["enclaveKey"] = "0x" + "AB" * 32
    cli = LaunchCLI(channels=(CH,), turns=10)
    step(_share(MINER), cli, offers=[row], prompts=["Q?"])
    s, = cli.sessions()
    assert s["cmd"][s["cmd"].index("--enclave-key") + 1] == "0x" + "ab" * 32 and "FLOP_OFFER_WAIT_MS" not in s["env"]
    cli = LaunchCLI(channels=(CH,), turns=10)
    fits = offer(min_escrow=3 * 10 ** 18, max_turns=1024)
    fits["offer"]["maxDuration"] = "3600"
    step(_share(MINER), cli, offers=[fits], prompts=["Q?"])                     # mở bằng offer: như cũ
    s, = cli.sessions()
    assert "--enclave-key" not in s["cmd"] and s["env"]["FLOP_OFFER_WAIT_MS"] == str(fd.OFFER_WAIT_MS)


def test_offer_enclave_key_takes_only_the_miners_own_newest_key():
    def row(key, exp, miner=MINER):
        r = offer(miner=miner)
        r["offer"].update(enclaveKey=key, expiry=exp)
        return r
    a, b = "0x" + "aa" * 32, "0x" + "bb" * 32
    assert fd.offer_enclave_key([row(a, "5"), row(b, "9"), row("0x" + "cc" * 32, "99", M2)], MINER) == b
    assert fd.offer_enclave_key([row("0x12", "9"), row(None, "9"), row(a, "x"), {}, None, {"offer": 3}], MINER) == a
    assert fd.offer_enclave_key(None, MINER) == fd.offer_enclave_key([row("--x", "1")], MINER) == ""


def _learned(st):
    st[fd.KEY]["cat_seen_since"] = NOW - fd.CATALOG_SEEN_SEC - 1
    return st


def test_a_full_miner_seen_in_the_catalog_is_remembered(monkeypatch, three_miners):
    """Miner kín chỗ không tới bước xét danh mục nên không được ghi là có giá: một lần đọc thiếu là mất miner 24 giờ."""
    st = _learned(_full_group())
    _long_first(monkeypatch, st, catalog_fn=lambda model: [MINER, M2, M3])
    assert st[fd.KEY]["cat_seen"][fd._mkey(M2)] == NOW
    got, *_ = _long_first(monkeypatch, {fd.KEY: {**_full_group()[fd.KEY], "cat_seen_since": 1, "cat_seen": st[fd.KEY]["cat_seen"]}},
                          now=NOW, free_at=100, catalog_fn=lambda model: [MINER])
    assert got == [M2]


def test_a_full_miner_missing_from_one_catalog_read_is_checked_again(monkeypatch, three_miners):
    """01/01 10:47Z: 3 miner tốt nhất vắng giá đúng lúc nhìn, bot nhớ cho cả lượt rồi nghỉ sau 1,5 phút thay vì canh 8 phút."""
    reads = []

    def cat(model):
        reads.append(1)
        return [MINER] if len(reads) < 12 else [MINER, M2]
    got, asked, logs, _ = _long_first(monkeypatch, _learned(_full_group()), free=("m1", "m3"), free_at=100, catalog_fn=cat)
    assert got == [M2] and len(reads) >= 12 and asked[0][0] > 3, (got, asked[:3], logs)
    got, asked, logs, _ = _long_first(monkeypatch, _learned(_full_group()), free=("m1", "m2", "m3"), catalog_fn=lambda model: [MINER])
    assert got == [] and asked == [], (got, asked)                              # vắng giá mãi: không xin offer, không canh vô hạn
    assert any(M2[:8] in x and "chờ giá trở lại" in x for x in logs), logs


def _reservations(*rows):
    """SCALE Vec<{channelId, rateGnPerSec u64, lapsesAt u32}>."""
    n = len(rows) << 2
    head = bytes([n]) if len(rows) < 64 else (n | 1).to_bytes(2, "little")
    return "0x" + (head + b"".join(b"\x07" * 32 + r.to_bytes(8, "little") + e.to_bytes(4, "little") for r, e in rows)).hex()


def _chain(raw, block=100):
    calls = []

    def call(method, params):
        calls.append((method, params))
        return raw if method == "state_getStorage" else {"number": hex(block)}
    call.calls = calls
    return call


def test_chain_reserved_reads_the_capacity_held_right_now():
    nodus = "5EyqNiBM2VnwLzVyJ34oP22Kb3XWkmciBqZJtn757EdxR2tw"
    call = _chain(_reservations((5562, 101), (5562, 100), (30, 500)))
    assert fd.chain_reserved(call, nodus) == 5592                                # chỗ hết hạn ở block 100 không còn tính
    assert call.calls[0][1] == ["0x130ba67ef498736437f36679a246a754b9293717e522de6a6ee9f47d28822524b66a20e4d145f23c169eb09ac4962633"
                                "80fdc7f404511fa33dae39b9bdeaa0e95078e90347103c437e691c9b0005b076"]      # khoá lưu trữ đọc từ chain thật 01/01
    assert fd.chain_reserved(_chain(_reservations(*[(1, 200)] * 70)), nodus) == 70
    assert fd.chain_reserved(_chain(None), nodus) == fd.chain_reserved(_chain("0x00"), nodus) == 0
    for bad in ("0x", "0x0401", _reservations((1, 2)) + "00", "0x03ff"):
        with pytest.raises(ValueError):
            fd.chain_reserved(_chain(bad), nodus)
    with pytest.raises(ValueError):
        fd.chain_reserved(_chain(None), "abc")


KEY1 = "0x" + "cd" * 32


def _no_route(monkeypatch, used, st=None, watch="0", why="HTTP 404", bal="16.78", boost=False, **kw):
    """Một miner trả `why` khi xin offer; `used(i)` = công suất đang giữ ở lần đọc chain thứ i. -> (CLI, log, số lần xin, state, offer đưa SDK)"""
    _boost(monkeypatch, group=MINER[:8]) if boost else _bare_env(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_SLOT_WATCH_SEC", watch)
    clk, logs, asks, reads, seen = [float(NOW)], [], [], [], []
    monkeypatch.setattr(fd, "_sleep", lambda s: clk.__setitem__(0, clk[0] + s))
    put = fd.OfferRelay.put
    monkeypatch.setattr(fd.OfferRelay, "put", lambda self, m, rows: (seen.append(list(rows)), put(self, m, rows))[1])

    def ask(ep):
        asks.append(ep)
        fd.OFFER_STATUS[ep.rstrip("/")] = why
        return []

    def reserved(miner):
        reads.append(miner)
        v = used(len(reads))
        if isinstance(v, Exception):
            raise v
        return v
    st = st or _share(MINER, cap=100000.0, ekey=[KEY1, MH])
    st[fd.KEY]["image"] = fd.DEFAULT_IMAGE                                       # không thì "image CLI mới" xoá hết giờ nghỉ
    cli = LaunchCLI(channels=(CH,), turns=10)
    step(st, cli, offers=[], prompts=["Q?"], log=logs.append, clock=lambda: clk[0], request_offer_fn=ask, watch_offer_fn=ask,
         chain_reserved_fn=reserved, balance_fn=lambda a: Decimal(bal), **kw)
    return cli, logs, asks, st, seen


def test_a_miner_without_an_offer_route_is_opened_from_chain_room(monkeypatch):
    """01/01 10:59Z: 5EyqNiBM trả 404 nên bị nghỉ 6 giờ, trong khi ví khác mở thẳng ở đó 77 kênh mỗi giờ."""
    cli, logs, asks, st, seen = _no_route(monkeypatch, lambda i: 80000)
    s, = cli.sessions()
    assert s["cmd"][s["cmd"].index("--enclave-key") + 1] == KEY1, logs
    assert s["cmd"][s["cmd"].index("--max-channel-flop") + 1] == "3.04" and "FLOP_OFFER_ONLY" not in s["env"]
    assert len(asks) == 1 and seen and all(r == [] for r in seen)                # dòng đọc từ chain không đưa cho SDK như offer
    assert any("còn chỗ trên chain — mở thẳng với cọc 3.04" in x for x in logs) and not any("ký offer" in x for x in logs)


def test_a_full_miner_without_an_offer_route_is_watched_on_chain(monkeypatch):
    cli, logs, asks, st, _ = _no_route(monkeypatch, lambda i: 80001 if i < 5 else 80000, watch="60")
    assert len(cli.sessions()) == 1 and len(asks) == 1, logs
    cli, logs, asks, st, _ = _no_route(monkeypatch, lambda i: 80001, watch="60")
    assert cli.sessions() == [] and st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_why"] == fd.BUSY_WHY, logs
    cli, *_ = _no_route(monkeypatch, lambda i: OSError("rpc"), watch="60")
    assert cli.sessions() == []                                                  # không đọc được chain: không mở


@pytest.mark.parametrize("bad", [{"ekey": None}, {"ekey": [KEY1, "0x" + "99" * 32]}, {"cap": None}, {"ccap": [NOW, 1, 1, 0.5, 3, 64633]}])
def test_no_route_miner_rests_when_it_cannot_be_opened_bare(monkeypatch, bad):
    m = {"cap": 100000.0, "ekey": [KEY1, MH], **bad}
    monkeypatch.setenv("FLOP_DIRECT_MODEL_HASH", MH)
    cli, logs, asks, st, _ = _no_route(monkeypatch, lambda i: 0, _share(MINER, **m))
    assert cli.sessions() == [] and st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_until"] > NOW, logs


def test_old_404_rest_is_lifted_only_when_the_chain_can_be_used(monkeypatch):
    rest = {"wait_until": NOW + 9000, "wait_why": fd.NO_ROUTE_WHY, "cap": 100000.0}
    assert len(_no_route(monkeypatch, lambda i: 0, _share(MINER, ekey=[KEY1, MH], **rest))[0].sessions()) == 1
    assert _no_route(monkeypatch, lambda i: 0, _share(MINER, **rest))[0].sessions() == []
    other = {**rest, "wait_why": "lý do khác"}
    assert _no_route(monkeypatch, lambda i: 0, _share(MINER, ekey=[KEY1, MH], **other))[0].sessions() == []


def test_a_miner_with_an_offer_route_never_uses_chain_rows(monkeypatch):
    cli, logs, asks, st, _ = _no_route(monkeypatch, lambda i: 0, why="no free capacity")
    assert cli.sessions() == [] and st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_why"] == fd.BUSY_WHY


def _boost_group(monkeypatch, used, **kw):
    """Như _no_route nhưng miner thuộc nhóm tăng tốc và CÓ đường xin offer."""
    return _no_route(monkeypatch, used, boost=True, **kw)


def test_boost_opens_from_chain_room_when_the_miner_says_it_is_full(monkeypatch):
    """02/01: 72/90 phiên từ 10 FLOP của nhóm mở thẳng; bot chờ miner ký nên cả giờ không có chỗ."""
    full = "HTTP 503 no free capacity for another offer"
    cli, logs, asks, st, seen = _boost_group(monkeypatch, lambda i: 80000, why=full)
    s, = cli.sessions()
    assert s["cmd"][s["cmd"].index("--enclave-key") + 1] == KEY1 and "FLOP_OFFER_ONLY" not in s["env"], logs
    assert s["cmd"][s["cmd"].index("--max-channel-flop") + 1] == "14.66" and all(r == [] for r in seen)
    cli, logs, asks, *_ = _boost_group(monkeypatch, lambda i: 80001 if i < 5 else 80000, why=full, watch="60")
    assert len(cli.sessions()) == 1 and len(asks) == 4, logs                     # mỗi vòng xem chain trước, chưa có chỗ thì hỏi miner


@pytest.mark.parametrize("why,used", [('HTTP 503 {"error":"miner_temporarily_paused"}', 0),
                                      ("HTTP 503 no free capacity", 80001), ("HTTP 503 no free capacity", OSError("rpc"))])
def test_boost_never_opens_bare_at_a_paused_or_full_miner(monkeypatch, why, used):
    cli, logs, asks, st, _ = _boost_group(monkeypatch, lambda i: used, why=why, watch="30")
    assert cli.sessions() == [], logs
    if "capacity" in why:
        assert st[fd.KEY]["miners"][fd._mkey(MINER)]["wait_why"] == fd.BUSY_WHY


@pytest.mark.parametrize("ready", ["", "info-proof không trả lời (URLError)"])
def test_boost_watches_a_slow_miner_on_chain_and_opens_it_only_when_it_proves_ready(monkeypatch, ready):
    """02/01 10:27Z: 5G6A3jc7 trả lời chậm 3 lần thì bị thôi canh, trong khi 13 kênh mở ở đó trong 17 phút sau."""
    cli, logs, asks, st, _ = _boost_group(monkeypatch, lambda i: 80001 if i < 12 else 80000, why="lỗi kết nối ReadTimeout", watch="90",
                                          ready_fn=lambda m: ready)
    assert len(cli.sessions()) == (0 if ready else 1), logs
    assert not any("thôi canh" in x for x in logs) and len(asks) <= 3            # không trả lời: hỏi thưa, chủ yếu xem chain


@pytest.mark.parametrize("boost,opened", [("on", True), ("off", False)])
def test_boost_asks_a_slow_miner_again_in_the_same_run(monkeypatch, three_miners, boost, opened):
    """02/01 11:10Z: 5G6A3jc7 trả lời info-proof sau 7,1 s nên bị nghỉ 30 phút, lỡ cả lượt."""
    monkeypatch.setenv("FLOP_DIRECT_BOOST", boost)
    n, slow = [], "info-proof trả lời chậm 7.1s > 5s (miner đang bận)"
    got, asked, logs, _ = _long_first(monkeypatch, {}, free=("m2",), ready_fn=lambda m: slow if m["miner"] == M2 and not n.append(1) and len(n) < 3 else "")
    assert (M2 in got) is opened, logs


def test_capacity_reader_reads_the_group_first_and_flushes_before_exit():
    """02/01: 5HK1uwwn, 5HTLihec, 5HVRysNb ở cuối danh sách nên lượt nào cũng thiếu công suất, không mở thẳng được."""
    src = open(fd.CHAIN_CAPS_JS, encoding="utf-8").read()
    assert src.index("miners.sort(") < src.index("const one = async") and src.index('process.stdout.write("", r)') < src.rindex("process.exit(0)")


@pytest.mark.parametrize("group,share,bare", [(True, 20000, True), (False, 20000, False), (True, 0, False)])
def test_boost_falls_back_to_a_bare_open_when_the_signed_offer_expires(monkeypatch, group, share, bare):
    """02/01 08:33Z: 5EoCfs2L ký offer, offer hết hạn lúc mở, miner không ký lại -> mất chỗ dù chain còn chỗ."""
    _boost(monkeypatch, group=MINER[:8]) if group else _bare_env(monkeypatch, MAX_FLOP="20")
    row, cli = offer(min_escrow=3 * 10 ** 18, max_turns=1024), LaunchCLI(channels=(CH,), turns=10)
    row["offer"].update(maxDuration="3600", enclaveKey=KEY1)
    step(_share(MINER, share=share), cli, offers=[row], prompts=["Q?"], balance_fn=lambda a: Decimal("16.78"))
    s, = cli.sessions()
    assert ("--enclave-key" in s["cmd"]) is bare and ("FLOP_OFFER_ONLY" not in s["env"]) is bare
    assert ("FLOP_OFFER_WAIT_MS" not in s["env"]) is bare


def test_an_unaffordable_chain_miner_is_not_opened(monkeypatch):
    assert _no_route(monkeypatch, lambda i: 0, bal="3")[0].sessions() == []


def test_chain_caps_keep_the_enclave_key_for_group_miners_only(monkeypatch):
    _bare_env(monkeypatch)
    monkeypatch.setenv("FLOP_DIRECT_LONG_MINERS", MINER[:8])
    got = {}
    fd.read_chain_caps([MINER, M2], run=lambda cmd, env, t: got.update(env=env, cmd=cmd) or "")
    assert got["env"]["CAPS_KEYS"] == MINER and "CAPS_KEYS" in got["cmd"]
    g = {}
    row = {"cap": "100", "free": "50", "rate": "10", "live": True, "fits": True, "n": 5}
    fd.apply_chain_caps(g, {MINER: {**row, "key": KEY1, "model": MH}, M2: {**row, "key": "0x12", "model": MH}}, NOW)
    assert g["miners"][fd._mkey(MINER)]["ekey"] == [KEY1, MH.lower()] and "ekey" not in g["miners"][fd._mkey(M2)]
    monkeypatch.setenv("FLOP_DIRECT_BARE_OPEN", "0")
    fd.read_chain_caps([MINER], run=lambda cmd, env, t: got.update(env=env) or "")
    assert got["env"]["CAPS_KEYS"] == ""


def test_workflow_daily_caps_are_ten_thousand():
    """Biến repo FLOP_DIRECT_MAX_PER_DAY = 3000 (giá trị cũ) không được đè trần mới; trần chung không được thấp hơn."""
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    got = {k: re.search(rf"^ +{k}: (.*)$", yml, re.M).group(1) for k in ("FLOP_DIRECT_MAX_PER_DAY", "FLOP_MAX_SPEND_PER_DAY")}
    assert "!= '3000' &&" in got["FLOP_DIRECT_MAX_PER_DAY"] and all("|| '10000' }}" in v for v in got.values())


def _sized(n, flop, pay="PAID", status="settled", start=0, age=3700):
    return [{**r, "escrow": str(int(flop * 10 ** 18))} for r in _paid_rows(n, pay, status, age, start)]


def test_boost_rates_miners_by_large_deposits_only(monkeypatch, three_miners):
    """01/01: bốn máy r2d2 trả tốt kênh nhỏ nhưng hoàn 83/110 kênh từ 10 FLOP; tăng tốc mà chấm theo mọi kênh thì dồn cả ví vào đó."""
    _boost(monkeypatch, group=f"{MINER} {M2}")
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    hist = {MINER: _sized(60, 1) + _sized(30, 20, "REFUNDED", "timedout", 100, 4000),            # nhỏ thì trả, lớn thì hoàn
            M2: _sized(40, 1, "REFUNDED", "timedout") + _sized(35, 20, start=100, age=4000), M3: _sized(40, 20)}
    # Số liệu lưu từ trước (chấm theo mọi kênh) nói MINER tốt, M2 chưa có.
    st = _share(MINER, M2, M3)
    st[fd.KEY]["miners"][fd._mkey(MINER)]["stab"] = {"at": NOW - 60, "net": ms_net(hist[MINER][:60]), "read": NOW - 60}
    logs, asked, cli = [], [], LaunchCLI(channels=(CH,), turns=1)
    step(st, cli, log=logs.append, prompts=["Q?"], balance_fn=lambda a: Decimal("25"), miner_history_fn=lambda a, low=0: asked.append(low) or hist[a],
         offers_fn=lambda a, mh: [offer(miner=a, min_escrow=3 * 10 ** 18, model_hash=mh or MH)])
    s, = cli.sessions()
    assert M2 in s["cmd"] and MINER not in s["cmd"], logs
    assert st[fd.KEY]["miners"][fd._mkey(M2)]["stab"]["min"] == fd.BOOST_RATE_MIN_FLOP
    assert fd.BOOST_RATE_MIN_FLOP in asked                    # lịch sử phải đọc đủ kênh cỡ này


def test_history_is_read_until_it_has_enough_channels_of_the_rated_size():
    """02/01 13:56Z: 5G6A3jc7 đủ 60 kênh mọi cỡ ở trang 1 nhưng chỉ 18 kênh từ 10 FLOP -> "ít mẫu", mất phiên chuẩn bị sẵn."""
    rows = _sized(70, 1) + _sized(59, 20, start=100)
    assert fd.history_enough(rows, NOW) and not fd.history_enough(rows, NOW, 10)
    assert fd.history_enough(rows + _sized(1, 20, start=300), NOW, 10)
    assert not fd.history_enough(rows + _sized(5, 20, start=300, age=600), NOW, 10)          # kênh mới mở chưa tính


def ms_net(rows):
    import miner_stability
    return miner_stability.net_stats(rows, NOW)


def test_boost_does_not_open_on_ratings_made_from_small_deposits(monkeypatch, three_miners):
    _boost(monkeypatch, group=MINER)
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "stable")
    st = _share(MINER)
    st[fd.KEY]["miners"][fd._mkey(MINER)]["stab"] = {"at": NOW - 60, "net": ms_net(_sized(60, 1)), "read": NOW - 60}

    def down(a, low=0):
        raise OSError("explorer")
    cli = LaunchCLI(channels=(CH,), turns=1)
    step(st, cli, prompts=["Q?"], balance_fn=lambda a: Decimal("25"), miner_history_fn=down, offers=[offer(min_escrow=3 * 10 ** 18)])
    assert cli.sessions() == []


def test_deposits_from_ignores_rows_it_cannot_read():
    rows = [{"escrow": str(10 * 10 ** 18)}, {"escrow": str(10 * 10 ** 18 - 1)}, {"escrow": None}, {}, None, {"escrow": "x"}]
    assert fd.deposits_from(rows, 10) == rows[:1] and fd.deposits_from(None, 10) == []
