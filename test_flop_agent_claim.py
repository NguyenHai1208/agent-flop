import json
import pytest
"""Làn agent của faucet testnet (flop_agent_claim): kiểm mạng trước khi ký, đúng chuỗi ký, giữ nonce khi chưa có
kết quả cuối, thử bản <Bytes> đúng một lần, không gõ lặp khi bị từ chối."""
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

import flop_agent_claim as fac

KEY = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
ADDR = "5CFP215CEbCtDduwG1Nzu5rmYXKfHc47wSATUi1oRvrkQnUP"
GEN = fac.DEFAULT_GENESIS
NOW = 1_795_600_000.0


@pytest.fixture(autouse=True)
def _no_slot(monkeypatch):
    """Các test cũ dùng NOW bất kỳ: tắt lịch khung giờ; test khung giờ tự bật lại."""
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", "off")
    monkeypatch.setenv("FLOP_FAUCET_ASYNC", "on")          # test xin bất đồng bộ; test cách gửi thường tự tắt
CHAIN = {"network": "testnet", "genesisHash": GEN}
LIMITS = {"faucet": {"status": "open", "agent": {"claimPath": "/v1/testnet/agent-claims", "grantFlop": 10}}}


def _get(chain=CHAIN, limits=LIMITS, calls=None):
    def g(url):
        if calls is not None:
            calls.append(url)
        return (200, chain) if url.endswith("/chain") else (200, limits)
    return g


def _post(responses, sent):
    it = iter(responses)

    def p(url, body):
        sent.append((url, body))
        st, data, hdr = next(it)
        return st, data, hdr or {}
    return p


def _verify(sig_hex, msg):
    Ed25519PublicKey.from_public_bytes(KEY.public_key().public_bytes_raw()).verify(bytes.fromhex(sig_hex[2:]), msg)


def test_off_by_default(monkeypatch):
    monkeypatch.delenv("FLOP_FAUCET_AGENT_CLAIM", raising=False)
    assert fac.enabled() is False


def test_claim_signs_exact_official_message_and_waits_for_spend_before_reclaiming():
    sent = []
    ok = (200, {"success": True, "amount": 10, "tier": "anon_agent", "txHash": "0xabc", "status": "included"}, None)
    rec, out, alert = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([ok], sent))
    assert out == "claimed" and "10 FLOP" in alert
    url, body = sent[0]
    assert url == "https://faucet.flop.network/v1/testnet/agent-claims"
    assert set(body) == {"address", "nonce", "signature"} and body["address"] == ADDR
    assert body["nonce"] == str(int(NOW * 1000))
    _verify(body["signature"], f"flop-faucet-agent/v1|{GEN}|{ADDR}|{body['nonce']}".encode())
    assert rec["nonce"] is None and rec["next_ts"] == int(NOW) + fac.REFILL_POLL_SEC and rec["claims"][-1]["tx"] == "0xabc"
    assert rec["at"] == int(NOW)
    # Chưa chi đủ phần vừa cấp (luật 11/12): không gọi mạng.
    calls = []
    rec2, out2, _ = fac.run_step(rec, KEY, ADDR, NOW + 1200, _get(calls=calls), _post([], []), spent_since=0.3)
    assert out2 == "wait" and calls == []
    # Đã chi đủ: xin lại ngay.
    sent2 = []
    rec3, out3, _ = fac.run_step(rec, KEY, ADDR, NOW + 3600, _get(), _post([ok], sent2), spent_since=8.5)
    assert out3 == "claimed" and len(sent2) == 1


def test_wrong_network_or_genesis_never_signs():
    for chain in ({"network": "devnet", "genesisHash": GEN}, {"network": "testnet", "genesisHash": "0x99c1"}):
        sent = []
        rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(chain=chain), _post([], sent))
        assert out.startswith("chain-mismatch") and sent == [] and rec["next_ts"] == int(NOW) + 3600


def test_closed_or_low_balance_faucet_waits_without_posting():
    sent = []
    lim = {"faucet": {"status": "low_balance", "agent": {"claimPath": "/v1/testnet/agent-claims"}}}
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(limits=lim), _post([], sent))
    assert out == "faucet-closed:low_balance" and sent == []


def test_retry_later_keeps_the_same_nonce():
    sent = []
    busy = (503, {"success": False, "reason": "indexer_unavailable", "retryAfterSeconds": 60}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([busy], sent))
    assert out.startswith("retry:503") and rec["nonce"] == sent[0][1]["nonce"] and rec["next_ts"] == int(NOW) + 60
    ok = (200, {"success": True, "amount": 10, "txHash": "0x1"}, None)
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW + 400, _get(), _post([ok], sent))
    assert out == "claimed" and sent[1][1]["nonce"] == sent[0][1]["nonce"]


def test_network_error_keeps_nonce():
    def boom(url, body):
        raise TimeoutError()
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), boom)
    assert out == "error-post:TimeoutError" and rec["nonce"] and rec["next_ts"] == int(NOW) + fac.NETWORK_RETRY


def test_bad_signature_tries_bytes_wrapper_once_then_pauses():
    sent = []
    bad = (401, {"success": False, "reason": "claim_signature_invalid", "error": "Sign the claim"}, None)
    rec, out, alert = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([bad, bad], sent))
    assert out == "sig-unsupported" and len(sent) == 2 and alert
    n0, n1 = sent[0][1]["nonce"], sent[1][1]["nonce"]
    assert int(n1) > int(n0)                                     # nonce mới sau kết quả cuối
    _verify(sent[0][1]["signature"], f"flop-faucet-agent/v1|{GEN}|{ADDR}|{n0}".encode())
    _verify(sent[1][1]["signature"], f"<Bytes>flop-faucet-agent/v1|{GEN}|{ADDR}|{n1}</Bytes>".encode())
    assert rec["next_ts"] == int(NOW) + fac.SIG_FAIL_PAUSE


def test_wrapped_variant_is_remembered_after_it_works():
    sent = []
    bad = (401, {"success": False, "reason": "claim_signature_invalid"}, None)
    ok = (200, {"success": True, "amount": 10, "txHash": "0x2"}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([bad, ok], sent))
    assert out == "claimed" and rec["variant"] == "wrapped"
    sent2 = []
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW + 2 * 86400, _get(), _post([ok], sent2))
    n = sent2[0][1]["nonce"]
    _verify(sent2[0][1]["signature"], f"<Bytes>flop-faucet-agent/v1|{GEN}|{ADDR}|{n}</Bytes>".encode())


def test_refusal_backs_off_and_alerts_only_once_per_reason():
    sent = []
    no = (403, {"success": False, "reason": "rollover_requires_spend", "error": "Spend your last grant first"}, None)
    rec, out, alert = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([no], sent))
    assert out == "refused:403:rollover_requires_spend" and alert and rec["nonce"] is None
    assert rec["next_ts"] == int(NOW) + fac.REFUSE_MIN
    rec, out, alert = fac.run_step(rec, KEY, ADDR, NOW + fac.REFUSE_MIN, _get(), _post([no], sent))
    assert alert is None


def test_429_without_wait_backs_off_an_hour_and_respects_retry_after():
    sent = []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([(429, {"reason": "ip_limit"}, None)], sent))
    assert rec["next_ts"] == int(NOW) + 3600
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(),
                               _post([(429, {"reason": "ip_limit"}, {"Retry-After": "7200"})], sent))
    assert rec["next_ts"] == int(NOW) + 7200


def test_absurd_amount_is_not_recorded_as_a_number():
    sent = []
    ok = (200, {"success": True, "amount": 10 * 10**18, "txHash": "0x3"}, None)
    rec, out, alert = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([ok], sent))
    assert out == "claimed" and rec["claims"][-1]["amount"] is None and "nhận ? FLOP" in alert


def test_step_is_wired_and_state_is_durable(monkeypatch):
    import agent_cron as ac
    assert "testnet_claim" in ac.DURABLE_STATE_KEYS
    monkeypatch.delenv("FLOP_FAUCET_AGENT_CLAIM", raising=False)
    assert ac.testnet_claim_step({}, KEY) == "off"
    monkeypatch.setenv("FLOP_FAUCET_AGENT_CLAIM", "on")
    monkeypatch.setenv("FLOP_FAUCET_ENABLED", "on")
    assert ac.faucet_step({}, KEY, "did:key:x") == "agent-claim-lane"      # không gửi đường /fund cũ


# --- faucet trả lỗi nhưng đã chuyển tiền (testnet 26/11: 502 mà vẫn có 10 FLOP lúc 19:25Z) ------------------

OTHER = "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw"
TEN = "10,000,000,000,000,000,000"


def _batch(ts, dest=ADDR, value=TEN, sender=OTHER, success=True, h="0xfeed"):
    calls = [{"args": {"dest": {"Id": "5FRACSaeCy7FUT5pojwtfWoKVFjSLDFp1XmGJ7mYk88WUU71"}, "value": TEN},
              "method": "transferKeepAlive", "section": "balances"},
             {"args": {"dest": {"Id": dest}, "value": value}, "method": "transferKeepAlive", "section": "balances"}]
    return {"hash": h, "method": "batchAll", "section": "utility", "sender": sender, "params": [calls],
            "success": success, "timestamp": str(int(ts * 1000))}


def test_incoming_grants_reads_batched_and_direct_transfers_to_us_only():
    direct = {"hash": "0xd1", "method": "transferKeepAlive", "section": "balances", "sender": OTHER,
              "params": [{"Id": ADDR}, "2,500,000,000,000,000,000"], "success": True, "timestamp": str(int(NOW * 1000))}
    own = dict(_batch(NOW), sender=ADDR, hash="0xown")
    failed = _batch(NOW, success=False, h="0xbad")
    others = _batch(NOW, dest=OTHER, h="0xoth")
    gs = fac.incoming_grants([_batch(NOW), direct, own, failed, others, "junk"], ADDR)
    assert [(g["tx"], g["amount"]) for g in gs] == [("0xfeed", 10.0), ("0xd1", 2.5)]


def _retry502():
    return (502, None, None)


def test_502_but_paid_on_chain_is_recorded_and_waits_for_spend():
    sent = []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([_retry502()], sent))
    assert out.startswith("retry:502") and rec["nonce"]
    paid_at = NOW + 120
    calls = []
    rec2, out2, alert = fac.run_step(rec, KEY, ADDR, NOW + 1000, _get(calls=calls), _post([], []),
                                     grants_fn=lambda a: [_batch(paid_at)])
    assert out2 == "claimed-onchain" and "10 FLOP" in alert and calls == []
    assert rec2["nonce"] is None and rec2["last_ok_ts"] == int(paid_at)
    assert rec2["next_ts"] == int(NOW + 1000) + fac.REFILL_POLL_SEC and rec2["claims"][-1]["tx"] == "0xfeed"
    rec3, out3, _ = fac.run_step(rec2, KEY, ADDR, NOW + 1500, _get(), _post([], []),
                                 grants_fn=lambda a: [_batch(paid_at)], spent_since=0.0)
    assert out3 == "wait"
    # Cổng "chưa chi" chỉ giữ tối đa 30 phút sau lần cấp: quá thì vẫn gửi, faucet tự quyết
    # (ghi nhận cấp tiền nhầm từng làm agent ngừng xin cả tiếng khi ví không còn gì để chi).
    sent4 = []
    rec4, out4, _ = fac.run_step(rec2, KEY, ADDR, paid_at + fac.SPEND_GATE_MAX_SEC + 60, _get(), _post([_retry502()], sent4),
                                 grants_fn=lambda a: [_batch(paid_at)], spent_since=0.0)
    assert out4 != "wait" and len(sent4) == 1


def test_grant_older_than_the_pending_nonce_or_already_known_is_ignored():
    sent = []
    rec, _, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([_retry502()], sent))
    sent2 = []
    rec2, out2, _ = fac.run_step(rec, KEY, ADDR, NOW + 1000, _get(), _post([_retry502()], sent2),
                                 grants_fn=lambda a: [_batch(NOW - 3 * 3600)])
    assert out2.startswith("retry:502") and sent2[0][1]["nonce"] == rec["nonce"]        # vẫn giữ nonce


def test_grant_lookup_error_falls_back_to_posting():
    rec, _, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([_retry502()], []))

    def boom(a):
        raise RuntimeError("explorer down")
    sent = []
    _, out, _ = fac.run_step(rec, KEY, ADDR, NOW + 1000, _get(), _post([_retry502()], sent), grants_fn=boom)
    assert out.startswith("retry:502") and len(sent) == 1


def test_pending_nonce_is_replaced_after_max_age():
    rec, _, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([_retry502()], []))
    old = rec["nonce"]
    sent = []
    later = NOW + fac.NONCE_MAX_AGE + 60
    fac.run_step(rec, KEY, ADDR, later, _get(), _post([_retry502()], sent), grants_fn=lambda a: [])
    assert sent[0][1]["nonce"] != old and int(sent[0][1]["nonce"]) >= int(later * 1000)


def test_dust_transfer_after_a_502_is_not_taken_as_the_grant():
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([_retry502()], []))
    dust = {"hash": "0xdust", "method": "transferKeepAlive", "section": "balances", "sender": OTHER,
            "params": [{"Id": ADDR}, "1,000,000,000,000,000"], "success": True, "timestamp": str(int((NOW + 60) * 1000))}
    rec2, out2, _ = fac.run_step(rec, KEY, ADDR, NOW + 1000, _get(), _post([_retry502()], []), grants_fn=lambda a: [dust])
    assert out2 != "claimed-onchain" and not rec2.get("last_ok_ts")


def test_grant_pending_then_429_on_the_same_nonce_counts_as_claimed():
    sent = []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([(503, {"reason": "grant_pending"}, None)], sent))
    assert out.startswith("retry:503:grant_pending") and rec["nonce"] and rec["queued"] == rec["nonce"]
    nonce = rec["nonce"]
    rec2, out2, alert = fac.run_step(rec, KEY, ADDR, NOW + 600, _get(), _post([(429, {}, None)], sent))
    assert out2 == "claimed-queued" and sent[1][1]["nonce"] == nonce and rec2["last_ok_ts"] == int(NOW + 600)
    assert rec2["next_ts"] == int(NOW + 600) + fac.REFILL_POLL_SEC and "grant_pending" in alert


def test_429_on_a_fresh_nonce_is_still_a_refusal():
    rec, out, _ = fac.run_step({"queued": "123"}, KEY, ADDR, NOW, _get(), _post([(429, {}, None)], []))
    assert out == "refused:429:" and not rec.get("last_ok_ts")


# --- xin theo đợt khi faucet bận -------------------------------------------------------------------------------------
BUSY = (503, {"success": False, "reason": "faucet_busy", "queue": "busy"}, {"Retry-After": "1"})   # đầy ở edge: giữ nonce


def test_burst_retries_the_same_nonce_then_waits_from_the_start_of_the_burst():
    sent, naps = [], []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([BUSY] * 15, sent), sleep=naps.append, log=lambda *_: None)
    assert len(sent) == 15 and len({b["nonce"] for _, b in sent}) == 1
    assert naps == [20] * 14
    assert out == "retry:503:faucet_busy:burst15" and rec["nonce"] == sent[0][1]["nonce"]
    assert rec["next_ts"] == int(NOW) + fac.DEFAULT_BUSY_WAIT_SEC            # đợt sau bắt đầu 20 phút sau đầu đợt
    rec2, out2, _ = fac.run_step(rec, KEY, ADDR, NOW + 600, _get(), _post([], sent), sleep=naps.append)
    assert out2 == "wait" and len(sent) == 15                              # chưa tới đợt sau: không gửi gì


def test_burst_stops_when_granted_and_keeps_the_nonce_it_was_using():
    sent, naps = [], []
    ok = (200, {"success": True, "amount": 10, "txHash": "0xabc"}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([BUSY, BUSY, ok], sent), sleep=naps.append,
                               log=lambda *_: None)
    assert out == "claimed" and len(sent) == 3 and len({b["nonce"] for _, b in sent}) == 1 and naps == [20, 20]
    assert rec["nonce"] is None and rec["next_ts"] == int(NOW) + fac.REFILL_POLL_SEC


def test_burst_stops_at_a_cloudflare_block_keeping_the_nonce():
    sent, naps = [], []
    edge = (429, None, {"Retry-After": "3600"})
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([BUSY, edge], sent), sleep=naps.append,
                               log=lambda *_: None)
    assert out == "edge-rate-limited:429" and len(sent) == 2
    assert rec["nonce"] == sent[0][1]["nonce"]                             # faucet chưa thấy yêu cầu: giữ nonce
    assert rec["next_ts"] == int(NOW) + fac.DEFAULT_BURST_PAUSE_SEC + 3600 + fac.EDGE_MARGIN_SEC


def test_refusal_inside_a_burst_is_final_and_never_looped():
    sent, naps = [], []
    no = (403, {"success": False, "reason": "agent_daily_cap"}, {"Retry-After": "7200"})
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([BUSY, no], sent), sleep=naps.append,
                               log=lambda *_: None)
    assert out == "refused:403:agent_daily_cap" and len(sent) == 2 and rec["nonce"] is None
    assert rec["next_ts"] == int(NOW) + 7200


def test_long_faucet_wait_ends_the_burst_early():
    sent, naps = [], []
    slow = (503, {"success": False, "reason": "faucet_busy", "retryAfterSeconds": 3000}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([slow], sent), sleep=naps.append, log=lambda *_: None)
    assert len(sent) == 1 and naps == [] and rec["next_ts"] == int(NOW) + 3000


def test_burst_config_is_clamped(monkeypatch):
    monkeypatch.setenv("FLOP_FAUCET_BURST_TRIES", "500")
    monkeypatch.setenv("FLOP_FAUCET_BURST_PAUSE_SEC", "1")
    monkeypatch.setenv("FLOP_FAUCET_BUSY_WAIT_SEC", "60")
    assert fac.burst_config() == (20, 10, 900)
    monkeypatch.setenv("FLOP_FAUCET_BURST_TRIES", "abc")
    assert fac.burst_config()[0] == fac.DEFAULT_BURST_TRIES


def test_without_sleep_one_post_per_run_as_before():
    sent = []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([BUSY], sent))
    assert len(sent) == 1 and out == "retry:503:faucet_busy" and rec["next_ts"] == int(NOW) + 60


def test_new_wallet_drops_the_old_wallets_schedule_and_nonce():
    rec = {"wallet": "5HUnkR5zmDQt82nPNRcmxeUxdQPJMCRfjTLUQywfy7gqvBQM", "next_ts": int(NOW) + 80000,
           "nonce": "123", "claims": [{"tx": "0xold"}]}
    sent = []
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW, _get(), _post([(200, {"txHash": "0xnew", "amount": "1"}, None)], sent),
                               log=lambda *_: None)
    assert sent and sent[0][1]["address"] == ADDR and sent[0][1]["nonce"] != "123"
    assert rec["wallet"] == ADDR and all(c.get("tx") != "0xold" for c in rec["claims"])


def test_same_wallet_keeps_its_schedule():
    rec = {"wallet": ADDR, "next_ts": int(NOW) + 600}
    rec2, out, _ = fac.run_step(rec, KEY, ADDR, NOW, _get(), _post([], []))
    assert out == "wait" and rec2["next_ts"] == int(NOW) + 600


# --- Xin bất đồng bộ (asyncClaims) và các luật faucet_busy / daily_cap / transfer_failed (llms.txt 10/12) ---
ACHAIN = {**CHAIN, "asyncClaims": True}


def _status(responses, seen):
    it = iter(responses)

    def s(url, receipt):
        seen.append((url, receipt))
        st, data, hdr = next(it)
        return st, data, hdr or {}
    return s


def test_async_claim_sends_async_flag_and_polls_with_the_receipt_header():
    sent, seen, naps = [], [], []
    pending = (202, {"status": "pending", "receipt": "rcpt-secret"}, {"Retry-After": "5"})
    rec, out, alert = fac.run_step({}, KEY, ADDR, NOW, _get(chain=ACHAIN), _post([pending], sent), sleep=naps.append,
                                   log=lambda *_: None,
                                   http_status=_status([(202, {"status": "pending"}, {"Retry-After": "7"}),
                                                        (200, {"status": "included", "txHash": "0xfeed",
                                                               "amount": 10}, None)], seen))
    assert sent[0][1]["async"] is True
    assert out == "claimed-async" and naps == [5, 7] and alert and "10" in alert
    assert all(u.endswith(fac.STATUS_PATH) and r == "rcpt-secret" and "rcpt" not in u for u, r in seen)
    assert rec["nonce"] is None and "receipt" not in rec and rec["next_ts"] == int(NOW) + fac.REFILL_POLL_SEC


def test_async_long_wait_is_polled_next_run_without_reposting():
    sent, seen = [], []
    pending = (202, {"status": "pending", "receipt": "r1"}, {"Retry-After": "600"})
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(chain=ACHAIN), _post([pending], sent), sleep=lambda s: None,
                               log=lambda *_: None, http_status=_status([], seen))
    assert out == "async-pending" and rec["receipt"] == "r1" and rec["next_ts"] == int(NOW) + 600 and seen == []
    rec2, out2, _ = fac.run_step(rec, KEY, ADDR, NOW + 601, _get(chain=ACHAIN), _post([], sent), sleep=lambda s: None,
                                 log=lambda *_: None,
                                 http_status=_status([(200, {"status": "finalized", "txHash": "0x1"}, None)], seen))
    assert out2 == "claimed-async" and len(sent) == 1 and len(seen) == 1


def test_async_transfer_failed_signs_a_higher_nonce_next_time():
    sent, seen = [], []
    rec = {"wallet": ADDR, "nonce": "1795600000000", "last_nonce": "1795600000000", "receipt": "r",
           "receipt_at": int(NOW)}
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW, _get(chain=ACHAIN), _post([], sent), log=lambda *_: None,
                               http_status=_status([(502, {"status": "transfer_failed"}, None)], seen))
    assert out == "async-transfer-failed" and rec["nonce"] is None and "receipt" not in rec and sent == []


def test_async_unknown_receipt_reposts_the_same_nonce():
    sent, seen = [], []
    rec = {"wallet": ADDR, "nonce": "1795600000000", "last_nonce": "1795600000000", "receipt": "gone",
           "receipt_at": int(NOW)}
    ok = (200, {"success": True, "amount": 10, "txHash": "0xabc"}, None)
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW, _get(chain=ACHAIN), _post([ok], sent), log=lambda *_: None,
                               http_status=_status([(404, {"error": "unknown receipt"}, None)], seen))
    assert out == "claimed" and sent[0][1]["nonce"] == "1795600000000"


def test_no_async_flag_when_chain_does_not_advertise_it():
    sent = []
    ok = (200, {"success": True, "amount": 10, "txHash": "0xabc"}, None)
    fac.run_step({}, KEY, ADDR, NOW, _get(), _post([ok], sent), log=lambda *_: None,
                 http_status=_status([], []))
    assert "async" not in sent[0][1]


def test_faucet_queue_busy_signs_a_higher_nonce_but_edge_busy_keeps_it():
    sent = []
    inner = (503, {"success": False, "reason": "faucet_busy", "retryAfterSeconds": 900}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([inner], sent), sleep=lambda s: None,
                               log=lambda *_: None)
    assert out.startswith("retry:503:faucet_busy") and rec["nonce"] is None
    rec2, _, _ = fac.run_step(rec, KEY, ADDR, NOW + 1300, _get(), _post([inner], sent), sleep=lambda s: None,
                              log=lambda *_: None)
    assert int(sent[1][1]["nonce"]) > int(sent[0][1]["nonce"])
    edge = (503, {"success": False, "reason": "faucet_busy", "queue": "busy", "retryAfterSeconds": 900}, None)
    rec3, _, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([edge], []), sleep=lambda s: None, log=lambda *_: None)
    assert rec3["nonce"]


def test_daily_cap_keeps_the_nonce_and_agent_daily_cap_waits_for_next_eligible():
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([(429, {"reason": "daily_cap",
                                                                         "retryAfterSeconds": 900}, None)], []),
                               log=lambda *_: None)
    assert rec["nonce"] and rec["next_ts"] == int(NOW) + 900
    nxt = int(NOW) + 5000
    rec2, out2, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([(429, {"reason": "agent_daily_cap",
                                                                           "details": {"nextEligibleAt": nxt * 1000}},
                                                                     None)], []), log=lambda *_: None)
    assert out2 == "refused:429:agent_daily_cap" and rec2["next_ts"] == nxt


def test_receipt_stays_out_of_the_public_kv_record(monkeypatch, tmp_path):
    import agent_cron as ac
    import flop_gateway
    monkeypatch.setenv("FLOP_FAUCET_AGENT_CLAIM", "on")
    monkeypatch.setattr(ac, "STATE_FILE", str(tmp_path / "state.json"))
    monkeypatch.setattr(flop_gateway, "wallet_key", lambda pk: KEY)
    monkeypatch.setattr(flop_gateway, "wallet_address", lambda wk: ADDR)
    monkeypatch.setattr(ac, "_telegram_send", lambda *a, **k: None)
    got = {}

    def fake_step(rec, *a, **kw):
        got["in"] = dict(rec)
        return {**rec, "wallet": ADDR, "receipt": "rcpt-2", "receipt_at": 5, "at": 1}, "async-pending", None

    monkeypatch.setattr(fac, "run_step", fake_step)
    st = {fac.KEY: {"wallet": ADDR}, ac.CLAIM_RECEIPT_KEY: {"receipt": "rcpt-1", "receipt_at": 4}}
    assert ac.testnet_claim_step(st, KEY, now=NOW) == "async-pending"
    assert got["in"]["receipt"] == "rcpt-1"                         # biên nhận cục bộ được nạp lại cho run_step
    assert "receipt" not in st[fac.KEY] and st[ac.CLAIM_RECEIPT_KEY]["receipt"] == "rcpt-2"
    assert ac.CLAIM_RECEIPT_KEY not in ac.DURABLE_STATE_KEYS        # không mirror lên KV công khai


def _bg_setup(monkeypatch, tmp_path, step):
    import agent_cron as ac
    import flop_gateway
    monkeypatch.setenv("FLOP_FAUCET_AGENT_CLAIM", "on")
    monkeypatch.setattr(ac, "STATE_FILE", str(tmp_path / "state.json"))
    monkeypatch.setattr(flop_gateway, "wallet_key", lambda pk: KEY)
    monkeypatch.setattr(flop_gateway, "wallet_address", lambda wk: ADDR)
    monkeypatch.setattr(ac, "_telegram_send", lambda *a, **k: None)
    monkeypatch.setattr(ac, "_CLAIM_BG", {})
    monkeypatch.setattr(fac, "run_step", step)
    return ac


def test_background_claim_leaves_the_main_thread_free_and_writes_state_only_on_poll(monkeypatch, tmp_path):
    """22/12: đợt xin 15 x 20 s chạy ở luồng chính -> phiên đã xong phải chờ hết đợt, đầu lượt thì chưa mở được phiên."""
    import threading
    go, calls = threading.Event(), []

    def slow(rec, *a, **kw):
        calls.append(threading.current_thread() is threading.main_thread())
        assert go.wait(5)
        return {**rec, "wallet": ADDR, "receipt": "r9", "at": 1}, "retry:503:faucet_busy:burst15", None

    ac = _bg_setup(monkeypatch, tmp_path, slow)
    st = {fac.KEY: {"wallet": ADDR}}
    assert ac.claim_bg_poll(st) is None and ac.claim_bg_poll(st, wait=True) is None      # chưa có đợt nào
    assert ac.claim_bg_start(st, KEY) == "started" and ac.claim_bg_start(st, KEY) == "running"
    assert ac.claim_bg_poll(st) is None and st == {fac.KEY: {"wallet": ADDR}}             # đang xin: state chưa bị đụng
    go.set()
    assert ac.claim_bg_poll(st, wait=True) == "retry:503:faucet_busy:burst15"
    assert calls == [False] and st[fac.KEY]["at"] == 1 and st[ac.CLAIM_RECEIPT_KEY] == {"receipt": "r9"}
    assert ac.load_state()[fac.KEY]["at"] == 1
    assert ac.claim_bg_start(st, KEY) == "started" and ac.claim_bg_poll(st, wait=True)     # đợt sau chạy được


def test_background_claim_error_is_reported_and_does_not_block_the_next_one(monkeypatch, tmp_path, capsys):
    def boom(*a, **kw):
        raise ValueError("x")
    ac = _bg_setup(monkeypatch, tmp_path, boom)
    st = {}
    assert ac.claim_bg_start(st, KEY) == "started" and ac.claim_bg_poll(st, wait=True) == "error"
    assert "ValueError" in capsys.readouterr().out and st == {} and not ac._CLAIM_BG
    monkeypatch.setenv("FLOP_FAUCET_AGENT_CLAIM", "off")
    assert ac.claim_bg_start(st, KEY) == "off" and not ac._CLAIM_BG


def test_home_lane_means_github_asks_no_faucet_at_all(monkeypatch, tmp_path):
    """FLOP_FAUCET_GITHUB_LANE=home: chỉ máy nhà xin. Tắt làn agent mà không chặn đường /fund thì faucet_step quay lại gửi yêu cầu kiểu cũ."""
    import re
    def boom(*a, **k):
        raise AssertionError("không được gọi faucet")
    ac = _bg_setup(monkeypatch, tmp_path, boom)
    monkeypatch.setenv("FLOP_FAUCET_AGENT_CLAIM", "home")
    monkeypatch.setenv("FLOP_FAUCET_ENABLED", "on")
    monkeypatch.setattr(ac.requests, "get", boom)
    monkeypatch.setattr(ac.requests, "post", boom)
    st = {}
    assert ac.testnet_claim_step(st, KEY, now=NOW) == "off" and ac.claim_bg_start(st, KEY) == "off"
    assert ac.faucet_step(st, KEY, "did:key:x") == "home-lane" and st == {}
    yml = open(".github/workflows/agent_cron.yml", encoding="utf-8").read()
    assert re.findall(r"FLOP_FAUCET_AGENT_CLAIM: (.*)", yml) == ["${{ vars.FLOP_FAUCET_GITHUB_LANE || 'on' }}"]
    # xin theo đợt; chỉ lần chạy tay có test_claim_min mới xin liên tục
    assert re.findall(r"FLOP_FAUCET_SPREAD_SEC: (.*)", yml) == [
        "${{ github.event.inputs.test_claim_min && '60' || vars.FLOP_FAUCET_SPREAD_SEC || '0' }}"]
    assert re.findall(r"FLOP_FAUCET_TEST_RUN_MIN: (.*)", yml) == ["${{ github.event.inputs.test_claim_min }}"]


def test_old_24h_schedule_is_skipped_once_the_grant_was_spent():
    rec = {"wallet": ADDR, "last_outcome": "claimed", "last_ok_ts": int(NOW) - 3600, "next_ts": int(NOW) + 80000}
    ok = (200, {"success": True, "amount": 17, "txHash": "0x9"}, None)
    sent = []
    rec2, out, alert = fac.run_step(rec, KEY, ADDR, NOW, _get(), _post([ok], sent), spent_since=8.5)
    assert out == "claimed" and "17 FLOP" in alert
    rec3, out3, _ = fac.run_step(rec, KEY, ADDR, NOW, _get(), _post([], []), spent_since=None)
    assert out3 == "wait"                                       # không biết đã chi: giữ lịch cũ


def test_spend_missing_retries_in_minutes_and_min_refill_comes_from_limits():
    lim = {"faucet": {"status": "open", "agent": {"claimPath": "/v1/testnet/agent-claims",
                                                  "minimumRefillSpendFlop": "0.5"}}}
    refused = (429, {"reason": "agent_spend_missing", "error": "spend first"}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(limits=lim), _post([refused], []))
    assert out == "refused:429:agent_spend_missing" and rec["next_ts"] == int(NOW) + fac.SPEND_MISSING_RETRY
    assert rec["min_refill"] == 0.5


def test_ledger_sums_direct_spends_after_a_timestamp(tmp_path, monkeypatch):
    import token_manager as tm
    monkeypatch.setenv("TESTNET_ENABLED", "true")
    p = str(tmp_path / "l.json")
    tm.record_direct_spend("8.5", "inference-session direct m", "0x" + "a" * 64, escrow="10", path=p, log=lambda *a: None)
    assert tm.direct_spent_since(0, path=p) == tm.Decimal("8.5")
    assert tm.direct_spent_since(4102444800, path=p) == 0



def test_burst_keeps_going_through_a_short_retry_after():
    """Faucet bận kèm Retry-After 60 s: chờ đúng giờ hẹn trong đợt (26/12), không dừng ở lượt 1 và không gửi sớm hơn hẹn."""
    sent, naps = [], []
    busy60 = (503, {"success": False, "reason": "faucet_busy", "queue": "busy", "retryAfterSeconds": 60}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([busy60] * 15, sent), sleep=naps.append,
                               log=lambda *_: None)
    assert len(sent) == 15 and naps == [60] * 14 and out.startswith("retry:503:faucet_busy:burst15")


def test_slot_info_github_and_home_windows_never_overlap():
    assert 1_795_599_600 % fac.SLOT_PERIOD_SEC == 0
    base = 1_795_599_600 + 300                             # đầu khung máy nhà (:05/:25/:45 UTC)
    assert (fac.HOME_SLOT_OFFSET_MIN, fac.GITHUB_SLOT_OFFSET_MIN) == (5, 15)
    for sec in range(0, fac.SLOT_PERIOD_SEC, 10):
        home_ok, home_left, _ = fac.slot_info(base + sec, fac.HOME_SLOT_OFFSET_MIN)
        gh_ok, gh_left, _ = fac.slot_info(base + sec, fac.GITHUB_SLOT_OFFSET_MIN)
        assert not (home_ok and gh_ok)
        if home_ok:                                        # đợt máy nhà bắt đầu lúc này phải xong trước khung GitHub
            assert sec + home_left <= 600
        if gh_ok:
            assert (sec - 600) + gh_left <= 600
    assert fac.slot_info(base + 600, 15)[0] and not fac.slot_info(base + 900, 15)[0]
    assert fac.slot_info(base + 900, 15)[2] == 900         # tới đầu khung kế tiếp (:35)
    assert fac.slot_info(base + 5, None) == (True, 10 ** 9, 0)


def test_slot_tries_caps_the_burst_to_end_inside_the_window():
    assert fac.slot_tries(15, 25, 580) == 15
    assert fac.slot_tries(15, 25, 280) == 12
    assert fac.slot_tries(15, 25, 0) == 1


def test_slot_offset_env(monkeypatch):
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", "off")
    assert fac.slot_offset("FLOP_FAUCET_SLOT_OFFSET_MIN", 10) is None
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", "15")
    assert fac.slot_offset("FLOP_FAUCET_SLOT_OFFSET_MIN", 10) == 15
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN")
    assert fac.slot_offset("FLOP_FAUCET_SLOT_OFFSET_MIN", 10) == 10


def test_github_burst_only_starts_in_its_slot_and_next_burst_is_the_next_slot(monkeypatch):
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN")
    base = 1_795_599_600 + 300
    priv = Ed25519PrivateKey.generate()
    calls, sent = [], []
    # Phút :10 (khung máy nhà vừa xong): KHÔNG gọi faucet, không đổi hẹn.
    rec, out, _ = fac.run_step({}, priv, "5Addr", base + 300, _get(calls=calls), _post([], sent), sleep=lambda s: None)
    assert out == "wait-slot" and not calls and not sent and "next_ts" not in rec
    # Phút :19 (cuối cửa bắt đầu của GitHub): đợt vẫn xong trước :25, đợt sau đúng :35.
    busy = (503, {"error": "busy", "reason": "faucet_busy", "queue": "busy"}, {})
    naps = []
    rec, out, _ = fac.run_step({}, priv, "5Addr", base + 840, _get(), _post([busy] * 30, sent), sleep=naps.append)
    assert out.startswith("retry:503:faucet_busy:burst")
    assert 840 + sum(naps) <= 1200 - fac.SLOT_END_MARGIN_SEC
    assert len(sent) == len(naps) + 1 <= fac.DEFAULT_BURST_TRIES
    assert rec["next_ts"] == base + 1800


def test_closed_faucet_is_rechecked_every_10_minutes_even_outside_the_slot(monkeypatch):
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    base = 1_795_599_600 + 300
    priv = Ed25519PrivateKey.generate()
    closed = json.loads(json.dumps(LIMITS))
    closed["faucet"]["status"] = "low_balance"
    sent = []
    rec, out, _ = fac.run_step({}, priv, "5Addr", base + 660, _get(limits=closed), _post([], sent), sleep=lambda s: None)
    assert out == "faucet-closed:low_balance" and rec["next_ts"] == base + 660 + 600 and not sent
    # Phút :26 (khung máy nhà): vẫn đọc /limits vì faucet đang đóng; còn đóng -> hẹn 10 phút nữa.
    calls = []
    rec, out, _ = fac.run_step(rec, priv, "5Addr", base + 1260, _get(limits=closed, calls=calls), _post([], sent),
                               sleep=lambda s: None)
    assert out == "faucet-closed:low_balance" and calls and rec["next_ts"] == base + 1860 and not sent
    # Phút :36 faucet mở lại, đang trong khung GitHub -> gửi ngay.
    # Còn nếu mở lại lúc ngoài khung (phút :26) -> không gửi, hẹn đúng đầu khung kế tiếp (:35).
    rec = dict(rec, next_ts=base + 2400)
    rec2, out2, _ = fac.run_step(rec, priv, "5Addr", base + 2460, _get(), _post([], sent), sleep=lambda s: None)
    assert out2 == "wait-slot" and not sent and rec2["next_ts"] == base + 3000
    # Lượt sau ngoài khung: trở lại im lặng, không đọc faucet.
    calls = []
    rec3, out3, _ = fac.run_step(dict(rec2, next_ts=0), priv, "5Addr", base + 2700, _get(calls=calls), _post([], sent),
                                 sleep=lambda s: None)
    assert out3 in ("wait", "wait-slot") and not calls


def test_spend_missing_refusal_is_marked_and_cleared_by_a_grant():
    sent = []
    refused = (403, {"error": "spend first", "reason": "agent_spend_missing"}, {})
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([refused], sent))
    assert out == "refused:403:agent_spend_missing" and rec["spend_missing_ts"] == int(NOW)
    rec2, out2, _ = fac.run_step(dict(rec, next_ts=0), KEY, ADDR, NOW + 700, _get(),
                                 _post([(200, {"success": True, "amount": 10, "txHash": "0x1"}, None)], sent), spent_since=1.0)
    assert out2.startswith("claimed") and "spend_missing_ts" not in rec2


# --- rải đều các lần xin (24/12) --------------------------------------------------------------------------------------
class _Clock:
    """Đồng hồ giả: ngủ và mỗi lần gửi (`cost` giây) đều làm giờ trôi."""

    def __init__(self, monkeypatch, start, cost=1.0):
        self.t, self.cost, self.sent = float(start), cost, []
        monkeypatch.setattr(fac.time, "monotonic", lambda: self.t)

    def sleep(self, s):
        assert s > 0
        self.t += s

    def post(self, answer):
        def p(url, body):
            self.sent.append((self.t, body["nonce"]))
            self.t += self.cost
            return answer() if callable(answer) else answer
        return p


def _spread(monkeypatch, v="60"):
    monkeypatch.setenv("FLOP_FAUCET_SPREAD_SEC", v)
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)


@pytest.mark.parametrize("cost", [0.3, 9.0])
def test_spread_keeps_one_even_pace_across_runs_in_every_slot(monkeypatch, cost):
    _spread(monkeypatch)
    base = 1_795_599_600
    c, rec, free = _Clock(monkeypatch, base, cost), {}, base
    for i in range(24):                                                     # 2 giờ, mỗi 5 phút một lượt (không chồng nhau)
        c.t = max(base + 300 * i + 25, free)
        t0 = c.t
        rec, out, _ = fac.run_step(rec, KEY, ADDR, c.t, _get(), c.post(BUSY), sleep=c.sleep, log=lambda *_: None)
        rec = json.loads(json.dumps(rec))
        assert out.startswith("retry:503:faucet_busy:spread")
        assert c.t - t0 <= fac.SPREAD_RUN_SEC + 5 * cost                    # xong trước lượt sau
        free = c.t + 5
    ts = [t for t, _ in c.sent]
    gaps = [b - a for a, b in zip(ts, ts[1:])]
    assert min(gaps) >= 59 and max(gaps) <= 150, gaps                       # không dồn, không có khoảng trống dài
    assert 90 <= len(ts) <= 121, len(ts)                                    # 2 giờ / 60 s = 120 lần
    assert {int(t % 1200) // 300 for t in ts} == {0, 1, 2, 3}               # có xin ở mọi phần của chu kỳ 20 phút
    assert len({n for _, n in c.sent}) == 1                                 # bận ở edge: giữ nguyên nonce


def test_spread_stops_at_a_grant_and_respects_longer_waits(monkeypatch):
    _spread(monkeypatch)
    ok = (200, {"success": True, "amount": 10, "txHash": "0xabc"}, None)
    c, ans = _Clock(monkeypatch, NOW), iter([BUSY, ok])
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), c.post(lambda: next(ans)), sleep=c.sleep, log=lambda *_: None)
    assert out == "claimed" and len(c.sent) == 2 and rec["nonce"] is None
    rec, out, _ = fac.run_step(rec, KEY, ADDR, c.t + 5, _get(), c.post(BUSY), sleep=c.sleep, spent_since=0.0)
    assert out == "wait" and len(c.sent) == 2                               # chưa chi: không gửi
    for wait, sent in ((3000, 1), (7200, 1)):                               # faucet hẹn xa: dừng ngay, chờ đúng giờ hẹn
        c = _Clock(monkeypatch, NOW)
        slow = (503, {"reason": "faucet_busy", "queue": "busy", "retryAfterSeconds": wait}, None)
        rec, _, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), c.post(slow), sleep=c.sleep, log=lambda *_: None)
        assert len(c.sent) == sent and rec["next_ts"] >= int(NOW) + wait
        assert fac.run_step(rec, KEY, ADDR, NOW + 300, _get(), c.post(slow), sleep=c.sleep)[1] == "wait"
    c = _Clock(monkeypatch, NOW)                                            # Cloudflare chặn: giữ nonce, nghỉ >= 15 phút
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), c.post((429, None, {})), sleep=c.sleep, log=lambda *_: None)
    assert out == "edge-rate-limited:429" and rec["nonce"] and rec["next_ts"] >= int(NOW) + fac.EDGE_LIMIT_WAIT


# --- canh hàng đợi (25/12) --------------------------------------------------------------------------------------------
def _queue_get(c, is_open, seen=None, status=200):
    """/limits có cờ accepting theo đồng hồ giả; `is_open(t)` -> True / False / None (không có cờ)."""
    def g(url):
        if url.endswith("/chain"):
            return 200, CHAIN
        if seen is not None:
            seen.append(c.t)
        v = is_open(c.t)
        lim = json.loads(json.dumps(LIMITS))
        if v is not None:
            lim["faucet"]["agent"]["queue"] = {"waiting": 0, "capacity": 2800, "accepting": v}
        return (status if len(seen or []) > 1 else 200), lim
    return g


def _runs(c, get, post, n, rec=None, log=lambda *_: None, **kw):
    base, free, outs, rec = c.t, c.t, [], rec or {}
    for i in range(n):
        c.t = max(base + 300 * i, free)
        rec, out, _ = fac.run_step(rec, KEY, ADDR, c.t, get, post, sleep=c.sleep, log=log, **kw)
        rec, free = json.loads(json.dumps(rec)), c.t + 5
        outs.append(out)
    return rec, outs


def test_a_claim_goes_out_within_seconds_of_the_queue_opening(monkeypatch):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)
    opens = NOW + 100
    ok = (200, {"success": True, "amount": 10, "txHash": "0xabc"}, None)
    rec, outs = _runs(c, _queue_get(c, lambda t: t >= opens), c.post(ok), 1, {"wallet": ADDR, "last_post": NOW - 60})
    assert outs == ["claimed"] and len(c.sent) == 1 and 0 <= c.sent[0][0] - opens <= fac.QUEUE_POLL_SEC


def test_a_closed_queue_gets_no_request_and_is_watched_across_runs(monkeypatch):
    _spread(monkeypatch)
    c, seen = _Clock(monkeypatch, NOW), []
    rec, outs = _runs(c, _queue_get(c, lambda t: False, seen), c.post(BUSY), 12)          # 1 giờ đóng
    assert not c.sent and set(outs) == {"queue-closed"} and len(seen) > 300                 # canh gần như liên tục
    gaps = [b - a for a, b in zip(seen, seen[1:])]
    assert max(gaps) <= 75, max(gaps)


def _busy(hint=None):
    return 503, {"success": False, "reason": "faucet_busy", "queue": "busy"}, {} if hint is None else {"Retry-After": str(hint)}


def test_each_opening_is_asked_at_once_then_at_the_hinted_times(monkeypatch):
    _spread(monkeypatch)
    c, hints = _Clock(monkeypatch, NOW, cost=0.3), iter([22, 35, 28, 30, 24, 33, 21, 36, 25, 27, 31])
    wins, used = ((NOW + 60, NOW + 150), (NOW + 630, NOW + 720)), []

    def ans():
        used.append(next(hints))
        return _busy(used[-1])
    _runs(c, _queue_get(c, lambda t: any(a <= t < b for a, b in wins)), c.post(ans), 3)
    ts = [t for t, _ in c.sent]
    for a, b in wins:
        w = [i for i, t in enumerate(ts) if a <= t <= b + 6]
        assert ts[w[0]] - a <= fac.QUEUE_POLL_SEC and len(w) >= 3
        for i in w[:-1]:
            assert used[i] <= ts[i + 1] - ts[i] <= used[i] + 2                                 # đúng giờ hẹn, không sớm hơn
    assert len(ts) == sum(a <= t <= b + 6 for t in ts for a, b in wins)                      # ngoài lúc mở: không gửi
    assert len({n for _, n in c.sent}) == 1                                                  # đầy ở cổng: giữ nguyên nonce


def test_a_closed_queue_is_watched_past_the_next_cron_tick(monkeypatch):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)
    fac.run_step({"wallet": ADDR, "last_post": NOW - 60}, KEY, ADDR, NOW, _queue_get(c, lambda t: False), c.post(BUSY), sleep=c.sleep)
    assert not c.sent and fac.QUEUE_RUN_SEC - fac.QUEUE_POLL_SEC <= c.t - NOW <= fac.QUEUE_RUN_SEC


@pytest.mark.parametrize("hint,pace", [(30, 30), (None, fac.QUEUE_NO_HINT_SEC), (1, fac.QUEUE_MIN_PAUSE_SEC), (0, fac.QUEUE_MIN_PAUSE_SEC)])
def test_an_open_queue_is_asked_continuously_without_a_cap(monkeypatch, hint, pace):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)
    _runs(c, _queue_get(c, lambda t: True), c.post(_busy(hint)), 8)                       # 40 phút mở mà luôn bận
    ts = [t for t, _ in c.sent]
    gaps = [b - a for a, b in zip(ts, ts[1:])]
    assert min(gaps) >= pace and max(gaps) <= pace + 12, (min(gaps), max(gaps))              # kể cả qua ranh giới hai lượt
    assert ts[-1] - ts[0] > 2200


@pytest.fixture
def _test_run(monkeypatch):
    _spread(monkeypatch)
    monkeypatch.setenv("FLOP_FAUCET_TEST_RUN_MIN", "45")
    monkeypatch.setattr(fac, "_test_used", [])


def test_a_test_run_asks_for_45_minutes_at_the_hinted_times_then_only_once(monkeypatch, _test_run):
    c = _Clock(monkeypatch, NOW, cost=0.3)
    own = {"wallet": ADDR, "last_outcome": "retry:503:faucet_busy:burst15", "next_ts": NOW + 900, "last_post": NOW - 60}
    rec, out, _ = fac.run_step(own, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(_busy(22)), sleep=c.sleep,
                               log=lambda *_: None)
    ts = [t for t, _ in c.sent]
    gaps = [b - a for a, b in zip(ts, ts[1:])]
    assert ts[0] - NOW < 5 and min(gaps) >= 22 and 45 * 60 - 60 <= ts[-1] - ts[0] <= 45 * 60, (ts[0] - NOW, min(gaps))
    assert 110 <= len(ts) <= 123 and out.startswith("retry:503")
    assert fac.test_run_sec() == 0                                          # lần chạy này đã dùng đợt chạy thử
    c2 = _Clock(monkeypatch, c.t)
    fac.run_step(rec, KEY, ADDR, c.t, _queue_get(c2, lambda t: True), c2.post(_busy(22)), sleep=c2.sleep, log=lambda *_: None)
    assert c2.t - c.t <= fac.QUEUE_RUN_SEC + 30                             # đợt sau: nhịp thường


def test_a_test_run_keeps_the_faucets_own_waits_and_stops_at_an_ip_block(monkeypatch, _test_run):
    c = _Clock(monkeypatch, NOW)
    blocked = {"wallet": ADDR, "last_outcome": "edge-rate-limited:429", "next_ts": NOW + 900}
    _, out, _ = fac.run_step(blocked, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(_busy(22)), sleep=c.sleep,
                             log=lambda *_: None)
    assert out == "wait" and not c.sent
    c, ans = _Clock(monkeypatch, NOW), iter([_busy(22), _busy(22), (429, None, {"Retry-After": "60"})])
    rec, out, _ = fac.run_step({"wallet": ADDR}, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(lambda: next(ans)),
                               sleep=c.sleep, log=lambda *_: None)
    assert out == "edge-rate-limited:429" and len(c.sent) == 3 and rec["next_ts"] >= NOW + fac.EDGE_LIMIT_WAIT


def test_test_run_setting(monkeypatch):
    monkeypatch.setattr(fac, "_test_used", [])
    for v, want in (("", 0), ("0", 0), ("x", 0), ("45", 2700), ("999", 3600), ("0.5", 0)):
        monkeypatch.setenv("FLOP_FAUCET_TEST_RUN_MIN", v)
        assert fac.test_run_sec() == want, v


def test_a_long_hint_ends_the_run_and_is_kept_by_the_next(monkeypatch):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)
    rec, _, _ = fac.run_step({}, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(_busy(3000)), sleep=c.sleep, log=lambda *_: None)
    assert len(c.sent) == 1 and rec["next_ts"] >= NOW + 3000
    c = _Clock(monkeypatch, NOW)
    rec, _, _ = fac.run_step({}, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(_busy(400)), sleep=c.sleep, log=lambda *_: None)
    assert len(c.sent) == 1 and rec["next_ts"] >= NOW + 400


def test_a_busy_answer_logs_who_refused_and_the_hint(monkeypatch):
    _spread(monkeypatch)
    c, lines = _Clock(monkeypatch, NOW), []
    own = (503, {"reason": "faucet_busy", "error": "Queue\nfull"}, {"Retry-After": "5"})
    ans = iter([BUSY, own, (503, None, {}), (200, {"success": True, "amount": 10, "txHash": "0x1"}, None)])
    _runs(c, _queue_get(c, lambda t: True), c.post(lambda: next(ans)), 1, log=lines.append)
    busy = [x for x in lines if "faucet bận" in x]
    assert busy[0].endswith("[ở cổng, hẹn 1s]") and busy[1].endswith("[do faucet, hẹn 5s, “Queue full”]")
    assert busy[2].endswith("[không rõ nơi]")


def _clock_status(c, answers, seen):
    it = iter(answers)

    def g(url, receipt):
        seen.append((c.t, receipt))
        a = next(it)
        if isinstance(a, Exception):
            raise a
        return a
    return g


ASYNC_CHAIN = dict(CHAIN, asyncClaims=True)
PEND = (202, {"status": "pending"}, {"Retry-After": "20"})
GOT = (202, {"success": False, "status": "pending", "receipt": "0x" + "a" * 32}, {"Retry-After": "5"})


def test_an_accepted_claim_is_polled_to_the_end_and_nothing_new_is_sent(monkeypatch):
    _spread(monkeypatch)
    c, seen = _Clock(monkeypatch, NOW), []
    get = lambda url: (200, ASYNC_CHAIN) if url.endswith("/chain") else _queue_get(c, lambda t: True)(url)
    bad = [(503, {"reason": "faucet_busy", "queue": "busy"}, {"Retry-After": "12"}), (502, None, {}), TimeoutError(), (429, None, {})]
    final = (200, {"success": True, "status": "finalized", "amount": 16, "txHash": "0xabc"}, {})
    st = _clock_status(c, [PEND] * 6 + bad + [PEND] * 14 + [final], seen)
    rec, outs, post = {}, [], c.post(GOT)
    for _ in range(4):
        rec, out, _a = fac.run_step(rec, KEY, ADDR, c.t, get, post, sleep=c.sleep, log=lambda *_: None, http_status=st)
        outs.append(out)
        if out == "claimed-async":
            break
        c.t += 25
    assert outs[-1] == "claimed-async" and set(outs[:-1]) == {"async-pending"} and len(c.sent) == 1
    assert len(seen) == 25 and len({r for _, r in seen}) == 1 and max(b[0] - a[0] for a, b in zip(seen, seen[1:])) <= 95
    assert rec["claims"][-1]["amount"] == 16 and "receipt" not in rec


BAD = (502, None, {})


def test_a_second_502_on_a_claim_signs_again_and_asks_at_once(monkeypatch):
    _spread(monkeypatch)
    c, ans = _Clock(monkeypatch, NOW, cost=0.3), iter([BAD, BAD, BAD, _busy(25), BAD, BAD, (200, {"success": True, "amount": 13, "txHash": "0x1"}, None)])
    rec, outs = _runs(c, _queue_get(c, lambda t: True), c.post(lambda: next(ans)), 1)
    ts, n = [t for t, _ in c.sent], [x for _, x in c.sent]
    g = [b - a for a, b in zip(ts, ts[1:])]
    assert n[0] == n[1] and int(n[2]) > int(n[1]) and n[2] == n[3] == n[4] == n[5] and int(n[6]) > int(n[5])
    assert 60 <= g[0] <= 62 and g[1] <= 1 and 60 <= g[2] <= 62 and g[5] <= 1                 # 60 s, rồi chữ ký mới ngay
    assert outs == ["claimed"] and rec["claims"][-1]["amount"] == 13 and "bad_gateway" not in rec


def test_a_second_502_does_not_sign_again_when_the_grant_already_arrived(monkeypatch):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)
    monkeypatch.setattr(fac, "incoming_grants", lambda txs, a: [{"ts": int(NOW) + 5, "amount": 16.0, "tx": "0xpaid"}] if c.sent else [])
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(BAD), sleep=c.sleep,
                               log=lambda *_: None, grants_fn=lambda a: [])
    assert out == "claimed-onchain" and len({n for _, n in c.sent}) == 1 and "bad_gateway" not in rec


def test_a_second_502_on_the_status_signs_a_new_claim(monkeypatch):
    _spread(monkeypatch)
    c, seen = _Clock(monkeypatch, NOW), []
    base = {"wallet": ADDR, "nonce": str(int(NOW * 1000)), "last_nonce": str(int(NOW * 1000)), "receipt": "r", "receipt_at": int(NOW)}
    st = _clock_status(c, [BAD, PEND, BAD, BAD], seen)                                       # có câu trả lời khác xen giữa: đếm lại
    ok = (200, {"success": True, "amount": 13, "txHash": "0x1"}, None)
    rec, out, _ = fac.run_step(base, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(ok), sleep=c.sleep,
                               log=lambda *_: None, http_status=st)
    assert out == "claimed" and len(c.sent) == 1 and int(c.sent[0][1]) > int(base["nonce"])
    assert [round(b[0] - a[0]) for a, b in zip(seen, seen[1:])] == [60, 20, 60] and c.sent[0][0] - seen[-1][0] <= 1


def test_a_502_logs_who_answered_without_leaking_the_receipt(monkeypatch):
    """25/12 09:12Z: đã được nhận rồi gặp 502 hai lần, log không cho biết do cổng hay do faucet. Log repo công khai."""
    _spread(monkeypatch)
    c, logs, secret = _Clock(monkeypatch, NOW), [], "0x" + "c" * 32
    html = (502, None, {"Server": "cloudflare", "Content-Type": "text/html; charset=UTF-8",
                        fac.BODY_KEY: f"<html><style>p{{x}}</style><title>502 Bad gateway</title> ray {secret} {'k' * 60}</html>"})
    js = (502, {"error": f"upstream timeout for {secret}", "status": "unknown", "receipt": secret}, {})
    base = {"wallet": ADDR, "nonce": str(int(NOW * 1000)), "last_nonce": str(int(NOW * 1000)), "receipt": secret, "receipt_at": int(NOW)}
    ok = (200, {"success": True, "amount": 13, "txHash": "0x1"}, None)
    fac.run_step(base, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(ok), sleep=c.sleep, log=logs.append,
                 http_status=_clock_status(c, [html, js], []))
    txt = "\n".join(logs)
    assert "502 lúc hỏi trạng thái — không phải JSON (cloudflare, text/html; charset=UTF-8): “502 Bad gateway ray *** …”" in txt
    assert "JSON: status=unknown, “upstream timeout for ***”" in txt and "đổi nonce" in txt
    assert secret not in txt and "k" * 24 not in txt and "p{x}" not in txt


def test_accepted_and_failed_transfers_are_logged(monkeypatch):
    _spread(monkeypatch)
    c, logs, tx = _Clock(monkeypatch, NOW), [], "0x" + "d" * 64
    get = lambda url: (200, ASYNC_CHAIN) if url.endswith("/chain") else _queue_get(c, lambda t: True)(url)
    st = _clock_status(c, [(502, {"reason": "transfer_failed", "txHash": tx}, {})], [])
    _, out, _ = fac.run_step({}, KEY, ADDR, NOW, get, c.post(GOT), sleep=c.sleep, log=logs.append, http_status=st)
    txt = "\n".join(logs)
    assert out == "async-transfer-failed" and "ĐÃ NHẬN yêu cầu" in txt and GOT[1]["receipt"] not in txt
    assert "chuyển tiền thất bại (HTTP 502) — JSON: reason=transfer_failed, tx=" + tx in txt
    assert fac.error_detail(None, None) == "không phải JSON: nội dung rỗng" and fac.error_detail({"x": 1}, {}) == "JSON: trường x"


def test_the_http_layer_keeps_the_text_of_a_non_json_5xx(monkeypatch):
    import agent_cron as ac

    class R:
        def __init__(self, code, text, js=None):
            self.status_code, self.text, self.content, self.headers, self._js = code, text, text.encode(), {"Server": "cf"}, js

        def json(self):
            if self._js is None:
                raise ValueError("no json")
            return self._js
    assert ac.CLAIM_BODY_KEY == fac.BODY_KEY
    for r, want in ((R(502, "<h1>Bad gateway</h1>"), "<h1>Bad gateway</h1>"), (R(502, '{"a":1}', {"a": 1}), None), (R(404, "nope"), None),
                    (R(502, ""), "")):
        monkeypatch.setattr(ac.requests, "get", lambda *a, **k: r)
        monkeypatch.setattr(ac.requests, "post", lambda *a, **k: r)
        for st, body, h in (ac._claim_http_status("u", "r"), ac._claim_http_post("u", {})):
            assert st == r.status_code and h["Server"] == "cf" and h.get(fac.BODY_KEY) == want


def test_receipts_lost_again_and_again_never_look_like_a_bad_signature(monkeypatch):
    _spread(monkeypatch)
    c, seen = _Clock(monkeypatch, NOW), []
    get = lambda url: (200, ASYNC_CHAIN) if url.endswith("/chain") else _queue_get(c, lambda t: True)(url)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, get, c.post(GOT), sleep=c.sleep, log=lambda *_: None,
                               http_status=_clock_status(c, [(404, None, {})] * 50, seen))
    assert out == "retry:receipt-lost" and rec["next_ts"] <= c.t + 60 and len(c.sent) <= 12


def test_only_a_named_transfer_failure_drops_the_receipt(monkeypatch):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)
    base = {"wallet": ADDR, "nonce": str(int(NOW * 1000)), "receipt": "r", "receipt_at": int(NOW)}
    failed = (502, {"success": False, "reason": "transfer_failed"}, {})
    rec, out, _ = fac.run_step(base, KEY, ADDR, NOW, _get(), c.post(BUSY), sleep=c.sleep, log=lambda *_: None,
                               http_status=_clock_status(c, [(502, None, {}), failed], []))
    assert out == "async-transfer-failed" and not c.sent and "receipt" not in rec and rec["nonce"] is None


def test_an_unreadable_queue_falls_back_to_the_even_pace(monkeypatch):
    _spread(monkeypatch)
    c, seen = _Clock(monkeypatch, NOW), []
    rec, _ = _runs(c, _queue_get(c, lambda t: False, seen, status=429), c.post(BUSY), 1)
    ts = [t for t, _ in c.sent]
    assert len(seen) == 2 and rec["queue_off_ts"] >= NOW + fac.QUEUE_OFF_SEC                # bị chặn: thôi đọc cờ
    assert len(ts) >= 3 and min(b - a for a, b in zip(ts, ts[1:])) >= 59
    for bad in ({}, {"faucet": None}, {"faucet": {"status": "open", "agent": {"queue": {"accepting": "no"}}}}, [], None):
        assert fac.queue_open(200, bad) is None
    lim = {"faucet": {"status": "paused", "agent": {"queue": {"accepting": True}}}}
    assert fac.queue_open(200, lim) is False and fac.queue_open(503, lim) is None


def test_a_network_error_while_spreading_is_retried_soon_with_the_same_nonce(monkeypatch):
    _spread(monkeypatch)
    c = _Clock(monkeypatch, NOW)

    def boom():
        raise TimeoutError
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _queue_get(c, lambda t: True), c.post(boom), sleep=c.sleep)
    assert out == "error-post:TimeoutError" and rec["nonce"] and rec["next_ts"] <= c.t + fac.SPREAD_ERROR_RETRY + 1


def test_spread_off_or_invalid_keeps_the_slot_schedule(monkeypatch):
    for v, want in (("", 0), ("0", 0), ("abc", 0), ("inf", 0), ("-5", 0), ("5", 60), ("80", 80), ("9999", 240)):
        monkeypatch.setenv("FLOP_FAUCET_SPREAD_SEC", v)
        assert fac.spread_sec() == want
    _spread(monkeypatch, "0")
    rec, out, _ = fac.run_step({}, KEY, ADDR, 1_795_599_600 + 300, _get(), _post([], []), sleep=lambda s: None)
    assert out == "wait-slot"


@pytest.mark.parametrize("answer,wait", [
    ((429, {"reason": "agent_daily_cap"}, {"Retry-After": "3000"}), 3000), ((502, {"reason": "transfer_failed"}, None), 60),
    ((403, {"reason": "agent_spend_missing"}, None), fac.SPEND_MISSING_RETRY), ((429, None, {}), fac.EDGE_LIMIT_WAIT)])
def test_spread_counts_the_faucets_wait_from_the_answer_not_from_the_start_of_the_run(monkeypatch, answer, wait):
    _spread(monkeypatch)
    c, ans = _Clock(monkeypatch, NOW), iter([BUSY, BUSY, BUSY, answer])
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), c.post(lambda: next(ans)), sleep=c.sleep, log=lambda *_: None)
    assert len(c.sent) == 4 and not out.startswith("retry:503")
    assert c.t + wait - 2 <= rec["next_ts"] <= c.t + wait + fac.EDGE_MARGIN_SEC + 2


@pytest.mark.parametrize("reason", ["transfer_failed", "transfer_preparation_failed"])
def test_a_failed_unpaid_transfer_is_final_and_the_next_claim_signs_a_higher_nonce(reason):
    sent = []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([(503, {"reason": reason}, None)], sent))
    assert out == f"refused:{reason}" and rec["nonce"] is None and rec["next_ts"] == int(NOW) + 60
    fac.run_step(rec, KEY, ADDR, NOW + 61, _get(), _post([BUSY], sent))
    assert int(sent[1][1]["nonce"]) > int(sent[0][1]["nonce"])


@pytest.mark.parametrize("status", [{"status": "transfer_preparation_failed"},
                                    {"status": "failed", "reason": "transfer_preparation_failed"}])
def test_an_accepted_claim_whose_transfer_could_not_be_prepared_is_dropped(status):
    sent = []
    rec, out, _ = fac.run_step({"wallet": ADDR, "nonce": str(int(NOW * 1000)), "receipt": "r"}, KEY, ADDR, NOW, _get(),
                               _post([], sent), http_status=lambda u, r: (200, status, {}))
    assert out == "async-transfer-failed" and not sent and rec["nonce"] is None and "receipt" not in rec


def test_burst_looks_at_the_wallet_60s_after_a_502_then_signs_a_new_nonce():
    """502 lúc gửi (hướng dẫn 26/12): xem ví sau 60 giây, chưa có tiền thì ký nonce mới; có tiền thì thôi."""
    bad, busy = (502, None, {}), (503, {"reason": "faucet_busy", "queue": "busy"}, {})
    sent, naps, logs = [], [], []
    ok = (200, {"success": True, "amount": 10, "txHash": "0x9"}, None)
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([busy, bad, bad, ok], sent), sleep=naps.append, log=logs.append)
    n = [b["nonce"] for _, b in sent]
    assert out == "claimed" and naps == [20, 60, 60]
    assert n[0] == n[1] and int(n[1]) < int(n[2]) < int(n[3])
    assert sum("502 lúc gửi yêu cầu" in x for x in logs) == 2
    sent, naps = [], []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _get(), _post([bad], sent), sleep=naps.append, log=logs.append,
                               grants_fn=lambda a: [_grant(int(NOW) + 5)] if naps else [])
    assert out == "claimed-onchain" and len(sent) == 1 and naps == [60]


def test_burst_does_not_hold_a_receipt_that_keeps_answering_502():
    """Biên nhận chỉ trả 502: hai lần liền là bỏ, không giữ chỗ chặn cả làn tới 6 giờ."""
    busy = (503, {"reason": "faucet_busy", "queue": "busy"}, {})
    sent, naps = [], []
    rec = {"wallet": ADDR, "nonce": str(int(NOW * 1000) - 5000), "receipt": "r", "receipt_at": int(NOW) - 5}
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW, _get(), _post([busy] * 15, sent), sleep=naps.append, log=lambda m: None,
                               http_status=lambda u, r: (502, None, {}))
    assert len(sent) == 15 and naps[0] == 60 and "receipt" not in rec and out.endswith("burst15")


def test_burst_counts_the_time_spent_waiting_for_answers(monkeypatch):
    """Faucet trả lời chậm: đợt vẫn phải dừng trong khung của mình, không lấn sang khung của bên kia."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    start = 1_795_599_600 + fac.GITHUB_SLOT_OFFSET_MIN * 60 + 280
    c = _Clock(monkeypatch, start)
    post = c.post((503, {"reason": "faucet_busy", "queue": "busy"}, {}))

    def slow(u, b):
        c.sleep(15)
        return post(u, b)
    _, out, _ = fac.run_step({}, KEY, ADDR, start, _get(), slow, sleep=c.sleep, log=lambda m: None)
    assert 5 < len(c.sent) < 15 and c.t <= start - 280 + fac.SLOT_LEN_MIN * 60


def _stuck(age):
    born = int(NOW) - age
    return {"wallet": ADDR, "nonce": str(born * 1000), "last_nonce": str(born * 1000), "receipt": "r", "receipt_at": born}


def _pending(u, r):
    return 202, {"status": "pending"}, {"Retry-After": "600"}


def test_accepted_claim_stuck_for_15_minutes_is_replaced_by_a_new_one():
    """Faucet gián đoạn: yêu cầu đã nhận bị loại mà vẫn báo pending. Trước 25/12 bot chờ tới 6 giờ mới xin lại."""
    sent, logs = [], []
    rec, out, _ = fac.run_step(_stuck(870), KEY, ADDR, NOW, _get(chain=ACHAIN), _post([], sent), sleep=lambda s: None,
                               log=logs.append, http_status=_pending)
    assert out == "async-pending" and rec["receipt"] == "r" and not sent                # chưa đủ 15 phút: vẫn chờ
    old = _stuck(930)
    new = (202, {"status": "pending", "receipt": "r2"}, {"Retry-After": "600"})
    rec, out, _ = fac.run_step(old, KEY, ADDR, NOW, _get(chain=ACHAIN), _post([new], sent), sleep=lambda s: None,
                               log=logs.append, http_status=_pending)
    assert out == "async-pending" and rec["receipt"] == "r2" and int(sent[0][1]["nonce"]) > int(old["nonce"])
    assert any("treo 15 phút" in x for x in logs)
    # Vừa có kết quả đúng lúc hết hạn: nhận, không xin thêm.
    paid = (200, {"status": "finalized", "amount": 10, "txHash": "0x1"}, {})
    rec, out, _ = fac.run_step(_stuck(930), KEY, ADDR, NOW, _get(chain=ACHAIN), _post([], sent), sleep=lambda s: None,
                               log=logs.append, http_status=lambda u, r: paid)
    assert out == "claimed-async" and len(sent) == 1


def test_dropping_a_stuck_claim_outside_the_slot_is_saved(monkeypatch):
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", str((int(NOW) // 60 - 12) % 20))
    rec, out, _ = fac.run_step(_stuck(930), KEY, ADDR, NOW, _get(chain=ACHAIN), _post([], []), sleep=lambda s: None,
                               log=lambda m: None, http_status=_pending)
    assert out == "async-dropped" and "receipt" not in rec and rec["next_ts"] == int(NOW)
    rec, out, _ = fac.run_step(rec, KEY, ADDR, NOW + 60, _get(), _post([], []), sleep=lambda s: None, log=lambda m: None,
                               http_status=None)
    assert out == "wait-slot"


@pytest.mark.parametrize("late,status,least", [(310, 502, 6), (400, 502, 2), (310, 404, 8)])
def test_a_claim_dropped_after_the_start_minutes_is_sent_again_in_the_rest_of_the_window(monkeypatch, late, status, least):
    """26/12 07:01Z: 502 hai lần ở phút thứ 6 của khung — xin lại NGAY, xong trước khung của máy nhà."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    slot = 1_795_599_600 + fac.GITHUB_SLOT_OFFSET_MIN * 60
    c, logs = _Clock(monkeypatch, slot + late), []
    old = str((slot + 30) * 1000)
    rec = {"wallet": ADDR, "nonce": old, "last_nonce": old, "receipt": "r", "receipt_at": slot + 30}
    rec, out, _ = fac.run_step(rec, KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(BUSY), sleep=c.sleep, log=logs.append,
                               http_status=lambda u, r: (status, None, {}))
    assert ":burst" in out and least <= len(c.sent) < 15 and "receipt" not in rec
    assert c.t <= slot + fac.SLOT_LEN_MIN * 60                                          # không lấn khung máy nhà
    assert all((n == old) == (status == 404) for _, n in c.sent)                        # 502: chữ ký mới
    assert rec["next_ts"] >= slot + fac.SLOT_PERIOD_SEC and any("xin lại ngay" in x for x in logs)


def test_a_claim_dropped_in_the_home_window_waits_for_the_next_slot(monkeypatch):
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    slot = 1_795_599_600 + fac.GITHUB_SLOT_OFFSET_MIN * 60
    for late in (520, 700):                                    # hỏi lại sau 60 s thì khung đã hết / đang khung máy nhà
        c = _Clock(monkeypatch, slot + late)
        rec = {"wallet": ADDR, "nonce": str(slot * 1000), "receipt": "r", "receipt_at": slot}
        rec, out, _ = fac.run_step(rec, KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(BUSY), sleep=c.sleep, log=lambda m: None,
                                   http_status=lambda u, r: (502, None, {}))
        assert out == "async-dropped" and not c.sent and "receipt" not in rec


def test_late_payment_of_a_dropped_claim_is_still_recorded():
    rec, _, _ = fac.run_step(_stuck(1860), KEY, ADDR, NOW, _get(chain=ACHAIN), _post([BUSY] * 15, []), sleep=lambda s: None,
                             log=lambda m: None, http_status=_pending)
    rec["nonce"] = None
    grant = {"success": True, "sender": "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw", "section": "balances",
             "method": "transferKeepAlive", "params": [ADDR, "10000000000000000000"], "timestamp": (int(NOW) - 900) * 1000,
             "hash": "0xlate"}
    sent = []
    rec, out, alert = fac.run_step(rec, KEY, ADDR, rec["next_ts"], _get(), _post([], sent), sleep=lambda s: None,
                                   log=lambda m: None, grants_fn=lambda a: [grant])
    assert out == "claimed-onchain" and not sent and "stuck_from" not in rec and rec["last_ok_ts"] == int(NOW) - 900


# --- gửi thường theo hướng dẫn 26/12 -----------------------------------------------------------------------------------
def _grant(ts, h="0xpaid"):
    return {"success": True, "sender": "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw", "section": "balances",
            "method": "transferKeepAlive", "params": [ADDR, "10000000000000000000"], "timestamp": ts * 1000, "hash": h}


SLOT0 = 1_795_599_600 + fac.GITHUB_SLOT_OFFSET_MIN * 60
EDGE25 = (503, {"reason": "faucet_busy", "queue": "busy", "retryAfterSeconds": 25}, {})


@pytest.fixture
def plain(monkeypatch):
    monkeypatch.setenv("FLOP_FAUCET_ASYNC", "off")
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)


def test_a_plain_claim_carries_no_async_flag(monkeypatch, plain):
    c, sent = _Clock(monkeypatch, SLOT0 + 30), []
    ok = (200, {"success": True, "amount": 10, "txHash": "0xabc"}, None)
    _, out, _ = fac.run_step({}, KEY, ADDR, c.t, _get(chain=ACHAIN), _post([ok], sent), sleep=c.sleep, log=lambda m: None,
                             http_status=_status([], []))
    assert out == "claimed" and set(sent[0][1]) == {"address", "nonce", "signature"}


def test_a_closed_faucet_is_watched_inside_the_window_and_asked_when_it_opens(monkeypatch, plain):
    c, seen = _Clock(monkeypatch, SLOT0 + 30), []
    get = _queue_get(c, lambda t: t >= SLOT0 + 200, seen)
    _, out, _ = fac.run_step({}, KEY, ADDR, c.t, get, c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    assert SLOT0 + 200 <= c.sent[0][0] <= SLOT0 + 203 and out.endswith("burst%d" % len(c.sent))      # 30/12: xem lại mỗi 2 s
    assert all(2 <= b - a <= 3 for a, b in zip(seen, seen[1:]) if b < SLOT0 + 200)
    c, seen = _Clock(monkeypatch, SLOT0 + 30), []
    rec, out, _ = fac.run_step({}, KEY, ADDR, c.t, _queue_get(c, lambda t: False, seen), c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    assert out == "queue-closed" and not c.sent and c.t < SLOT0 + 600 and rec["next_ts"] == SLOT0 + 1200


def _limited_get(c, is_open, bad, seen):
    """/limits trả 429 ở những lần đọc có số thứ tự nằm trong `bad` (lần đầu là 1)."""
    inner = _queue_get(c, is_open, seen)

    def get(url):
        ans = inner(url)
        return (429, None) if url.endswith("/limits") and len(seen) in bad else ans
    return get


def test_a_rate_limited_watch_pauses_then_polls_slower_and_never_sends_while_blocked(monkeypatch, plain):
    c, seen, logs = _Clock(monkeypatch, SLOT0 + 10), [], []
    get = _limited_get(c, lambda t: t >= SLOT0 + 150, {5}, seen)
    rec, _, _ = fac.run_step({}, KEY, ADDR, c.t, get, c.post(EDGE25), sleep=c.sleep, log=logs.append)
    gaps = [b - a for a, b in zip(seen, seen[1:]) if b < SLOT0 + 150]
    assert gaps[4] >= fac.QUEUE_LIMITED_SEC and all(6 <= g <= 7 for g in gaps[5:]) and len(gaps) > 8
    assert SLOT0 + 150 <= c.sent[0][0] <= SLOT0 + 157 and "queue_off_ts" not in rec
    assert sum("429" in m for m in logs) == 1


@pytest.mark.parametrize("err", ["timeout", 502])
def test_one_failed_read_of_a_closed_gate_does_not_send_into_it(monkeypatch, plain, err):
    c, seen, logs = _Clock(monkeypatch, SLOT0 + 10), [], []
    inner, bad = _queue_get(c, lambda t: t >= SLOT0 + 200, seen), {4, 5, 9}

    def get(url):
        ans = inner(url)
        if url.endswith("/limits") and len(seen) in bad:
            if err == "timeout":
                raise TimeoutError()
            return err, None
        return ans
    fac.run_step({}, KEY, ADDR, c.t, get, c.post(EDGE25), sleep=c.sleep, log=logs.append)
    assert SLOT0 + 200 <= c.sent[0][0] <= SLOT0 + 203 and not any("không đọc được" in m for m in logs)
    c, seen, bad = _Clock(monkeypatch, SLOT0 + 10), [], set(range(4, 999))                  # lỗi mãi: xin theo giờ hẹn như cũ
    inner = _queue_get(c, lambda t: t >= SLOT0 + 200, seen)
    fac.run_step({}, KEY, ADDR, c.t, get, c.post(EDGE25), sleep=c.sleep, log=logs.append)
    assert c.sent and len(seen) == 3 + fac.QUEUE_MISSES and any("không đọc được" in m for m in logs)


@pytest.mark.parametrize("opens,bad", [(9_999, {3, 6}), (0, {2, 3})])
def test_a_second_429_from_limits_ends_the_burst_without_another_request(monkeypatch, plain, opens, bad):
    """Lần 2: cổng đang mở, bị 429 khi đọc lại giữa hai lần gửi -> cũng không gửi thêm."""
    c, seen = _Clock(monkeypatch, SLOT0 + 10), []
    rec, out, _ = fac.run_step({}, KEY, ADDR, c.t, _limited_get(c, lambda t: t >= SLOT0 + opens, bad, seen), c.post(EDGE25),
                               sleep=c.sleep, log=lambda m: None)
    assert out == "queue-closed" and len(seen) == max(bad) and len(c.sent) == (0 if opens else 1)
    assert rec["next_ts"] == SLOT0 + 1200


def test_a_faucet_that_closes_during_the_burst_gets_no_request_until_it_reopens(monkeypatch, plain):
    c = _Clock(monkeypatch, SLOT0 + 10)
    is_open = lambda t: not SLOT0 + 60 <= t < SLOT0 + 150                       # noqa: E731
    fac.run_step({}, KEY, ADDR, c.t, _queue_get(c, is_open), c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    assert len(c.sent) > 6 and all(is_open(t) for t, _ in c.sent)
    assert all(b - a >= 25 for (a, _), (b, _) in zip(c.sent, c.sent[1:]))


def test_no_answer_checks_the_wallet_then_sends_the_same_nonce_again(monkeypatch, plain):
    class ReadTimeout(Exception):
        pass
    for paid in (False, True):
        c, n = _Clock(monkeypatch, SLOT0 + 10), []

        def post(u, b):
            n.append(b["nonce"])
            c.t += 100
            if len(n) == 1:
                raise ReadTimeout()
            return 200, {"success": True, "amount": 10, "txHash": "0x1"}, {}
        txs = lambda a: [_grant(int(c.t) - 5)] if paid and n else []            # noqa: E731
        _, out, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), post, sleep=c.sleep, log=lambda m: None, grants_fn=txs)
        assert (out, len(n), len(set(n))) == (("claimed-onchain", 1, 1) if paid else ("claimed", 2, 1))


def test_nonce_reused_signs_a_higher_nonce_and_asks_again_in_the_same_burst(monkeypatch, plain):
    """26/12 13:37Z: lọt vào faucet nhưng 409 vì máy nhà đã dùng nonce cao hơn; đợt dừng luôn, mất lượt."""
    c = _Clock(monkeypatch, SLOT0 + 10)
    ans = iter([EDGE25, (409, {"reason": "nonce_reused"}, {}), (200, {"success": True, "amount": 10, "txHash": "0x1"}, {})])
    _, out, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), c.post(lambda: next(ans)), sleep=c.sleep, log=lambda m: None)
    n = [int(x) for _, x in c.sent]
    assert out == "claimed" and n[0] == n[1] < n[2]


def test_each_burst_starts_with_a_new_nonce_unless_the_faucet_may_have_seen_the_old_one(monkeypatch, plain):
    c = _Clock(monkeypatch, SLOT0 + 10)
    rec, _, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    first = {n for _, n in c.sent}
    rec = json.loads(json.dumps(rec))
    c = _Clock(monkeypatch, SLOT0 + 1210)
    fac.run_step(rec, KEY, ADDR, c.t, _get(), c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    second = {n for _, n in c.sent}
    assert len(first) == len(second) == 1 and int(min(second)) >= (SLOT0 + 1200) * 1000   # cao hơn nonce máy nhà của khung giữa
    # Có lần không rõ kết quả (504) rồi mới bận ở cổng: faucet có thể đã thấy nonce -> đợt sau vẫn dùng lại.
    c, ans = _Clock(monkeypatch, SLOT0 + 10), iter([(504, None, {})] + [EDGE25] * 14)
    rec, _, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), c.post(lambda: next(ans)), sleep=c.sleep, log=lambda m: None)
    held = c.sent[0][1]
    c = _Clock(monkeypatch, SLOT0 + 1210)
    fac.run_step(json.loads(json.dumps(rec)), KEY, ADDR, c.t, _get(), c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    assert {n for _, n in c.sent} == {held}


def test_a_claim_refused_while_signing_is_held_gets_a_new_nonce_in_the_next_burst(monkeypatch, plain):
    """27/12 08:16Z: đơn lọt cổng nhưng faucet ngừng ký, "nothing was reserved". Đợt sau phải ký nonce mới, trừ khi nonce đó
    từng không rõ kết quả."""
    held = (503, {"success": False, "reason": "signing_held", "retryAfterSeconds": 60}, {})
    for first, renewed in ((EDGE25, True), ((504, None, {}), False)):
        c, n = _Clock(monkeypatch, SLOT0 + 5), [0]

        def ans():
            n[0] += 1
            return first if n[0] == 1 else held if n[0] == 2 else EDGE25
        rec, _, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), c.post(ans), sleep=c.sleep, log=lambda *_: None, grants_fn=lambda a: [])
        old = {x[1] for x in c.sent}
        assert len(old) == 1 and len(c.sent) > 2                                # trong đợt vẫn gửi lại cùng nonce
        c2 = _Clock(monkeypatch, SLOT0 + 1205)
        fac.run_step(json.loads(json.dumps(rec)), KEY, ADDR, c2.t, _get(), c2.post(lambda: EDGE25), sleep=c2.sleep,
                     log=lambda *_: None, grants_fn=lambda a: [])
        assert ({x[1] for x in c2.sent}.isdisjoint(old)) is renewed and int(c2.sent[0][1]) >= int(c.sent[0][1])


def test_an_uncertain_nonce_is_replaced_after_30_minutes_and_its_late_money_is_still_seen(monkeypatch, plain):
    """27/12: đơn hết giờ chờ lúc 05:01Z được giữ tới 6 giờ; 06:58Z lọt vào faucet thì 409 nonce_reused vì máy nhà đã dùng nonce cao hơn."""
    c, ans = _Clock(monkeypatch, SLOT0 + 10), iter([(504, None, {})] + [EDGE25] * 14)
    rec, _, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), c.post(lambda: next(ans)), sleep=c.sleep, log=lambda m: None)
    held, logs = c.sent[0][1], []

    def burst(rec, n, **kw):
        c = _Clock(monkeypatch, SLOT0 + 1200 * n + 10)
        rec, out, _ = fac.run_step(json.loads(json.dumps(rec)), KEY, ADDR, c.t, _get(), c.post(EDGE25), sleep=c.sleep, log=logs.append, **kw)
        return rec, out, {x for _, x in c.sent}
    rec, _, sent = burst(rec, 1)
    assert sent == {held} and not any("quá 30 phút" in x for x in logs)
    # Máy nhà chưa có chữ ký mới hơn: giữ chữ ký cũ, không bỏ lượt.
    _, _, sent = burst(rec, 2, signer=lambda r: (r["nonce"], "0x1") if r.get("nonce") else None)
    assert sent == {held}
    new, _, sent = burst(rec, 2)
    assert len(sent) == 1 and int(min(sent)) >= (SLOT0 + 2400) * 1000 and any("quá 30 phút" in x for x in logs)
    assert new["stuck_from"] == int(held) // 1000
    _, out, sent = burst(new, 3, grants_fn=lambda a: [_grant(SLOT0 + 300)])
    assert out == "claimed-onchain" and not sent


def test_an_accepted_claim_is_not_dropped_by_the_age_of_its_nonce(monkeypatch, plain):
    """Đơn đã nhận có mốc 5 phút riêng, tính từ lúc nhận chứ không từ lúc tạo nonce."""
    now = SLOT0 + 2410
    rec = {"wallet": ADDR, "nonce": str((SLOT0 + 10) * 1000), "last_nonce": str((SLOT0 + 10) * 1000), "receipt": "r1", "receipt_at": now - 200}
    c = _Clock(monkeypatch, now)
    rec, _, _ = fac.run_step(rec, KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(EDGE25), sleep=c.sleep, log=lambda m: None,
                             http_status=_status([(202, {"status": "pending"}, {"Retry-After": "600"})] * 9, []))
    assert rec.get("receipt") == "r1" and rec["nonce"] == str((SLOT0 + 10) * 1000)


@pytest.mark.parametrize("late", [5, 295])
@pytest.mark.parametrize("answer", [EDGE25, (502, None, {}), (409, {"reason": "nonce_reused"}, {}), None])
def test_a_burst_never_runs_into_the_other_lanes_window(monkeypatch, plain, late, answer):
    """Mỗi lượt có thể giữ kết nối 100 giây: lượt cuối phải bắt đầu đủ sớm."""
    c = _Clock(monkeypatch, SLOT0 + late)
    starts = []

    def post(u, b):
        starts.append(c.t)
        c.t += 1 if len(starts) % 3 else 100
        if answer is None:
            raise TimeoutError()
        return answer
    rec, out, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), post, sleep=c.sleep, log=lambda m: None)
    assert 2 <= len(starts) <= 15 and starts[-1] <= SLOT0 + 500 and c.t <= SLOT0 + 600
    if answer is None or answer[0] != 409:
        assert rec["next_ts"] == SLOT0 + 1200


def test_a_502_at_the_end_of_a_burst_is_settled_at_the_start_of_the_next(monkeypatch, plain):
    c, ans = _Clock(monkeypatch, SLOT0 + 290), iter([EDGE25] * 6 + [(502, None, {})])
    rec, out, _ = fac.run_step({}, KEY, ADDR, c.t, _get(), c.post(lambda: next(ans)), sleep=c.sleep, log=lambda m: None)
    assert out == "retry:502::burst7" and rec["bad_gateway"] == 1
    rec, old = json.loads(json.dumps(rec)), c.sent[-1][1]
    c = _Clock(monkeypatch, SLOT0 + 1210)
    rec2, out, _ = fac.run_step(rec, KEY, ADDR, c.t, _get(), c.post(EDGE25), sleep=c.sleep, log=lambda m: None)
    assert int(c.sent[0][1]) > int(old) and "bad_gateway" not in rec2
    c = _Clock(monkeypatch, SLOT0 + 1210)
    _, out, _ = fac.run_step(rec, KEY, ADDR, c.t, _get(), c.post(EDGE25), sleep=c.sleep, log=lambda m: None,
                             grants_fn=lambda a: [_grant(SLOT0 + 480)])
    assert out == "claimed-onchain" and not c.sent


def test_github_waits_100_seconds_for_the_answer_to_a_claim(monkeypatch):
    import agent_cron
    seen = {}

    class R:
        status_code, content, headers, text = 200, b"{}", {}, "{}"

        def json(self):
            return {}
    monkeypatch.setattr(agent_cron.requests, "post", lambda url, **kw: seen.update(kw) or R())
    agent_cron._claim_http_post("https://faucet.example/x", {})
    assert seen["timeout"] == (15, 100)


# --- xin có biên nhận trở lại (28/12) ---------------------------------------------------------------------------------
def test_claims_ask_for_a_receipt_unless_switched_off(monkeypatch):
    monkeypatch.delenv("FLOP_FAUCET_ASYNC", raising=False)
    assert fac.async_on()
    monkeypatch.setenv("FLOP_FAUCET_ASYNC", "")              # biến repo chưa đặt
    assert fac.async_on()
    monkeypatch.setenv("FLOP_FAUCET_ASYNC", "off")
    assert not fac.async_on()


def test_a_claim_that_failed_after_acceptance_is_replaced_within_minutes(monkeypatch):
    """28/12: đơn đã nhận rồi 502 liên tục = chuyển tiền hỏng; giữ và gửi lại đúng đơn đó mất hơn 2 giờ mà vẫn hỏng."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    c, logs = _Clock(monkeypatch, SLOT0 + 10), []
    took = (202, {"status": "pending", "receipt": "secret-r"}, {"Retry-After": "30"})

    def status(u, r):
        return (202, {"status": "pending"}, {"Retry-After": "30"}) if c.t < SLOT0 + 130 else (502, None, {fac.BODY_KEY: "<html>Bad gateway"})
    rec, out = {}, ""
    while len(c.sent) < 2 and c.t < SLOT0 + 1800:
        rec, out, _ = fac.run_step(json.loads(json.dumps(rec)), KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(took), sleep=c.sleep,
                                   log=logs.append, http_status=status)
        c.t = max(c.t + 30, rec["next_ts"])
    assert c.sent[1][0] - c.sent[0][0] <= 300 and int(c.sent[1][1]) > int(c.sent[0][1])
    assert sum("gửi đơn mốc" in x for x in logs) == len({n for _, n in c.sent}) == len(c.sent) and "secret-r" not in " ".join(logs)


def test_the_claim_held_by_the_shared_version_is_dropped_at_once(monkeypatch):
    """Bản 28/12 để lại đơn chung đã hỏng mà nó định gửi tới 6 giờ."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    old = str((SLOT0 - 9000) * 1000)
    rec = {"wallet": ADDR, "nonce": old, "last_nonce": old, "seen": old, "edge": [old, False], "last_outcome": "retry:503:faucet_busy:burst15"}
    c = _Clock(monkeypatch, SLOT0 + 10)
    fac.run_step(rec, KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(EDGE25), sleep=c.sleep, log=lambda m: None, http_status=_pending)
    assert c.sent and all(int(n) >= SLOT0 * 1000 for _, n in c.sent)


def _limits(waiting, accepting=True, held=False):
    agent = {**LIMITS["faucet"]["agent"], "queue": {"waiting": waiting, "capacity": 2800, "accepting": accepting}}
    return {"faucet": {"status": "open", "agent": agent, "pendingGrants": 200}, "signingHeld": held}


def test_the_queue_is_logged_when_a_claim_is_accepted_and_when_it_ends(monkeypatch):
    """28/12: faucet ngừng ký là bỏ cả hàng chờ — cần biết đơn vào lúc nào thì ra tiền."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    took = (202, {"status": "pending", "receipt": "secret-r"}, {"Retry-After": "30"})
    paid = (200, {"success": True, "status": "finalized", "amount": 13, "txHash": "0xabc"}, {})
    for final, word in (((502, None, {fac.BODY_KEY: "<html>Bad gateway"}), "502 sau "), (paid, "ĐÃ TRẢ sau ")):
        c, logs = _Clock(monkeypatch, SLOT0 + 10), []

        def get(url):
            if url.endswith("/chain"):
                return 200, ACHAIN
            if c.t < SLOT0 + 40:
                return 200, _limits(0, accepting=False, held=True)
            return 200, _limits(150) if c.t < SLOT0 + 90 else _limits(1900, accepting=False, held=True)
        status = lambda u, r: (202, {"status": "pending"}, {"Retry-After": "30"}) if c.t < SLOT0 + 100 else final
        fac.run_step({}, KEY, ADDR, c.t, get, c.post(took), sleep=c.sleep, log=logs.append, http_status=status)
        got = [x for x in logs if "lúc được nhận" in x]
        assert got and "(thấy cổng mở được" in got[0] and "150/2800 đơn chờ, cổng mở, 200 đơn đã giữ tiền" in got[0]
        end = [x for x in logs if word in x]
        assert end and "1900/2800 đơn chờ, cổng đóng" in end[0] and "NGỪNG KÝ" in end[0]
        assert "secret-r" not in " ".join(logs)


def test_an_unreadable_queue_never_stops_a_claim(monkeypatch):
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    c, logs, took = _Clock(monkeypatch, SLOT0 + 10), [], (202, {"status": "pending", "receipt": "r"}, {"Retry-After": "30"})

    def get(url):
        if url.endswith("/chain"):
            return 200, ACHAIN
        if c.sent:
            raise TimeoutError()
        return 200, LIMITS
    rec, out, _ = fac.run_step({}, KEY, ADDR, c.t, get, c.post(took), sleep=c.sleep, log=logs.append,
                               http_status=lambda u, r: (200, {"status": "finalized", "amount": 13, "txHash": "0x1"}, {}))
    assert out == "claimed-async" and sum("không đọc được hàng chờ" in x for x in logs) == 2
    for bad in (None, [], {}, {"faucet": []}, {"faucet": {"agent": {"queue": {"waiting": "x"}}}}):
        assert fac.queue_state(200, bad) == "" == fac.queue_state(503, _limits(1))


def test_a_claim_still_pending_after_15_minutes_is_replaced_in_the_same_run(monkeypatch):
    """29/12: faucet bỏ đơn mà vẫn báo pending — đang hỏi dở mà quá 15 phút thì ký đơn mới ngay, không chờ 30 phút."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    c, logs = _Clock(monkeypatch, SLOT0 + 10), []
    old = str((SLOT0 - 800) * 1000)
    rec = {"wallet": ADDR, "nonce": old, "last_nonce": old, "receipt": "secret-r", "receipt_at": SLOT0 - 800}
    fac.run_step(rec, KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(EDGE25), sleep=c.sleep, log=logs.append,
                 http_status=lambda u, r: (202, {"status": "pending"}, {"Retry-After": "30"}))
    assert c.sent and SLOT0 + 100 < c.sent[0][0] <= SLOT0 + 135 and all(int(n) > int(old) for _, n in c.sent)
    assert any("treo 15 phút" in x for x in logs) and "secret-r" not in " ".join(logs)


def test_a_claim_paid_ten_minutes_after_acceptance_is_kept_across_runs(monkeypatch):
    """29/12 hai đơn ra tiền sau 271 và 297 giây: trả chậm hơn nữa thì vẫn phải giữ biên nhận, không xin đơn khác."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    c, took = _Clock(monkeypatch, SLOT0 + 10), (202, {"status": "pending", "receipt": "r"}, {"Retry-After": "30"})
    paid = (200, {"status": "finalized", "amount": 13, "txHash": "0x1"}, {})
    status = lambda u, r: paid if c.t >= SLOT0 + 610 else (202, {"status": "pending"}, {"Retry-After": "30"})     # noqa: E731
    rec, outs = _runs(c, _get(chain=ACHAIN), c.post(took), 3, http_status=status)
    assert outs[-1] == "claimed-async" and set(outs[:-1]) == {"async-pending"} and len(c.sent) == 1
    assert rec["claims"][-1]["amount"] == 13


@pytest.mark.parametrize("status", [502, 404])
def test_claims_that_fail_after_acceptance_never_count_as_a_bad_signature(monkeypatch, status):
    """Hai đơn đã nhận rồi hỏng nhanh trong một đợt từng làm bot nghỉ xin 7 ngày (sig-unsupported)."""
    monkeypatch.delenv("FLOP_FAUCET_SLOT_OFFSET_MIN", raising=False)
    c = _Clock(monkeypatch, SLOT0 + 10)
    took = (202, {"status": "pending", "receipt": "r"}, {"Retry-After": "3"})
    rec, out, alert = fac.run_step({}, KEY, ADDR, c.t, _get(chain=ACHAIN), c.post(took), sleep=c.sleep, log=lambda m: None,
                                   http_status=lambda u, r: (status, None, {}))
    assert "sig-unsupported" not in out and alert is None and rec["next_ts"] - c.t <= 1200
    gaps = [b[0] - a[0] for a, b in zip(c.sent, c.sent[1:])]
    assert 3 <= len(c.sent) <= 15 and all(g >= 20 for g in gaps[1:]) and c.sent[-1][0] <= SLOT0 + 580


def _flaky_get(bad, reads, exc=TimeoutError):
    """GET hỏng `bad` lần đầu rồi trả lời như thường."""
    good = _get()

    def get(url):
        reads.append(url.rsplit("/", 1)[-1])
        if len(reads) <= bad:
            raise exc()
        return good(url)
    return get


def test_a_slow_faucet_read_is_retried_inside_the_same_window(monkeypatch):
    """01/01 00:35 (giờ VN): một lần đọc /chain quá hạn làm bot nghỉ 15 phút và mất cả khung xin dù chưa gửi đơn nào."""
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", "15")
    start = 1_795_599_600 + 900                                     # đầu khung GitHub (:15)
    ok = (200, {"success": True, "amount": 10, "txHash": "0x9"}, None)
    sent, naps, reads, logs = [], [], [], []
    rec, out, _ = fac.run_step({}, KEY, ADDR, start + 40, _flaky_get(3, reads), _post([ok], sent), sleep=naps.append, log=logs.append)
    assert out == "claimed" and len(sent) == 1 and naps[:3] == [fac.READ_RETRY_SEC] * 3
    assert sum("chưa gửi đơn" in x for x in logs) == 3

    sent, naps, reads = [], [], []                                  # hỏng mãi: không gửi gì, lượt kế tiếp thử lại sớm
    rec, out, _ = fac.run_step({}, KEY, ADDR, start + 40, _flaky_get(99, reads), _post([], sent), sleep=naps.append, log=lambda *_: None)
    assert out == "error-read:TimeoutError" and not sent and len(reads) == fac.READ_TRIES
    assert rec["next_ts"] == start + 40 + fac.SPREAD_ERROR_RETRY and not rec.get("nonce")

    sent, reads = [], []                                            # ngoài khung: không đọc, không gửi
    out = fac.run_step({}, KEY, ADDR, start + 700, _flaky_get(0, reads), _post([], sent), sleep=naps.append, log=lambda *_: None)[1]
    assert out == "wait-slot" and not reads and not sent


def test_a_faucet_read_is_not_retried_without_a_sleep_or_when_the_window_is_nearly_over(monkeypatch):
    reads = []
    rec, out, _ = fac.run_step({}, KEY, ADDR, NOW, _flaky_get(99, reads), _post([], []))
    assert out == "error-read:TimeoutError" and len(reads) == 1 and rec["next_ts"] == int(NOW) + fac.NETWORK_RETRY
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", "15")
    monkeypatch.setattr(fac, "READ_NEED_SEC", 10 ** 6)
    reads, naps = [], []
    out = fac.run_step({}, KEY, ADDR, 1_795_599_600 + 940, _flaky_get(99, reads), _post([], []), sleep=naps.append, log=lambda *_: None)[1]
    assert out == "error-read:TimeoutError" and len(reads) == 1 and not naps


@pytest.mark.parametrize("status,body", [(404, None), (404, ""), (502, "<html>"), (200, {"network": "devnet", "genesisHash": "0x12"})])
def test_a_failed_faucet_read_is_not_taken_for_a_wrong_network(monkeypatch, status, body):
    """01/01 11:43Z (giờ UTC): faucet trả 404 rỗng ở mọi đường đọc; hiểu là sai mạng thì nghỉ 1 giờ, mất cả ba khung xin."""
    monkeypatch.setenv("FLOP_FAUCET_SLOT_OFFSET_MIN", "15")
    at, sent = 1_795_599_600 + 940, []
    rec, out, _ = fac.run_step({}, KEY, ADDR, at, lambda url, *a, **k: (status, body), _post([], sent), sleep=lambda s: None, log=lambda *_: None)
    assert not sent and not rec.get("nonce")
    if status == 200:
        assert out.startswith("chain-mismatch:devnet") and rec["next_ts"] == at + 3600       # sai mạng thật: vẫn không ký, nghỉ lâu
    else:
        assert out == f"error-read:HTTP{status}" and rec["next_ts"] == at + fac.SPREAD_ERROR_RETRY


@pytest.mark.parametrize("amount,kept", [(25, 25), (3400, 3400), (10000, 10000), (25 * 10 ** 18, None)])
def test_large_refills_are_recorded_up_to_the_faucet_cap(amount, kept):
    """Faucet cấp gấp đôi số đã chi, tới 10.000 FLOP mỗi 24 giờ: khoản trên 1.000 từng bị coi là sai đơn vị."""
    get = _flaky_get(0, [])
    rec, out, alert = fac.run_step({}, KEY, ADDR, NOW, get, _post([(200, {"success": True, "amount": amount, "txHash": "0x9"}, None)], []))
    assert out == "claimed" and rec["claims"][-1]["amount"] == kept
    assert (f"nhận {amount:g} FLOP" if kept else "nhận ? FLOP") in alert
