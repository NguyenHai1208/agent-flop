"""Gửi yêu cầu xin faucet testnet đã ký sẵn (tools/presign_faucet.py) — chạy theo lịch trên máy nhà. Không cần seed.

THEO ĐỢT (mặc định, hàm run_watch với spread=0): mỗi 20 phút một đợt tới 15 lượt, bắt đầu trong :05-:10, :25-:30, :45-:50 UTC —
so le với agent GitHub (:15/:35/:55). Chỉ gửi khi faucet báo đang nhận (xem lại mỗi 6 giây); bận thì chờ đúng giờ faucet hẹn, tối
thiểu 20 giây; được nhận thì giữ biên nhận và hỏi tới kết quả cuối; 502 lúc gửi thì xem ví sau 60 giây, chưa có tiền thì dùng chữ ký kế tiếp.
Hai làn CHUNG MỘT ĐƠN: cùng tính ra một chữ ký từ lần nhận gần nhất trên chain, giữ tối đa 6 giờ (flop_agent_claim.shared_slot).

CANH HÀNG ĐỢI (FAUCET_WATCH=on): Task Scheduler gọi mỗi 5 phút, mỗi lần chạy ~4,5 phút nên gần như liên tục.
Ví đã chi đủ kể từ lần nhận trước thì đọc cờ hàng đợi của faucet mỗi 6 giây, mở là gửi ngay, bận thì gửi lại đúng số giây
faucet hẹn với cùng chữ ký; được nhận thì hỏi biên nhận tới kết quả cuối (cùng mã với agent: flop_agent_claim.run_step).
Chữ ký mới chỉ có mỗi 20 phút (theo khung đã ký sẵn).

CÁCH CŨ TRƯỚC 25/12 (hàm run, FAUCET_WATCH=off): Mỗi lần chạy (Task Scheduler mỗi 5 phút; script tự bỏ qua khi chưa tới giờ):
1. Chưa tới `next_ts` (20 phút sau lần nhận gần nhất, hoặc giờ faucet hẹn) -> thoát ngay, KHÔNG gọi faucet.
2. Luật cấp lại (11/12): ví vừa nhận faucet (explorer, kể cả agent GitHub nhận) -> chờ 20 phút; sau đó chỉ xin khi ví
   đã tự gửi giao dịch (mở kênh compute) sau khoản đó, tức đã chi; chưa chi thì hẹn 20 phút, thoát.
3. Faucet phải báo đúng testnet + genesis và đang mở (/chain, /limits); không thì hẹn 30 phút.
4. Gửi chữ ký: nonce đang dở (lần trước lỗi tạm thời) dùng LẠI — faucet hứa cùng nonce không trả hai lần; không có thì
   lấy khung đã tới giờ gần nhất chưa dùng. Faucet bận / 5xx -> thử lại mỗi 20 giây, tối đa 15 lượt (~5 phút), giữ
   nonce; vẫn bận thì đợt sau bắt đầu 20 phút sau ĐẦU đợt này. Kết quả cuối: cấp -> hẹn 20 phút (xin lại khi đã chi); từ chối -> bỏ nonce đó, hẹn đúng giờ faucet báo (không báo: 1-6 giờ).
   Không bao giờ gõ lặp khi bị từ chối (hướng dẫn chính thức: "Never retry a refusal in a loop").

CHỈ GỬI TỪ IP ĐÃ GHIM: có file allowed_ip.txt cạnh file chữ ký (mỗi dòng một IP) thì trước khi gửi, script hỏi IP công
khai hiện tại của máy (IPv4 + IPv6); không trùng IP nào trong file / không hỏi được -> KHÔNG gửi lượt này (không dùng
nonce, không đổi hẹn), thử lại lượt sau. Ghim IP hiện tại:  python tools/send_presigned_claim.py --set-ip auto
(hoặc --set-ip 1.2.3.4). Bỏ ghim: --set-ip off.

Cách chạy:  python tools/send_presigned_claim.py   (mặc định đọc %USERPROFILE%\\.flop-faucet\\faucet_presigned.json)
Trạng thái lưu cạnh file chữ ký (faucet_presigned_state.json). Đặt lịch: tools/install_faucet_task.ps1.
"""

# ======================= ĐIỀN PROXY Ở ĐÂY =======================
# Mọi request của script (faucet, explorer, kiểm IP) đi qua proxy HTTP cố định này. Để trống "" = không dùng proxy.
#   PROXY_URL = "http://203.0.113.10:8080"
#   PROXY_URL = "http://user:pass@203.0.113.10:8080"      (mật khẩu có ký tự đặc biệt: mã hoá %, vd @ -> %40)
#   PROXY_URL = "socks5h://user:pass@203.0.113.10:1080"   (proxy SOCKS5; cần: python -m pip install pysocks)
# Lưu ý: tải lại code (pin_faucet_ip.ps1, new_wallet_windows.ps1) sẽ ghi đè file này -> có thể đặt proxy trong file
# %USERPROFILE%\.flop-faucet\proxy_url.txt (một dòng) hoặc biến môi trường FAUCET_PROXY_URL; PROXY_URL ở đây thắng.
PROXY_URL = ""
PROXY_TIMEOUT = 15          # giây, cho request khi dùng proxy (kết nối + đọc); lượt gửi yêu cầu xin chờ trả lời tới 100 giây
# ================================================================

import argparse
import json
import os
import sys
import time
from pathlib import Path

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import requests  # noqa: E402

import flop_agent_claim as fac  # noqa: E402
from claim_faucet import UA, http_get, http_post  # noqa: E402

DEFAULT_FILE = Path(os.environ.get("USERPROFILE") or Path.home()) / ".flop-faucet" / "faucet_presigned.json"
EXPLORER = "https://testnet.flopscan.io"
TRIES = 15                         # mỗi đợt 15 lượt (cách nhau PAUSE_SEC), các đợt cách nhau 20 phút
PAUSE_SEC = 20
CLOSED_WAIT = 600                     # faucet đóng / hết tiền: kiểm lại sau 10 phút
TRANSIENT_WAIT = 900
# Faucet vẫn bận sau một đợt TRIES x PAUSE_SEC (~5 phút): đợt sau bắt đầu 20 phút sau ĐẦU đợt này (theo yêu cầu: mỗi
# 20 phút một đợt, mỗi đợt 15 lượt). Lưu ý đã đo: 02/12 gửi dày (32 POST/~15 phút) và 03/12 (22 POST/~18 phút) đều bị
# Cloudflare 429 và bắt nghỉ 1 giờ. Nhịp này có thể chạm ngưỡng đó; khi bị 429, script GIỮ nonce và nghỉ đúng thời gian
# chặn (EDGE_LIMIT_WAIT + biên) rồi mới gửi lại — không bao giờ gửi tiếp khi đang bị chặn.
BUSY_WAIT = 1200
# Khung giờ của máy nhà: chỉ BẮT ĐẦU đợt ở phút :05-:10, :25-:30, :45-:50 UTC và xong trước :15/:35/:55 — khung
# :15/:35/:55 là của agent GitHub, hai bên không xin cùng lúc. Đổi: biến môi trường FAUCET_SLOT_OFFSET_MIN (0-19, "off" tắt).
SLOT_OFFSET_MIN = fac.HOME_SLOT_OFFSET_MIN
# Luật faucet 11/12: cấp lại = 2 x số đã chi qua kênh compute (tối thiểu 10, trần 1000/ví/24 giờ), KHÔNG còn chờ 24 giờ:
# đã chi >= 0.425 FLOP kể từ lần cấp trước là xin lại được. Sau một lần cấp chỉ chờ REFILL_WAIT (đúng nhịp khung ký sẵn
# 20 phút) và chỉ gửi khi explorer thấy ví đã tự gửi giao dịch (mở kênh) sau lần cấp đó — chưa chi thì không gửi, để
# khỏi phí lượt theo IP (3 lần/IP/24 giờ).
REFILL_WAIT = 1200
SPEND_MISSING_WAIT = 1200
STALE_SLOT_SEC = 6 * 3600          # khung đã quá giờ lâu hơn chừng này thì bỏ qua (dùng khung mới hơn)
# Cloudflare trước faucet chặn theo IP (429 trang HTML, "error code: 1015") khi gửi dày: KHÔNG phải faucet từ chối
# (yêu cầu chưa tới faucet) -> giữ nguyên nonce, nghỉ chừng này rồi thử lại. Testnet 01/12 08:38Z: faucet trả 503
# "Faucet busy; retry with the same nonce" + Retry-After 1, nhưng thử lại sau ~1 giây thì lần thứ 4 đã bị Cloudflare
# 429 -> nhịp 20 giây giữ nguyên.
EDGE_LIMIT_WAIT = 900
# Giờ hẹn sau khi bị Cloudflare chặn tính từ LÚC BỊ CHẶN (đầu lượt + các lần nghỉ đã ngủ) cộng biên này. 02/12: chặn lúc
# 10:44:55Z (Retry-After 1 giờ) nhưng hẹn tính từ đầu lượt 10:44:30 -> 11:44:31 gửi sớm 24 giây, lại bị 429.
EDGE_MARGIN_SEC = 60


def wallet_txs(address: str):
    for i in range(3):
        try:
            r = requests.get(f"{EXPLORER}/api/accounts/{address}/transactions", params={"limit": "50"},
                             headers={"User-Agent": UA}, timeout=20)
            if r.status_code < 500:
                r.raise_for_status()
                d = r.json()
                d = d.get("data") if isinstance(d, dict) else d
                return d if isinstance(d, list) else []
        except requests.RequestException:
            pass
        time.sleep(2 * (i + 1))
    return None                                      # không đọc được: không kết luận gì


def _migrate_refill(state: dict) -> None:
    """Lịch cũ hẹn 24 giờ sau lần nhận (trước luật cấp lại 11/12): bỏ hẹn đó một lần để xin theo luật mới."""
    if state.get("refill_rules") == 1:
        return
    state["refill_rules"] = 1
    ok, nxt = int(state.get("last_ok_ts") or 0), int(state.get("next_ts") or 0)
    if ok and nxt - ok >= fac.DAY:
        state["next_ts"] = ok + REFILL_WAIT


def _spent_since(txs, address: str, since: int) -> bool:
    """Ví đã TỰ gửi giao dịch thành công (mở kênh compute...) sau `since` chưa — dấu hiệu đã chi phần vừa cấp."""
    for t in txs or []:
        if not isinstance(t, dict) or t.get("success") is not True or not fac._same_account(t.get("sender"), address):
            continue
        try:
            if int(t.get("timestamp")) // 1000 > since:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _load(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def _save(path: Path, data) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def http_status(url: str, receipt: str):
    """GET trạng thái claim bất đồng bộ; biên nhận chỉ đi trong header Authorization (không vào URL, không in ra)."""
    r = requests.get(url, headers={"User-Agent": UA, "Authorization": f"Bearer {receipt}"}, timeout=20)
    try:
        data = r.json() if r.content else None
    except ValueError:
        data = None
    return r.status_code, data, fac.with_body(r.status_code, data, r.headers, r.text)


def _poll(state: dict, base: str, now: float, status) -> tuple:
    """Hỏi trạng thái biên nhận đang chờ. ("done", kết quả) | ("pending", giây chờ) | ("lost", None)."""
    try:
        st, body, hdr = status(f"{base}{fac.STATUS_PATH}", state["receipt"])
    except Exception as e:
        state["next_ts"] = now + TRANSIENT_WAIT
        return "done", f"error-status:{type(e).__name__}"
    body = body if isinstance(body, dict) else {}
    s = str(body.get("status") or "").lower()
    wait = fac._wait_s(hdr, body)
    nonce = state.get("pending")
    if st == 200 and s in ("included", "finalized"):
        if nonce:
            state.setdefault("used", []).append(nonce)
        for k in ("pending", "receipt", "receipt_at"):
            state.pop(k, None)
        state["last_ok_ts"] = int(now)
        state["next_ts"] = int(now) + REFILL_WAIT
        state["last_tx"] = str(body.get("txHash") or "")[:80]
        return "done", f"claimed-async:{state['last_tx'][:18]}"
    if st == 502 or s == "transfer_failed":
        if nonce:
            state.setdefault("used", []).append(nonce)     # kết quả cuối, chưa trả: lần sau dùng chữ ký nonce cao hơn
        for k in ("pending", "receipt", "receipt_at"):
            state.pop(k, None)
        state["next_ts"] = now + 60
        return "done", "async-transfer-failed"
    if st in (200, 202) and s in ("", "pending", "queued", "submitted", "reserved", "processing"):
        return "pending", (wait if wait is not None else 60)
    if st in (401, 403, 404, 410):
        state.pop("receipt", None)
        return "lost", None
    state["next_ts"] = now + (max(60, wait) if wait is not None else 300)
    return "done", f"async-status:{st}:{s or '-'}"


def _wait_receipt(state: dict, base: str, now: float, status, sleep, first_wait, slept: int):
    """Chờ + hỏi trạng thái trong lượt khi faucet hẹn ngắn; không thì hẹn lượt sau. None = faucet quên biên nhận."""
    w = first_wait
    for _ in range(fac.ASYNC_POLLS):
        if w > fac.ASYNC_POLL_MAX_SEC:
            break
        sleep(max(1, w))
        slept += max(1, w)
        kind, val = _poll(state, base, now + slept, status)
        if kind == "lost":
            return None
        if kind == "done":
            return val
        w = val
    state["next_ts"] = now + slept + max(15, w)
    return "async-pending"


def pick(doc: dict, state: dict, now: float):
    """Chữ ký sẽ gửi: nonce đang dở nếu có; không thì khung đã tới giờ (không quá STALE_SLOT_SEC) mới nhất chưa dùng."""
    claims = [c for c in doc.get("claims") or [] if isinstance(c, dict)]
    pend = state.get("pending")
    if pend:
        for c in claims:
            if c.get("nonce") == pend:
                return c
    used = set(state.get("used") or [])
    # Faucet đòi nonce CAO HƠN nonce đã có kết quả cuối: không bao giờ quay lại khung cũ hơn nonce đã dùng.
    hi = max((int(n) for n in used if str(n).isdigit()), default=-1)
    due = [c for c in claims if c.get("nonce") not in used and int(c.get("nonce") or 0) > hi
           and now - STALE_SLOT_SEC <= int(c.get("not_before") or 0) <= now]
    return max(due, key=lambda c: int(c["not_before"])) if due else None


def run(doc: dict, state: dict, now: float, *, get=http_get, post=http_post, txs_fn=wallet_txs, sleep=time.sleep,
        log=print, status=http_status) -> str:
    """Một lượt; sửa `state` tại chỗ; trả kết quả ngắn."""
    addr, gen = doc.get("address") or "", str(doc.get("genesis") or "").lower()
    _migrate_refill(state)
    if now < int(state.get("next_ts") or 0):
        return "wait"
    txs = txs_fn(addr)
    if txs is not None:
        recent = [g for g in fac.incoming_grants(txs, addr) if now - g["ts"] < fac.DAY and fac.MIN_GRANT <= g["amount"] <= fac.MAX_AMOUNT]
        if recent:
            last = max(g["ts"] for g in recent)
            if last > int(state.get("last_ok_ts") or 0):
                state.pop("pending", None)                  # khoản cấp MỚI (agent GitHub hoặc máy này): nonce dở đã xong
                state.pop("receipt", None)
            state["last_ok_ts"] = max(int(state.get("last_ok_ts") or 0), last)
            if now - last < REFILL_WAIT:
                state["next_ts"] = last + REFILL_WAIT
                return "already-granted"
            if not _spent_since(txs, addr, last):
                state["next_ts"] = now + REFILL_WAIT        # chưa chi phần vừa cấp: chưa xin (không phí lượt theo IP)
                return "wait-spend"
    base = fac.base_url()
    if state.get("receipt") and state.get("pending"):
        if now - int(state.get("receipt_at") or now) > fac.ASYNC_MAX_AGE:
            state.pop("receipt", None)
        else:
            kind, val = _poll(state, base, now, status)
            if kind == "pending":
                val = _wait_receipt(state, base, now, status, sleep, val, 0)
                if val is not None:
                    return val
            elif kind == "done":
                return val
    slot = fac.slot_offset("FAUCET_SLOT_OFFSET_MIN", SLOT_OFFSET_MIN)
    slot_ok, slot_left, slot_next = fac.slot_info(now, slot)
    if not slot_ok:
        state["next_ts"] = int(now) + slot_next          # ngoài khung của máy nhà (khung kia của GitHub): hẹn đầu khung sau
        return "wait-slot"
    tries = fac.slot_tries(TRIES, PAUSE_SEC, slot_left)
    try:
        cs, chain = get(f"{base}/chain")
        ls, lim = get(f"{base}/limits")
    except Exception as e:
        state["next_ts"] = now + TRANSIENT_WAIT
        return f"error-read:{type(e).__name__}"
    chain = chain if isinstance(chain, dict) else {}
    if cs != 200 or chain.get("network") != "testnet" or str(chain.get("genesisHash") or "").lower() != gen \
            or gen != fac.expected_genesis():
        state["next_ts"] = now + 3600
        return "chain-mismatch"                       # chữ ký chỉ hợp lệ cho đúng genesis đã ký
    fau = (lim or {}).get("faucet") if isinstance(lim, dict) else None
    fau = fau if isinstance(fau, dict) else {}
    path = ((fau.get("agent") or {}) if isinstance(fau.get("agent"), dict) else {}).get("claimPath")
    if ls != 200 or fau.get("status") != "open" or not isinstance(path, str) or not path.startswith("/"):
        state["next_ts"] = now + CLOSED_WAIT
        return f"faucet-closed:{fau.get('status')}"
    c = pick(doc, state, now)
    if c is None:
        later = [int(x.get("not_before") or 0) for x in doc.get("claims") or [] if int(x.get("not_before") or 0) > now]
        left = len(later)
        # Chờ tới khung ký sẵn kế tiếp (thường <= 20 phút), không quá CLOSED_WAIT.
        state["next_ts"] = min(now + CLOSED_WAIT, min(later)) if later else now + CLOSED_WAIT
        return "no-signature" if left else "no-signature:file-exhausted"
    use_async = chain.get("asyncClaims") is True
    state["pending"] = c["nonce"]
    queued = False
    slept = 0                                           # giây đã ngủ trong lượt (giờ thật = now + slept)
    for i in range(tries):
        try:
            req = {"address": addr, "nonce": c["nonce"], "signature": c["signature"]}
            if use_async:
                req["async"] = True                     # làn bất đồng bộ (không nằm trong chữ ký: ký sẵn vẫn dùng được)
            st, body, hdr = post(f"{base}{path}", req)
        except Exception as e:
            st, body, hdr = 0, {"reason": type(e).__name__}, {}
        edge = not isinstance(body, dict)               # không phải JSON của faucet (trang lỗi của Cloudflare)
        body = body if isinstance(body, dict) else {}
        reason = str(body.get("reason") or "")[:60]
        detail = reason or str(body.get("error") or "")[:60]   # faucet 01/12 trả {"error": "Faucet busy; ..."}
        wait = fac._wait_s(hdr, body)
        if st == 202 and use_async and body.get("receipt"):
            state["receipt"] = str(body["receipt"])[:1024]
            state["receipt_at"] = int(now + slept)
            out = _wait_receipt(state, base, now, status, sleep, wait if wait is not None else 30, slept)
            if out is not None:
                return out
            continue                                    # faucet quên biên nhận ngay: gửi lại cùng nonce
        if st == 200 and body.get("success") is True:
            state.setdefault("used", []).append(c["nonce"])
            state.pop("pending", None)
            state["last_ok_ts"] = int(now)
            state["next_ts"] = int(now) + REFILL_WAIT
            state["last_tx"] = str(body.get("txHash") or "")[:80]
            return f"claimed:{state['last_tx'][:18]}"
        queued = queued or reason == "grant_pending"
        if reason == "agent_spend_missing":
            # Faucet chưa thấy khoản chi finalized của phần cấp trước: nonce này xong, thử lại sau 20 phút (không 6 giờ).
            state.setdefault("used", []).append(c["nonce"])
            state.pop("pending", None)
            state["next_ts"] = now + slept + (min(wait, SPEND_MISSING_WAIT) if wait else SPEND_MISSING_WAIT)
            state["last_refusal"] = f"{st}:{reason}"
            return f"refused:{st}:{reason}"
        if "nonce" in reason.lower() and st in (400, 409, 422):
            # Nonce thấp hơn nonce agent GitHub vừa dùng (hai nơi xin song song): bỏ khung này, khung 20 phút kế tiếp
            # có nonce cao hơn — không nghỉ 6 giờ.
            state.setdefault("used", []).append(c["nonce"])
            state.pop("pending", None)
            state["next_ts"] = now + slept + 300
            state["last_refusal"] = f"{st}:{reason}"
            return f"refused-nonce:{st}:{reason}"
        if reason == "agent_daily_cap" and wait is None:
            wait = fac._eligible_wait(body, int(now))        # đủ trần 1000/24 giờ: chờ đúng nextEligibleAt
        if st == 429 and edge:
            # Cloudflare chặn tần suất theo IP: yêu cầu chưa tới faucet -> giữ nonce đang dở, nghỉ rồi thử lại.
            # Nếu faucet thật ra đã cấp (grant_pending trước đó), lượt sau thấy khoản nhận trên explorer.
            state["next_ts"] = now + slept + max(EDGE_LIMIT_WAIT, wait or 0) + EDGE_MARGIN_SEC
            state["last_refusal"] = "429:edge-rate-limit"
            return "edge-rate-limited:429"
        if reason == "transfer_failed" or (reason == "faucet_busy" and body.get("queue") != "busy"):
            # Kết quả cuối với nonce này (faucet_busy do hàng đợi CỦA faucet: grant bị rút, nonce ghi là hỏng) -> dùng
            # chữ ký nonce CAO HƠN. Chỉ queue="busy" (đầy ở edge/proxy) mới gửi lại cùng nonce.
            state.setdefault("used", []).append(c["nonce"])
            state.pop("pending", None)
            nxt = pick(doc, state, now + slept)
            if nxt is not None and int(nxt["nonce"]) > int(c["nonce"]) and i < tries - 1 and (wait or 0) <= PAUSE_SEC:
                log(f"[{i + 1}/{tries}] faucet {reason} — nonce cũ hỏng, chờ {PAUSE_SEC}s rồi dùng chữ ký nonce mới")
                sleep(PAUSE_SEC)
                slept += PAUSE_SEC
                c = nxt
                state["pending"] = c["nonce"]
                continue
            state["next_ts"] = now + slept + max(60, wait or 0)
            state["last_refusal"] = f"{st}:{reason}"
            return f"retry-new-nonce:{st}:{reason}"
        if st >= 500 or st == 0 or reason in ("retry_later", "indexer_unavailable", "grant_pending", "faucet_busy",
                                              "daily_cap"):
            log(f"[{i + 1}/{tries}] faucet bận ({st} {detail}) — chờ {PAUSE_SEC}s, giữ nguyên nonce")
            if i < tries - 1:
                sleep(PAUSE_SEC)
                slept += PAUSE_SEC
            continue
        # Kết quả cuối (4xx): nonce này xong; hẹn đúng giờ faucet báo, không có thì 1 giờ (429) hoặc 6 giờ.
        state.setdefault("used", []).append(c["nonce"])
        state.pop("pending", None)
        if queued and st in (409, 429):
            # Faucet đã NHẬN yêu cầu này (grant_pending: đang xếp hàng cấp) rồi chặn gửi lại: coi là ĐÃ NHẬN, xin lại sau
            # 24 giờ. Testnet 30/11 07:04Z: grant_pending x3 rồi 429 -> 10 FLOP về ví 07:05Z, nhưng lịch coi là bị từ
            # chối và sẽ xin lại (bị từ chối) mỗi giờ suốt 24 giờ.
            state["last_ok_ts"] = int(now)
            state["next_ts"] = int(now) + REFILL_WAIT
            state["last_refusal"] = f"{st}:{reason} (sau grant_pending)"
            return f"granted-queued:{st}"
        state["next_ts"] = now + (max(60, wait) if wait is not None else (3600 if st == 429 else fac.REFUSE_MIN))
        state["last_refusal"] = f"{st}:{reason}"
        return f"refused:{st}:{reason}"
    # Vẫn bận sau cả đợt: lượt lịch sau thử lại CÙNG nonce — đúng đầu khung kế tiếp của máy nhà (không lịch khung: 20 phút).
    state["next_ts"] = now + (slot_next if slot is not None else BUSY_WAIT)
    return "busy-retry-later"


WATCH_RUN_SEC = 270                # mỗi lần chạy canh tối đa chừng này giây kể từ lúc khởi động: xong trước lần gọi sau (5 phút)
WATCH_SPREAD_SEC = 60              # nhịp khi không đọc được cờ hàng đợi
WATCH_SPEND_SEC = 120              # ví chưa chi phần vừa cấp: xem lại sau chừng này


def mode() -> str:
    """FAUCET_WATCH: rỗng = "burst" (theo đợt), on = "watch" (canh hàng đợi liên tục), off = "old" (hàm run trước 25/12)."""
    v = os.environ.get("FAUCET_WATCH", "").strip().lower()
    return "old" if v in ("0", "off", "false", "no") else "watch" if v in ("1", "on", "true", "yes") else "burst"


def paid_since(address: str, since: int):
    """FLOP đã quyết toán (PAID) cho miner từ mốc `since` (giây) theo explorer; None = không đọc được."""
    try:
        r = requests.get(f"{EXPLORER}/api/compute-channels", params={"agent": address, "limit": "50"},
                         headers={"User-Agent": UA}, timeout=20)
        rows = r.json().get("data") if r.status_code == 200 else None
        if not isinstance(rows, list):
            return None
        return sum(int(c.get("escrow") or 0) for c in rows if isinstance(c, dict) and c.get("paymentStatus") == "PAID"
                   and fac._same_account(c.get("agent"), address) and int(c.get("updatedAt") or 0) // 1000 > since) / 1e18
    except (requests.RequestException, ValueError, TypeError, AttributeError):
        return None


def due(state: dict, now: float) -> bool:
    """Lần chạy này có thể gửi yêu cầu không (quyết định kiểm IP ghim và giữ máy thức). Hai kiểu mới bỏ qua hẹn của cách cũ."""
    if mode() == "old":
        return now >= int(state.get("next_ts") or 0)
    rec = state.get("watch")
    return not isinstance(rec, dict) or now >= int(rec.get("next_ts") or 0) - (WATCH_SPREAD_SEC if mode() == "watch" else 0)


def run_watch(doc: dict, state: dict, now: float, *, get=http_get, post=http_post, txs_fn=wallet_txs, sleep=time.sleep,
              log=None, status=http_status, paid_fn=paid_since, run_sec: float = WATCH_RUN_SEC) -> str:
    """Một lần chạy kiểu theo đợt hoặc canh hàng đợi (mode()); bản ghi của run_step nằm trong state["watch"]. Trả kết quả ngắn."""
    addr, gen = doc.get("address") or "", str(doc.get("genesis") or "").lower()
    spread = WATCH_SPREAD_SEC if mode() == "watch" else 0
    if log is None:
        def log(m):
            print(f"{time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())} {m}")
    if gen != fac.expected_genesis():
        state["next_ts"] = now + 3600
        return "chain-mismatch"                       # chữ ký chỉ hợp lệ cho đúng genesis đã ký
    rec = state.get("watch")
    if not isinstance(rec, dict) or rec.get("wallet") != addr:
        # Lần đầu canh: nối tiếp nonce / biên nhận đang dở của cách cũ, không dùng lại nonce đã có kết quả cuối.
        used = [int(n) for n in state.get("used") or [] if str(n).isdigit()]
        rec = {"wallet": addr, "nonce": state.get("pending"), "last_ok_ts": int(state.get("last_ok_ts") or 0),
               "last_nonce": str(max(used)) if used else None}
        if state.get("receipt") and state.get("pending"):
            rec.update(receipt=state["receipt"], receipt_at=int(state.get("receipt_at") or now))
        if str(state.get("last_outcome") or "").startswith("edge-rate"):
            rec["next_ts"] = int(state.get("next_ts") or 0)              # đang bị chặn IP: vẫn nghỉ hết giờ
        for k in ("pending", "receipt", "receipt_at"):
            state.pop(k, None)
    state["watch"] = rec
    if not due(state, now):
        state["next_ts"] = int(rec["next_ts"])
        return "wait"
    txs = txs_fn(addr)
    if txs is not None:
        known = {c.get("tx") for c in rec.get("claims") or [] if isinstance(c, dict)}
        for g in sorted(fac.incoming_grants(txs, addr), key=lambda g: g["ts"]):
            if g["tx"] in known or not fac.MIN_GRANT <= g["amount"] <= fac.MAX_AMOUNT or now - g["ts"] > fac.DAY:
                continue
            rec.setdefault("claims", []).append({"ts": g["ts"], "amount": g["amount"], "tx": g["tx"], "tier": "onchain"})
            if g["ts"] > int(rec.get("last_ok_ts") or 0):
                log(f"[claim] ví đã nhận {g['amount']:g} FLOP lúc {time.strftime('%H:%M:%SZ', time.gmtime(g['ts']))}")
                rec["last_ok_ts"], rec["nonce"] = g["ts"], None          # nonce / biên nhận đang dở đã xong
                rec.pop("receipt", None)
        last = int(rec.get("last_ok_ts") or 0)
        if last and not rec.get("receipt"):
            paid = paid_fn(addr, last)
            need = fac._num(rec.get("min_refill")) or fac.DEFAULT_MIN_REFILL_SPEND
            if paid < need if paid is not None else not _spent_since(txs, addr, last):
                state["next_ts"] = rec["next_ts"] = int(now) + WATCH_SPEND_SEC
                return "wait-spend"                                      # chưa chi phần vừa cấp: faucet sẽ từ chối
    if str(rec.get("last_outcome") or "") in fac._CLAIMED:
        rec["last_outcome"] = "spent"                                    # đã chi đủ: xin được ngay, không chờ hẹn cũ
        rec["next_ts"] = 0
    t0 = time.monotonic()

    def signer(r):
        c = pick(doc, {"pending": r.get("nonce"), "used": [r["last_nonce"]] if r.get("last_nonce") else []},
                 now + time.monotonic() - t0)
        return (c["nonce"], c["signature"]) if c else None

    while True:
        spent = time.monotonic() - t0
        rec, out, _ = fac.run_step(rec, None, addr, now + spent, get, post, grants_fn=lambda a: txs_fn(a) or [], sleep=sleep,
                                   log=log, http_status=status, signer=signer, spread=spread, run_sec=run_sec - spent,
                                   slot_env=("FAUCET_SLOT_OFFSET_MIN", SLOT_OFFSET_MIN))
        state["watch"] = rec
        if out == "wait-slot" and int(rec.get("next_ts") or 0) <= now + spent:
            slot = fac.slot_offset("FAUCET_SLOT_OFFSET_MIN", SLOT_OFFSET_MIN)
            rec["next_ts"] = int(now + spent) + fac.slot_info(int(now + spent), slot)[2]      # đầu khung kế tiếp của máy nhà
        if out != "no-signature":
            break
        at = now + time.monotonic() - t0
        nxt = min((int(c["not_before"]) for c in doc.get("claims") or [] if int(c.get("not_before") or 0) > at), default=None)
        if nxt is None:
            break
        log(f"[claim] chờ chữ ký kế tiếp lúc {time.strftime('%H:%M:%SZ', time.gmtime(nxt))}")
        rec["next_ts"] = nxt
        if nxt - now + 10 > run_sec:
            break
        sleep(max(1, nxt - at))
    state["next_ts"] = int(rec.get("next_ts") or 0)
    if out == "no-signature" and not any(int(c.get("not_before") or 0) > now for c in doc.get("claims") or []):
        return "no-signature:file-exhausted"
    return out


IP_SERVICES = ("https://api.ipify.org", "https://api64.ipify.org", "https://ipv4.icanhazip.com")


def public_ips(get=None) -> set:
    """IP công khai hiện tại của máy (hỏi vài dịch vụ, IPv4 và IPv6 nếu có). Rỗng = không hỏi được."""
    import ipaddress
    out = set()
    for url in IP_SERVICES:
        try:
            if get is not None:
                txt = get(url)
            else:
                r = requests.get(url, timeout=10, headers={"User-Agent": UA})
                txt = r.text if r.status_code == 200 else ""
            ip = str(ipaddress.ip_address((txt or "").strip()))
            out.add(ip)
        except Exception:
            continue
    return out


IP_RETRY_TRIES = 5
IP_RETRY_PAUSE_SEC = 15


def public_ips_retry(get_ips=None, sleep=time.sleep, log=print) -> set:
    """Như public_ips nhưng KHÔNG HỎI ĐƯỢC (mạng chưa sẵn sàng, vd. máy vừa thức dậy / proxy chập chờn) thì thử lại vài
    lần cách 15 s, để không lỡ cả khung 20 phút (13/12 21:21Z: hỏi IP thất bại một lần -> bỏ khung 21:20Z)."""
    get_ips = get_ips or public_ips
    for i in range(IP_RETRY_TRIES):
        cur = get_ips()
        if cur:
            return cur
        if i < IP_RETRY_TRIES - 1:
            log(f"{time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())} chưa hỏi được IP công khai — thử lại sau "
                f"{IP_RETRY_PAUSE_SEC}s ({i + 1}/{IP_RETRY_TRIES})")
            sleep(IP_RETRY_PAUSE_SEC)
    return set()


def allowed_ips(path: Path) -> set:
    import ipaddress
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except OSError:
        return set()
    out = set()
    for ln in lines:
        ln = ln.split("#", 1)[0].strip()
        try:
            out.add(str(ipaddress.ip_address(ln)))
        except ValueError:
            continue
    return out


def set_ip(path: Path, value: str, get=None) -> int:
    import ipaddress
    v = value.strip().lower()
    if v == "off":
        try:
            path.unlink()
        except OSError:
            pass
        print("Đã bỏ ghim IP — script gửi từ mọi IP.")
        return 0
    if v == "auto":
        ips = public_ips(get)
        if not ips:
            print("Không hỏi được IP công khai của máy (mạng?). Chưa ghim gì.")
            return 1
    else:
        try:
            ips = {str(ipaddress.ip_address(v))}
        except ValueError:
            print(f"{value!r} không phải địa chỉ IP.")
            return 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(sorted(ips)) + "\n", encoding="utf-8")
    print(f"Đã ghim IP: {', '.join(sorted(ips))} (file {path}). Chỉ gửi faucet khi máy ra mạng bằng IP này.")
    return 0


IPIFY = "https://api.ipify.org?format=json"     # API của ipify.org (trả JSON {"ip": "..."})


def resolve_proxy(base_dir: Path) -> str:
    """PROXY_URL đầu file > biến môi trường FAUCET_PROXY_URL > file proxy_url.txt cạnh file chữ ký. "" = không proxy."""
    if PROXY_URL.strip():
        return PROXY_URL.strip()
    env = os.environ.get("FAUCET_PROXY_URL", "").strip().lstrip("\ufeff")
    if env:
        return env
    try:
        # utf-8-sig: PowerShell 5 `Set-Content -Encoding UTF8` ghi BOM ở đầu file.
        for ln in (base_dir / "proxy_url.txt").read_text(encoding="utf-8-sig").splitlines():
            ln = ln.split("#", 1)[0].strip()
            if ln:
                return ln
    except OSError:
        pass
    return ""


def mask_proxy(url: str) -> str:
    """Bản in ra nhật ký: giấu mật khẩu."""
    from urllib.parse import urlsplit
    try:
        u = urlsplit(url)
        if u.password is not None:
            return url.replace(f":{u.password}@", ":***@", 1)
    except ValueError:
        pass
    return url


def check_proxy_url(url: str) -> str:
    """'' nếu dạng hợp lệ (http[s]://[user:pass@]host:port), không thì lý do."""
    from urllib.parse import urlsplit
    try:
        u = urlsplit(url)
        port = u.port
    except ValueError as e:
        return f"sai dạng ({e})"
    if u.scheme not in ("http", "https", "socks5", "socks5h"):
        return "phải bắt đầu bằng http:// (hoặc https://, socks5://, socks5h://)"
    if u.scheme.startswith("socks"):
        try:
            import socks  # noqa: F401  (PySocks: requests cần nó cho proxy SOCKS)
        except ImportError:
            return "proxy SOCKS cần thư viện PySocks — chạy: python -m pip install pysocks"
    if not u.hostname:
        return "thiếu địa chỉ IP/host"
    if not port:
        return "thiếu cổng (…:port)"
    if (u.username is None) != (u.password is None):
        return "có tên đăng nhập thì phải có mật khẩu (user:pass@)"
    return ""


def install_proxy(url: str, timeout: float = PROXY_TIMEOUT) -> None:
    """Ép MỌI request của thư viện requests (kể cả trong claim_faucet) đi qua `url`, với timeout <= `timeout` giây. Riêng lượt gửi yêu cầu xin
    (timeout dạng (kết nối, đọc)): chỉ kẹp phần kết nối, giữ thời gian chờ trả lời dài vì faucet giữ kết nối khi đơn đã lọt vào.
    Bỏ qua biến môi trường proxy/NO_PROXY của hệ thống để không request nào đi thẳng."""
    proxies = {"http": url, "https": url}
    orig = requests.sessions.Session.request
    if getattr(orig, "_faucet_proxy", False):
        orig = orig._orig

    def request(self, method, url, **kw):       # requests.api gọi session.request(method=..., url=..., ...)
        self.trust_env = False
        kw["proxies"] = proxies
        t = kw.get("timeout")
        kw["timeout"] = (min(float(t[0]), timeout), t[1]) if isinstance(t, tuple) else \
            timeout if t is None else min(float(t), timeout)
        return orig(self, method, url, **kw)
    request._faucet_proxy = True
    request._orig = orig
    requests.sessions.Session.request = request


def proxy_ip(timeout: float = PROXY_TIMEOUT):
    """(ip, None) qua proxy đã cài, hoặc (None, lý do dễ hiểu) khi proxy chết / sai đăng nhập / quá giờ."""
    try:
        r = requests.get(IPIFY, timeout=timeout, headers={"User-Agent": UA})
    except requests.exceptions.ProxyError as e:
        txt = str(e)
        if "407" in txt:
            return None, "proxy từ chối đăng nhập (407) — sai user/pass"
        return None, f"không kết nối được proxy (proxy chết / sai IP:port): {txt[:120]}"
    except requests.exceptions.ConnectTimeout:
        return None, f"proxy không phản hồi trong {timeout:g} giây"
    except requests.exceptions.ReadTimeout:
        return None, f"proxy (hoặc ipify phía sau nó) không trả lời trong {timeout:g} giây"
    except requests.exceptions.SSLError as e:
        return None, f"lỗi TLS qua proxy: {str(e)[:120]}"
    except requests.RequestException as e:
        return None, f"lỗi mạng qua proxy ({type(e).__name__}): {str(e)[:120]}"
    if r.status_code == 407:
        return None, "proxy từ chối đăng nhập (407) — sai user/pass"
    if r.status_code != 200:
        return None, f"ipify trả HTTP {r.status_code} qua proxy"
    try:
        return str(r.json()["ip"]), None
    except (ValueError, KeyError, TypeError):
        return None, "ipify trả nội dung lạ qua proxy"


def _keep_awake(on: bool) -> bool:
    """Windows: giữ máy không ngủ lại trong lúc gửi một đợt (~5 phút) sau khi Task Scheduler đánh thức (WakeToRun);
    Windows thường cho máy ngủ lại ~2 phút sau khi thức vì hẹn giờ. Nơi khác: không làm gì."""
    if os.name != "nt":
        return False
    try:
        import ctypes
        flags = 0x80000000 | (0x00000001 if on else 0)          # ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        return bool(ctypes.windll.kernel32.SetThreadExecutionState(flags))
    except Exception:
        return False


def main(argv=None):
    started = time.monotonic()
    ap = argparse.ArgumentParser(description="Gửi một yêu cầu faucet đã ký sẵn khi tới giờ.")
    ap.add_argument("--file", default=str(DEFAULT_FILE))
    ap.add_argument("--log", default=None, help="nối nhật ký (stdout + stderr) vào file này — dùng với pythonw.exe "
                                                "để lịch chạy ẩn, không mở cửa sổ")
    ap.add_argument("--set-ip", default=None, help="ghim IP được phép gửi: auto (IP hiện tại), một địa chỉ IP, hoặc off")
    args = ap.parse_args(argv)
    ipf = Path(args.file).with_name("allowed_ip.txt")
    ts = time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())
    proxy = resolve_proxy(Path(args.file).parent)
    if proxy:
        bad = check_proxy_url(proxy)
        if bad:
            print(f"{ts} PROXY_URL {mask_proxy(proxy)!r} {bad} — dừng, không gửi gì.")
            return 2
        install_proxy(proxy)
        ip, err = proxy_ip()
        if err:
            print(f"{ts} proxy {mask_proxy(proxy)}: {err} — dừng, không gửi gì (chữ ký và hẹn giờ giữ nguyên).")
            return 2
        print(f"{ts} đi qua proxy {mask_proxy(proxy)} — IP đang dùng: {ip}")
    else:
        print(f"{ts} không dùng proxy (PROXY_URL trống) — request đi thẳng từ máy này.")
    if args.set_ip is not None:
        return set_ip(ipf, args.set_ip)
    if args.log:
        Path(args.log).parent.mkdir(parents=True, exist_ok=True)
        fh = open(args.log, "a", encoding="utf-8", buffering=1)
        sys.stdout = sys.stderr = fh
    f = Path(args.file)
    doc = _load(f, None)
    if not isinstance(doc, dict) or not doc.get("claims"):
        print(f"{time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())} chưa có chữ ký ký sẵn ở {f} — chạy tools/presign_faucet.py")
        return 1
    sf = f.with_name(f.stem + "_state.json")
    state = _load(sf, {})
    state = state if isinstance(state, dict) else {}
    if state.get("address") != doc.get("address"):
        state = {"address": doc.get("address")}      # file chữ ký của ví KHÁC (đã tạo ví mới): hẹn giờ cũ không còn đúng
    _migrate_refill(state)                            # trước kiểm IP: lịch 24 giờ cũ không được làm bỏ qua bước ghim IP
    allow = allowed_ips(ipf)
    if allow and due(state, time.time()):
        cur = public_ips_retry()
        if not cur & allow:
            print(f"{time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())} sai IP: máy đang ra mạng bằng "
                  f"{', '.join(sorted(cur)) or '(không hỏi được)'} — chỉ gửi từ {', '.join(sorted(allow))}. Không gửi lượt này.")
            state["last_outcome"], state["at"] = "wrong-ip", int(time.time())
            _save(sf, state)
            return 0
    awake = _keep_awake(True) if due(state, time.time()) else False
    try:
        if mode() != "old":
            out = run_watch(doc, state, time.time(), run_sec=max(30, WATCH_RUN_SEC - (time.monotonic() - started)))
        else:
            out = run(doc, state, time.time())
    finally:
        if awake:
            _keep_awake(False)
    state["used"] = list(state.get("used") or [])[-400:]
    state["last_outcome"], state["at"] = out, int(time.time())
    _save(sf, state)
    nxt = int(state.get("next_ts") or 0)
    print(f"{time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())} {out}"
          + (f" | lần sau ~{time.strftime('%Y-%m-%d %H:%MZ', time.gmtime(nxt))}" if nxt else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
