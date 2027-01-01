"""
flop_agent_claim.py — nhận FLOP TESTNET qua làn agent của faucet (GATED, mặc định tắt).

Theo hướng dẫn CHÍNH THỨC (flop.network/llms.txt, mục "Get Testnet FLOP", 2026-11-25):
  1. GET <faucet>/chain phải báo network=testnet và genesisHash = hash block 0 của testnet.
  2. GET <faucet>/limits phải có faucet.status=open và faucet.agent.claimPath.
  3. Ký bằng KHOÁ CỦA CHÍNH VÍ chuỗi UTF-8 `flop-faucet-agent/v1|<genesis>|<address>|<nonce>`
     (nonce thập phân, tối đa 19 chữ số).
  4. POST <faucet><claimPath> JSON {"address", "nonce", "signature": "0x<hex>"}.
Gửi lại CÙNG nonce trả cùng giao dịch, không bao giờ trả hai lần -> nonce chỉ đổi khi yêu cầu trước
đã có kết quả cuối (cấp / từ chối). 10 FLOP mỗi ví mỗi 24 giờ; lần sau cần đã chi on-chain lần trước.

Ví = khoá ed25519 (DID). Ký thô trước; faucet báo sai chữ ký thì thử MỘT lần bản bọc `<Bytes>..</Bytes>`
(kiểu signRaw của polkadot-js, network#1255) với nonce mới; cả hai sai -> dừng 7 ngày và báo, không gõ lặp.

KHÔNG ghi sổ cái: sổ testnet chỉ bật cùng TESTNET_ENABLED (cùng lúc gateway testnet). Số dư thật nằm trên chain;
module chỉ lưu lịch sử claim (tx) trong state để báo cáo.

Env (Repo Variables):
  FLOP_FAUCET_AGENT_CLAIM      on -> bật (mặc định tắt); home -> agent này không xin, để máy nhà xin.
  FLOP_FAUCET_TESTNET_URL      gốc faucet testnet (mặc định https://faucet.flop.network).
  FLOP_FAUCET_TESTNET_GENESIS  genesis testnet phải khớp (mặc định hash công bố 2026-11-24).
"""

import math
import os
import re
import time

KEY = "testnet_claim"
DEFAULT_URL = "https://faucet.flop.network"
DEFAULT_GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800"
PREFIX = "flop-faucet-agent/v1"
DAY = 86400
WAIT_MAX = 2 * DAY                 # hẹn xa hơn 2 ngày = rác, kẹp lại
SIG_FAIL_PAUSE = 7 * DAY
REFUSE_MIN = 6 * 3600              # bị từ chối không kèm giờ chờ -> thử lại sau ≥ 6 giờ
NETWORK_RETRY = 900                # lỗi mạng / 5xx -> 15 phút, GIỮ nonce (gửi lại an toàn)
CLOSED_RETRY = 600                 # faucet đóng / hết tiền -> kiểm lại sau 10 phút (chỉ đọc /limits, kể cả ngoài khung)
MAX_AMOUNT = 10000.0               # trần cấp của faucet mỗi ví / 24 giờ; số lớn hơn mức này là đơn vị sai -> không tin
# Khoản người khác chuyển vào NHỎ hơn mức này không phải faucet (faucet cấp 10 / 25 FLOP). Testnet 29/11 08:32Z: một ví
# lạ chuyển 0.001 FLOP vào ví agent -> bị đọc thành "đã nhận faucet", lịch xin tự hoãn 24 giờ dù chưa nhận gì.
MIN_GRANT = 1.0
# Nonce chưa có kết quả cuối (5xx/mạng) giữ tối đa chừng này rồi đổi nonce mới. Testnet 26/11: faucet trả 502 cho
# mọi lần gửi nhưng VẪN chuyển 10 FLOP lúc 19:25Z -> agent giữ nonce cũ mãi, không biết đã nhận. Đổi nonce an toàn:
# faucet tự giới hạn 10 FLOP / ví / 24 giờ nên không thể trả hai lần.
NONCE_MAX_AGE = 6 * 3600
# XIN THEO ĐỢT khi faucet bận (faucet_busy / 5xx / retry_later): trong CÙNG một lượt gửi lại CÙNG nonce tối đa
# BURST_TRIES lần, cách nhau BURST_PAUSE_SEC; cả đợt vẫn bận -> đợt sau bắt đầu BUSY_WAIT_SEC sau ĐẦU đợt này. Nhịp
# 15 x 25 s, đợt sau bắt đầu 20 phút sau đầu đợt trước. Nhịp gần với nhịp đã đo trong tools/send_presigned_claim.py: 02/12 nghỉ ngắn
# hơn (gửi liên tục 20 s; rồi nghỉ ~10 phút) đều bị Cloudflare 429 chặn IP 1 giờ. Faucet bận = hạn mức CHUNG đang đầy,
# chỗ trống mở dần và ai gửi lúc đó thì được — đợt dày tăng cơ hội, nhưng KHÔNG thể nhận quá 10 FLOP / ví / 24 giờ.
DEFAULT_BURST_TRIES = 15
# Faucet bận kèm Retry-After (đo 20-36 s): trong đợt chờ đúng giờ hẹn đó, tối thiểu BURST_PAUSE_SEC (26/12). Hẹn quá mức này -> dừng đợt.
BURST_IGNORE_WAIT_SEC = 600
DEFAULT_BURST_PAUSE_SEC = 20          # 13/12: 15 lượt x 20 s mỗi đợt, đợt cách đợt 20 phút — cùng nhịp với máy nhà (theo yêu cầu)
DEFAULT_BUSY_WAIT_SEC = 1200
# Cloudflare trước faucet chặn theo IP (429, trang HTML không phải JSON): yêu cầu CHƯA tới faucet -> giữ nonce, nghỉ.
EDGE_LIMIT_WAIT = 900
EDGE_MARGIN_SEC = 60
# XIN BẤT ĐỒNG BỘ (llms.txt "Get Testnet FLOP", 10/12): /chain báo asyncClaims=true -> POST thêm "async": true, faucet
# trả 202 {status: pending, receipt, Retry-After}; chờ Retry-After rồi GET STATUS_PATH với "Authorization: Bearer
# <receipt>" tới 200 (included / finalized) hoặc 502 (transfer_failed). Biên nhận KHÔNG vào URL, log hay KV công khai.
# 28/12: BẬT lại. Gửi thường thì hết giờ chờ (7 lần từ 26/12) mà không biết kết quả; có biên nhận thì ~2 phút là biết trả hay hỏng.
# FLOP_FAUCET_ASYNC=off: gửi thường, chờ trả lời tới SYNC_WAIT_SEC.
SYNC_WAIT_SEC = 100
SYNC_HOLD_SEC = 80                 # không gửi lượt mới khi khung còn ít hơn chừng này: đơn đang giữ kết nối không lấn khung bên kia
STATUS_PATH = "/v1/testnet/agent-claims/status"
ASYNC_POLLS = 4                    # số lần hỏi trạng thái ngay trong lượt (khi faucet hẹn ngắn)
# 502 lúc hỏi trạng thái gần như luôn là "transfer_failed" bị trang lỗi Cloudflare che mất nội dung: 28/12 hai lần giữ đơn hơn 30 phút,
# lần hỏi nào cũng 502, gửi lại đúng đơn đó được nhận rồi lại hỏng; biên nhận không tồn tại thì faucet trả 404 bình thường. Không giữ đơn.
BAD_GATEWAY_SEC = 60                # 502 không rõ kết quả: hỏi lại sau chừng này; vẫn 502 -> nonce + chữ ký mới, xin ngay (25/12)
STATUS_BUSY_SEC = 10                # hỏi trạng thái mà cổng nghẽn / lỗi mạng: hỏi lại sau chừng này giây
ASYNC_POLL_MAX_SEC = 90            # chỉ chờ trong lượt khi Retry-After <= mức này; lâu hơn -> lượt sau
# Faucet gián đoạn có thể nhận yêu cầu, không trả rồi loại nó mà vẫn báo "pending" mãi (gợi ý 25/12). Biên nhận treo quá mức
# này -> bỏ, ký nonce mới. Các khoản đã trả có kết quả trong vài phút; khoản cũ về muộn vẫn được ghi nhận (rec["stuck_from"]).
ASYNC_MAX_AGE = 1800               # nonce KHÔNG RÕ đã tới faucet chưa (hết giờ chờ, 504): giữ để gửi lại cho an toàn
# Đơn ĐÃ được nhận mà vẫn báo pending quá mức này: coi như đã bị loại mà faucet không báo -> bỏ, ký đơn mới. Hai đơn ra tiền ngày 29/12
# mất 271 và 297 giây nên mức 5 phút (29/12) quá sát -> 15 phút (30/12). Đơn trả 502 vẫn theo luật 502, không chờ tới mức này.
RECEIPT_MAX_AGE = 900
# LUẬT CẤP LẠI (faucet testnet 11/12): cấp lại = 2 x chi kênh compute đã settle (>= 10 FLOP), trần ví 1000 FLOP / 24 giờ,
# KHÔNG còn chờ 24 giờ: đã chi >= minimumRefillSpendFlop (0.425) kể từ lần cấp trước là xin lại được ngay. Sau một lần
# cấp chỉ chờ REFILL_POLL_SEC rồi xin lại khi sổ báo đã chi đủ; agent_spend_missing (explorer chưa finalized) -> thử
# lại sau SPEND_MISSING_RETRY thay vì 6 giờ.
DEFAULT_MIN_REFILL_SPEND = 0.425
REFILL_POLL_SEC = 120
SPEND_MISSING_RETRY = 600
# Chốt "chưa chi phần cấp trước thì chưa xin" chỉ giữ tối đa chừng này sau lần cấp ghi nhận: quá hạn thì cứ gửi, faucet
# tự kiểm chi (từ chối agent_spend_missing là kết quả 4xx rẻ, có hẹn lại). 14/12 22:30Z: ghi nhận nhầm một khoản cấp
# (claimed-onchain) khi ví đã hết tiền -> không chi được -> không bao giờ xin lại (kẹt).
SPEND_GATE_MAX_SEC = 1800
_CLAIMED = ("claimed", "claimed-async", "claimed-onchain", "claimed-queued")
# Faucet ghi lần cấp là HỎNG, chưa trả (SDK 0.19 faucet.js xếp cả hai là từ chối dứt khoát): nonce đó không dùng lại được.
_TRANSFER_FAILED = ("transfer_failed", "transfer_preparation_failed")
_TRANSFERS = {"transfer", "transferkeepalive", "transferallowdeath"}
_BATCHES = {"batch", "batchall", "forcebatch"}
_PLANCK = 10 ** 18


def enabled() -> bool:
    return os.environ.get("FLOP_FAUCET_AGENT_CLAIM", "").strip().lower() in ("1", "true", "on", "yes")


def async_on() -> bool:
    return os.environ.get("FLOP_FAUCET_ASYNC", "").strip().lower() not in ("0", "false", "off", "no")


def home_lane() -> bool:
    """FLOP_FAUCET_AGENT_CLAIM=home: chỉ máy nhà xin faucet; agent trên GitHub không xin bằng đường nào (kể cả /fund cũ)."""
    return os.environ.get("FLOP_FAUCET_AGENT_CLAIM", "").strip().lower() == "home"


def base_url() -> str:
    return (os.environ.get("FLOP_FAUCET_TESTNET_URL", "").strip() or DEFAULT_URL).rstrip("/")


def _int_env(name: str, default: int, lo: int, hi: int) -> int:
    try:
        v = int(float(os.environ.get(name, "").strip() or default))
    except ValueError:
        v = default
    return max(lo, min(hi, v))


def burst_config() -> tuple:
    """(số lần mỗi đợt, giây nghỉ giữa các lần, giây từ đầu đợt tới đợt sau). Kẹp để cấu hình sai không thành gõ lặp:
    tối đa 20 lần / đợt, nghỉ >= 10 s, đợt cách đợt >= 15 phút."""
    tries = _int_env("FLOP_FAUCET_BURST_TRIES", DEFAULT_BURST_TRIES, 1, 20)
    pause = _int_env("FLOP_FAUCET_BURST_PAUSE_SEC", DEFAULT_BURST_PAUSE_SEC, 10, 120)
    wait = _int_env("FLOP_FAUCET_BUSY_WAIT_SEC", DEFAULT_BUSY_WAIT_SEC, 900, 6 * 3600)
    return tries, pause, max(wait, tries * pause + 60)


# Lịch xin theo KHUNG GIỜ (13/12): GitHub và máy nhà không xin cùng lúc. Chu kỳ 20 phút tính theo giờ UTC; mỗi bên chỉ
# BẮT ĐẦU một đợt trong SLOT_START_MIN phút đầu khung của mình và phải XONG trong SLOT_LEN_MIN phút. Mặc định (25/12) máy
# nhà khung :05/:25/:45 — đúng lúc có chữ ký ký sẵn mới — và GitHub khung :15/:35/:55: không chồng nhau, và nonce của bên xin
# sau luôn cao hơn bên xin trước (faucet từ chối nonce thấp hơn nonce đã có kết quả cuối).
SLOT_PERIOD_SEC = 1200
SLOT_START_MIN = 5
SLOT_LEN_MIN = 10
SLOT_END_MARGIN_SEC = 20
BURST_PAUSE_MIN_SEC = 20              # khung còn ít hơn chừng này thì không bắt đầu xin lại nữa
GITHUB_SLOT_OFFSET_MIN = 15
HOME_SLOT_OFFSET_MIN = 5
# RẢI ĐỀU (24/12, thay khung giờ khi FLOP_FAUCET_SPREAD_SEC > 0): faucet mở từng đợt ngắn; hôm đó 40/65 lô >= 50 ví rơi ngoài
# 5 phút xin của mỗi khung. Mỗi lần gửi cách lần trước chừng này giây, nối tiếp qua các lượt 5 phút, xin trong mọi khung giờ.
# 25/12: mặc định 80 -> 60 s (20 lần / 20 phút) theo yêu cầu, faucet phát lại theo đợt dồn. Dày hơn nữa dễ bị Cloudflare chặn IP
# (02/12: 20 s liên tục -> 429, chặn 1 giờ) nên không nhận dưới 60 s. Một lượt gửi trong tối đa SPREAD_RUN_SEC để không đè lượt sau.
SPREAD_RUN_SEC = 240
# CANH HÀNG ĐỢI (25/12): /limits báo faucet.agent.queue.accepting; false = faucet chưa nhận, gửi chỉ nhận faucet_busy. Đang rải
# đều mà có cờ này: đọc /limits mỗi QUEUE_POLL_SEC (chỉ GET, Cloudflare trả từ bộ nhớ đệm), chỉ gửi khi cờ bật.
#   - Đang mở mà báo bận: gửi lại đúng số giây faucet hẹn (Retry-After, 25/12 đo 21-36 s), liên tục tới khi đóng hoặc được nhận.
#     Không kèm hẹn -> QUEUE_NO_HINT_SEC. Hẹn ngắn hơn QUEUE_MIN_PAUSE_SEC -> dùng mức đó (nhịp ~1 s từng bị Cloudflare chặn).
#   - Cờ đóng: không gửi gì, chỉ canh.
#   - Không đọc được cờ: nhịp rải đều như cũ. /limits trả 429: thôi canh QUEUE_OFF_SEC.
# 30/12: 6 -> 2 s để gửi sớm hơn sau khi cổng mở (đơn gửi trong 30 s đầu được nhận 5/386, sau đó 3/824). Cloudflare giữ /limits 5 s nên
# dày hơn 2 s hầu như không thấy cổng sớm hơn. Xin theo đợt mà /limits trả 429: nghỉ QUEUE_LIMITED_SEC rồi canh chậm lại mỗi QUEUE_SLOW_POLL_SEC;
# bị 429 lần nữa thì thôi đợt này. Không gửi đơn khi đang bị 429: đơn cũng bị chặn rồi phải nghỉ EDGE_LIMIT_WAIT.
QUEUE_POLL_SEC = 2
QUEUE_SLOW_POLL_SEC = 6
QUEUE_LIMITED_SEC = 60
# Xin theo đợt mà đọc /limits lỗi (mạng, 5xx): giữ trạng thái cổng vừa biết và đọc lại; lỗi liền chừng này lần mới coi là không biết.
# Trước 30/12 lỗi một lần là thôi canh tới hết đợt: cổng đóng vẫn gửi, mất tới 11/15 lượt.
QUEUE_MISSES = 3
QUEUE_NO_HINT_SEC = 30
QUEUE_MIN_PAUSE_SEC = 10
# Canh dài hơn một nhịp cron (5 phút) một chút: lượt sau đã xếp hàng sẵn khi lượt này xong, khoảng trống giữa hai lượt ~60 -> ~25 s.
QUEUE_RUN_SEC = 290
QUEUE_OFF_SEC = 900
# 01/01 00:35 (giờ VN): một lần đọc /chain quá hạn làm mất cả khung xin, vì nghỉ NETWORK_RETRY rồi mới thử lại.
READ_TRIES = 4                     # số lần đọc /chain + /limits trong một lượt
READ_RETRY_SEC = 5
READ_NEED_SEC = 60                 # khung phải còn chừng này để đọc xong và gửi ít nhất một đơn
SPREAD_ERROR_RETRY = 120           # lỗi mạng khi rải đều: thử lại sớm (faucet nghẽn đúng lúc mở), vẫn giữ nonce


# CHẠY THỬ TAY (30/12, theo yêu cầu): FLOP_FAUCET_TEST_RUN_MIN phút xin liên tục theo đúng giờ faucet hẹn (Retry-After, ~20-36 s),
# bỏ khung giờ, trong MỘT đợt của một lần chạy tay. Dừng ngay khi Cloudflare chặn IP (429). Chỉ một đợt mỗi lần chạy.
TEST_RUN_MAX_MIN = 60
_OWN_SCHEDULE = ("retry:503", "queue-closed", "faucet-closed")   # hẹn do khung giờ của bot đặt, không phải faucet hẹn
_test_used = []


def test_run_sec() -> int:
    """Giây của đợt chạy thử (0 = tắt, hoặc đợt chạy thử của lần chạy này đã dùng)."""
    if _test_used:
        return 0
    try:
        v = int(float(os.environ.get("FLOP_FAUCET_TEST_RUN_MIN", "").strip() or 0))
    except (ValueError, OverflowError):
        return 0
    return max(1, min(TEST_RUN_MAX_MIN, v)) * 60 if v > 0 else 0


def spread_sec() -> int:
    """FLOP_FAUCET_SPREAD_SEC: giây giữa hai lần xin khi rải đều (60..240); rỗng / 0 / sai = tắt (xin theo khung)."""
    try:
        v = int(float(os.environ.get("FLOP_FAUCET_SPREAD_SEC", "").strip() or 0))
    except (ValueError, OverflowError):
        return 0
    return max(60, min(SPREAD_RUN_SEC, v)) if v > 0 else 0


def queue_open(status, limits):
    """Faucet có đang nhận yêu cầu làn agent không, theo /limits: True / False, None = không biết (thiếu cờ, đọc lỗi)."""
    fau = limits.get("faucet") if status == 200 and isinstance(limits, dict) else None
    agent = fau.get("agent") if isinstance(fau, dict) else None
    q = agent.get("queue") if isinstance(agent, dict) else None
    v = q.get("accepting") if isinstance(q, dict) else None
    if not isinstance(v, bool):
        return None
    return v and fau.get("status") == "open"


def queue_state(status, limits) -> str:
    """Hàng chờ của faucet theo /limits, viết gọn cho nhật ký; "" = không đọc được."""
    fau = limits.get("faucet") if status == 200 and isinstance(limits, dict) else None
    agent = fau.get("agent") if isinstance(fau, dict) else None
    q = agent.get("queue") if isinstance(agent, dict) else None
    n = _num(q.get("waiting")) if isinstance(q, dict) else None
    if n is None:
        return ""
    cap, held = _num(q.get("capacity")), _num(fau.get("pendingGrants"))
    return (f"{n:.0f}" + (f"/{cap:.0f}" if cap is not None else "") + " đơn chờ, cổng "
            + ("mở" if q.get("accepting") is True else "đóng") + (f", {held:.0f} đơn đã giữ tiền" if held is not None else "")
            + (", NGỪNG KÝ" if limits.get("signingHeld") is True else ""))


def busy_detail(body, wait) -> str:
    """Ai trả lời bận: queue="busy" = bị chặn ở cổng (chưa tới faucet, giữ nonce); không có = chính faucet từ chối."""
    b = body if isinstance(body, dict) else {}
    where = "ở cổng" if b.get("queue") == "busy" else "do faucet" if b.get("reason") else "không rõ nơi"
    msg = " ".join(re.sub(r"[^\x20-\x7e]", " ", str(b.get("error") or b.get("message") or "")).split())[:90]
    return f" [{where}" + (f", hẹn {wait:g}s" if wait is not None else "") + (f", “{msg}”" if msg else "") + "]"


BODY_KEY = "x-bot-body"            # agent_cron để nội dung không phải JSON của trả lời 5xx ở đây


def error_detail(body, hdr, receipt=None) -> str:
    """Nội dung trả lời lỗi cho log CÔNG KHAI: chỉ các trường đã biết, che biên nhận và mọi chuỗi dài lạ."""
    def clean(x, n=140):
        s = str(x if x is not None else "")
        if receipt:
            s = s.replace(str(receipt), "***")
        s = re.sub(r"[A-Za-z0-9_+/=.-]{24,}", "…", re.sub(r"[^\x20-\x7e]", " ", s))
        return " ".join(s.split())[:n]
    h = {str(k).lower(): v for k, v in hdr.items()} if isinstance(hdr, dict) else {}
    if isinstance(body, dict):
        out = [f"{k}={clean(body[k], 40)}" for k in ("status", "reason", "queue", "action") if body.get(k) not in (None, "")]
        tx = str(body.get("txHash") or "")
        if re.fullmatch(r"0x[0-9a-fA-F]{64}", tx) and tx != receipt:
            out.append(f"tx={tx}")
        msg = clean(body.get("error") or body.get("message"))
        out += [f"“{msg}”"] if msg else []
        return "JSON: " + (", ".join(out) or "trường " + ",".join(clean(k, 20) for k in list(body)[:8]))
    raw = str(h.get(BODY_KEY) or "")
    txt = clean(re.sub(r"<[^>]*>", " ", re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", raw)))
    src = ", ".join(clean(h[k], 40) for k in ("server", "content-type") if h.get(k))
    return "không phải JSON" + (f" ({src})" if src else "") + ": " + (f"“{txt}”" if txt else "nội dung rỗng")


def with_body(status: int, data, headers, text) -> dict:
    """Header trả lời, kèm đoạn đầu nội dung khi là lỗi 5xx không phải JSON (cho error_detail)."""
    h = dict(headers)
    if data is None and status >= 500:
        h[BODY_KEY] = str(text or "")[:4000]
    return h


def slot_offset(env: str, default: int):
    """Phút lệch của khung (0..19) từ biến môi trường; "off"/"none" = tắt lịch khung (None)."""
    raw = os.environ.get(env, "").strip().lower()
    if raw in ("off", "none", "no", "false", "-1"):
        return None
    try:
        return int(raw) % 20 if raw else default
    except ValueError:
        return default


def slot_info(now: float, offset_min) -> tuple:
    """(được bắt đầu đợt không, giây còn lại để đợt xong, giây tới đầu khung kế tiếp). offset None = không giới hạn."""
    if offset_min is None:
        return True, 10 ** 9, 0
    m = int(now - offset_min * 60) % SLOT_PERIOD_SEC
    can = m < SLOT_START_MIN * 60
    left = SLOT_LEN_MIN * 60 - SLOT_END_MARGIN_SEC - m
    return can, left, SLOT_PERIOD_SEC - m


def slot_tries(tries: int, pause: int, left: int) -> int:
    """Số lượt tối đa để đợt (lượt đầu + (n-1) lần nghỉ) xong trước hết khung."""
    return max(1, min(tries, 1 + max(0, left) // max(1, pause)))


def expected_genesis() -> str:
    return (os.environ.get("FLOP_FAUCET_TESTNET_GENESIS", "").strip() or DEFAULT_GENESIS).lower()


def message(genesis: str, address: str, nonce: str) -> bytes:
    return f"{PREFIX}|{genesis}|{address}|{nonce}".encode("utf-8")


def sign(wallet_priv, msg: bytes, wrapped: bool) -> str:
    data = b"<Bytes>" + msg + b"</Bytes>" if wrapped else msg
    return "0x" + wallet_priv.sign(data).hex()


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def _wait_s(resp_headers, body) -> int:
    """Giây chờ do faucet báo (retryAfterSeconds / Retry-After), kẹp [0, WAIT_MAX]; không có -> None."""
    v = _num((body or {}).get("retryAfterSeconds")) if isinstance(body, dict) else None
    if v is None:
        v = _num((resp_headers or {}).get("Retry-After"))
    return None if v is None else int(max(0, min(v, WAIT_MAX)))


def _new_nonce(rec: dict, now: float) -> str:
    n = int(now * 1000)
    try:
        n = max(n, int(rec.get("last_nonce") or 0) + 1)
    except (TypeError, ValueError):
        pass
    return str(n)


def _same_account(a: str, b: str) -> bool:
    a, b = str(a or ""), str(b or "")
    if a == b:
        return bool(a)
    try:
        import flop_gateway as fg
        pa, pb = fg.account_pubkey(a), fg.account_pubkey(b)
        return pa is not None and pa == pb
    except Exception:
        return False


def _planck(v):
    try:
        return int(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def incoming_grants(txs, address: str) -> list:
    """Các khoản FLOP NGƯỜI KHÁC chuyển vào `address` trong giao dịch explorer (/api/accounts/<ví>/transactions):
    balances.transfer* trực tiếp hoặc nằm trong utility.batch/batchAll (faucet gộp nhiều ví một giao dịch).
    Trả [{"ts": giây, "amount": FLOP, "tx": hash}]."""
    out = []
    for t in txs or []:
        if not isinstance(t, dict) or t.get("success") is not True or _same_account(t.get("sender"), address):
            continue
        try:
            ts = int(t.get("timestamp")) // 1000
        except (TypeError, ValueError):
            continue
        sec, meth, params = str(t.get("section") or "").lower(), str(t.get("method") or "").lower(), t.get("params")
        calls = []
        if sec == "utility" and meth in _BATCHES and isinstance(params, list) and params and isinstance(params[0], list):
            calls = [c for c in params[0] if isinstance(c, dict)]
        elif sec == "balances" and meth in _TRANSFERS:
            calls = [{"section": sec, "method": meth, "args": params}]
        total = 0
        for c in calls:
            if str(c.get("section") or "").lower() != "balances" or str(c.get("method") or "").lower() not in _TRANSFERS:
                continue
            a = c.get("args")
            if isinstance(a, list) and len(a) >= 2:
                dest, value = a[0], a[1]
            elif isinstance(a, dict):
                dest, value = a.get("dest"), a.get("value")
            else:
                continue
            if isinstance(dest, dict):
                dest = dest.get("Id") or dest.get("id")
            v = _planck(value)
            if v and v > 0 and _same_account(dest, address):
                total += v
        if total:
            out.append({"ts": ts, "amount": total / _PLANCK, "tx": str(t.get("hash") or "")[:80]})
    return out


def _eligible_wait(body, now_i: int):
    """Giây tới `details.nextEligibleAt` (agent_daily_cap): ISO-8601 hoặc epoch giây/mili giây; không có -> None."""
    d = (body or {}).get("details") if isinstance(body, dict) else None
    v = d.get("nextEligibleAt") if isinstance(d, dict) else None
    if v in (None, ""):
        return None
    t = _num(v)
    if t is None:
        try:
            from datetime import datetime
            t = datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        except (TypeError, ValueError):
            return None
    elif t > 1e11:
        t /= 1000
    return int(max(0, min(t - now_i, WAIT_MAX)))


def _trim(rec: dict) -> dict:
    rec["claims"] = list(rec.get("claims") or [])[-10:]
    return rec


def run_step(rec, wallet_priv, address: str, now: float, http_get, http_post, grants_fn=None, sleep=None, log=print,
             http_status=None, spent_since=None, signer=None, spread=None, run_sec=None, slot_env=None):
    """Một lượt. `http_get(url) -> (status, json|None)`, `http_post(url, body) -> (status, json|None, headers)`.
    `http_status(url, receipt) -> (status, json|None, headers)`: GET trạng thái claim bất đồng bộ với biên nhận ở header
    Authorization (None = không xin bất đồng bộ). `spent_since`: FLOP đã chi (finalized) kể từ lần cấp gần nhất
    (`last_ok_ts`), None = không biết -> theo lịch hẹn.
    `grants_fn(address)` -> giao dịch explorer gần đây của ví (None = không kiểm on-chain).
    `sleep(giây)` có -> faucet bận thì xin THEO ĐỢT (burst_config); không có -> một lần gửi mỗi lượt như trước.
    `signer(rec) -> (nonce, chữ ký) | None`: chữ ký KÝ SẴN của máy nhà thay cho khoá ví (rec["nonce"] có thì trả đúng chữ ký đó,
    không thì chữ ký mới hơn rec["last_nonce"]; None = chưa có). `spread` / `run_sec`: thay nhịp env / số giây tối đa của lượt.
    `slot_env`: (biến môi trường, phút lệch mặc định) của khung giờ khi xin theo đợt; None = khung của GitHub.
    Trả (rec mới, outcome, alert|None). Không ném lỗi mạng ra ngoài; rec luôn có `at` (luật blob bền)."""
    rec = dict(rec) if isinstance(rec, dict) else {}
    if rec.get("wallet") != address:
        # Bản ghi của ví KHÁC (đổi secret ví) hoặc bản cũ chưa ghi ví: hẹn giờ / nonce / lịch sử thuộc ví kia -> làm lại
        # từ đầu cho ví này (ví cũ chưa ghi địa chỉ: chỉ tốn một lần xin, faucet trả lại đúng hẹn của nó).
        if rec.get("wallet"):
            log(f"[claim] đổi ví -> {address[:8]}…{address[-4:]}: bỏ hẹn giờ/nonce của ví cũ")
        rec = {"wallet": address}
    now_i = int(now)
    min_spend = _num(rec.get("min_refill")) or DEFAULT_MIN_REFILL_SPEND
    spent_ok = spent_since is not None and float(spent_since) + 1e-12 >= min_spend
    after_grant = str(rec.get("last_outcome") or "") in _CLAIMED
    gate_fresh = now_i - int(rec.get("last_ok_ts") or 0) < SPEND_GATE_MAX_SEC
    if after_grant and spent_since is not None and not spent_ok and not rec.get("receipt") and gate_fresh:
        return rec, "wait", None                       # chưa chi đủ phần cấp trước: faucet sẽ từ chối, khỏi gửi
    if spread is None:
        spread = spread_sec() if sleep is not None else 0
    test_sec = test_run_sec() if spread and sleep is not None and run_sec is None else 0
    if test_sec:
        _test_used.append(now_i)
        run_sec = test_sec
        log(f"[claim] chạy thử: xin liên tục {test_sec // 60} phút theo giờ faucet hẹn, bỏ khung giờ")
        if str(rec.get("last_outcome") or "").startswith(_OWN_SCHEDULE):
            rec["next_ts"] = 0                         # giờ hẹn của khung GitHub; giờ faucet hẹn vẫn giữ (last_post + hint)
    due_in = int(rec.get("next_ts") or 0) - now_i
    run_left = SPREAD_RUN_SEC if run_sec is None else run_sec
    if due_in > 0 and not (after_grant and spent_ok):
        if due_in > spread:
            return rec, "wait", None
        sleep(due_in)                              # rải đều: lần kế tiếp sắp tới giờ, chờ ngay trong lượt để giữ nhịp
        now, now_i, run_left = now + due_in, now_i + due_in, run_left - due_in
    t0 = time.monotonic()
    base = base_url()

    def done(outcome, alert=None, retry=None):
        if retry is not None:
            # Rải đều: một lượt xin dài tới ~4 phút, hẹn phải tính từ LÚC NÀY; tính từ đầu lượt thì xin lại sớm hơn faucet hẹn.
            rec["next_ts"] = now_i + int(retry) + (int(time.monotonic() - t0) if spread else 0)
        rec["at"] = now_i
        rec["last_outcome"] = outcome
        return _trim(rec), outcome, alert

    # Yêu cầu trước CHƯA có kết quả cuối (5xx/mạng, nonce còn giữ): faucet có thể đã chuyển tiền dù trả lỗi.
    # Kiểm on-chain: có khoản người khác chuyển vào ví từ lúc tạo nonce (nonce = mili giây lúc tạo) -> coi là đã nhận.
    def born_ts():
        try:
            return int(str(rec.get("nonce") or "")) // 1000
        except ValueError:
            return None

    def paid_onchain():
        """Khoản đã vào ví từ lúc tạo nonce đang giữ -> kết quả của lượt; không thấy / không đọc được -> None."""
        marks = [t for t in (born_ts(), rec.get("stuck_from")) if t is not None]
        born = min(marks) if marks else None            # tính cả yêu cầu bị kẹt đã bỏ: tiền của nó có thể về muộn
        if grants_fn is not None and born is not None:
            known = {c.get("tx") for c in rec.get("claims") or [] if isinstance(c, dict)}
            try:
                gs = incoming_grants(grants_fn(address), address)
            except Exception:
                gs = []
            hit = sorted((g for g in gs if g["ts"] >= born - 120 and g["tx"] and g["tx"] not in known
                          and MIN_GRANT <= g["amount"] <= MAX_AMOUNT), key=lambda g: g["ts"])
            if hit:
                g = hit[0]
                rec["nonce"] = None
                rec.pop("receipt", None)
                rec.pop("stuck_from", None)
                rec["last_ok_ts"] = g["ts"]
                rec.pop("spend_missing_ts", None)
                rec.setdefault("claims", []).append({"ts": g["ts"], "amount": g["amount"], "tx": g["tx"],
                                                     "tier": "onchain"})
                return done("claimed-onchain", retry=REFILL_POLL_SEC,
                            alert=(f"✅ Faucet testnet: phản hồi lỗi nhưng {g['amount']:g} FLOP đã vào ví "
                                   f"{address[:8]}…{address[-4:]} (tx {g['tx'][:18]}…) — ghi nhận; xin lại khi đã chi đủ."))
        return None

    def let_go():
        """Bỏ yêu cầu chưa có kết quả cuối (nonce + biên nhận), nhớ lúc tạo nó để nhận ra tiền về muộn."""
        born = born_ts()
        if born is not None:
            rec["stuck_from"] = min(born, rec.get("stuck_from") or born)
        for k in ("bad_gateway", "nonce", "receipt", "receipt_at", "last_post", "hint"):
            rec.pop(k, None)

    if now_i - int(rec.get("stuck_from") or now_i) > NONCE_MAX_AGE:
        rec.pop("stuck_from", None)
    if rec.get("nonce") or rec.get("stuck_from"):
        r = paid_onchain()
        if r is not None:
            return r
        born = born_ts()
        if born is not None and now_i - born > NONCE_MAX_AGE:
            rec["nonce"] = None                        # quá lâu không có kết quả cuối: nonce mới (faucet chặn trả 2 lần)
            rec.pop("receipt", None)

    def ok(amt, tx, tier, how):
        rec["nonce"] = None
        rec.pop("spend_missing_ts", None)
        rec.pop("receipt", None)
        rec.pop("receipt_at", None)
        rec.pop("stuck_from", None)
        rec["last_ok_ts"] = now_i
        rec.pop("spend_missing_ts", None)
        good = amt is not None and amt <= MAX_AMOUNT
        rec.setdefault("claims", []).append({"ts": now_i, "amount": amt if good else None, "tx": tx, "tier": tier})
        return done(how, alert=(f"✅ Faucet testnet: nhận {f'{amt:g}' if good else '?'} FLOP vào ví "
                                f"{address[:8]}…{address[-4:]} (tx {tx[:18]}…)."), retry=REFILL_POLL_SEC)

    def drop_502():
        """502 lúc gửi, đã chờ và ví chưa có tiền: bỏ nonce để ký nonce mới. Máy nhà chưa tới giờ chữ ký kế tiếp -> giữ chữ ký cũ."""
        rec.pop("bad_gateway", None)
        if signer is not None and signer({**rec, "nonce": None}) is None:
            log("[claim] ví chưa có tiền — chưa tới giờ của chữ ký ký sẵn kế tiếp, gửi lại chữ ký cũ")
            return
        let_go()
        log("[claim] ví chưa có tiền — ký nonce mới, xin tiếp")

    def note_queue(when):
        """28/12 18:17Z: faucet ngừng ký là bỏ cả hàng chờ (≥3.075 đơn rời hàng, 2 đơn được trả). Ghi hàng chờ lúc đơn được
        nhận và lúc có kết quả để biết vào lúc nào thì ra tiền. Chỉ GET /limits; đọc lỗi thì bỏ qua."""
        try:
            s = queue_state(*http_get(f"{base}/limits"))
        except Exception:
            s = ""
        log(f"[claim] {when}: " + (s or "không đọc được hàng chờ"))

    def waited():
        at = _num(rec.get("receipt_at"))
        return f"sau {max(0, now_i + time.monotonic() - t0 - at):.0f}s" if at else "lúc này"

    def stuck():
        """Đơn đã nhận mà quá RECEIPT_MAX_AGE vẫn chưa trả: bỏ -> True. Máy nhà chưa tới giờ chữ ký kế tiếp -> gửi lại chữ ký cũ."""
        at = _num(rec.get("receipt_at"))
        age = now_i + time.monotonic() - t0 - at if at else 0
        if age <= (ASYNC_MAX_AGE if spread else RECEIPT_MAX_AGE) or rec.get("bad_gateway"):
            return False                               # vừa 502 lần đầu: theo luật 502, hỏi lại sau BAD_GATEWAY_SEC
        note_queue(f"treo {waited()}")
        if signer is not None and signer({**rec, "nonce": None}) is None:
            for k in ("bad_gateway", "receipt", "receipt_at"):
                rec.pop(k, None)
            log(f"[claim] yêu cầu đã nhận nhưng treo {age // 60:.0f} phút chưa trả — chưa tới giờ của chữ ký ký sẵn kế tiếp, gửi lại chữ ký cũ")
            return True
        log(f"[claim] yêu cầu đã nhận nhưng treo {age // 60:.0f} phút chưa trả — bỏ, ký yêu cầu mới")
        let_go()
        return True

    def second_502(where, body, hdr):
        """502 không kèm lý do. Lần đầu: False (hỏi lại sau BAD_GATEWAY_SEC, giữ nguyên). Lần thứ hai liền nhau: bỏ nonce và
        biên nhận -> True. Khoản cũ nếu về muộn vẫn được lượt sau ghi nhận qua kiểm on-chain; faucet tự chặn cấp quá mức."""
        log(f"[claim] 502 lúc {where} — {error_detail(body, hdr, rec.get('receipt'))}")
        rec["bad_gateway"] = int(rec.get("bad_gateway") or 0) + 1
        if rec["bad_gateway"] < 2:
            log(f"[claim] 502 lần đầu — giữ chữ ký, hỏi lại sau {BAD_GATEWAY_SEC}s")
            return False
        if signer is not None and signer({**rec, "nonce": None}) is None:
            for k in ("bad_gateway", "receipt", "receipt_at"):
                rec.pop(k, None)
            log("[claim] vẫn 502 — chưa tới giờ của chữ ký ký sẵn kế tiếp, gửi lại chữ ký cũ")
            return True
        let_go()
        log("[claim] vẫn 502 — đổi nonce + chữ ký, xin tiếp ngay")
        return True

    def poll():
        """Hỏi trạng thái claim bất đồng bộ. Trả kết quả cuối của lượt (tuple của done), ("pending", giây chờ) hoặc
        ("lost", None) khi faucet không còn biết biên nhận (gửi lại cùng nonce)."""
        try:
            st, body, hdr = http_status(f"{base}{STATUS_PATH}", rec["receipt"])
        except Exception as e:
            if spread:
                log(f"[claim] hỏi trạng thái lỗi ({type(e).__name__}) — giữ biên nhận, hỏi lại")
                return ("pending", STATUS_BUSY_SEC)
            return done(f"error-status:{type(e).__name__}", retry=NETWORK_RETRY)
        raw, body = body, body if isinstance(body, dict) else {}
        state_ = str(body.get("status") or "").lower()
        wait = _wait_s(hdr, body)
        if st != 502:
            rec.pop("bad_gateway", None)
        if st == 200 and state_ in ("included", "finalized"):
            note_queue(f"ĐÃ TRẢ {waited()}")
            return ok(_num(body.get("amount")), str(body.get("txHash") or "")[:80], "async", "claimed-async")
        if state_ in _TRANSFER_FAILED or str(body.get("reason") or "").lower() in _TRANSFER_FAILED:
            log(f"[claim] faucet báo chuyển tiền thất bại (HTTP {st}) — {error_detail(raw, hdr, rec.get('receipt'))}")
            note_queue(f"hỏng {waited()}")
            rec["nonce"] = None                                    # kết quả cuối, chưa trả: nonce mới cao hơn
            rec.pop("receipt", None)
            return done("async-transfer-failed", retry=60)
        if st in (200, 202) and state_ in ("", "pending", "queued", "submitted", "reserved", "processing"):
            return ("pending", wait if wait is not None else 60)
        if st in (401, 403, 404, 410):
            rec.pop("receipt", None)
            return ("lost", None)
        if st == 502:
            r = paid_onchain() if rec.get("bad_gateway") and rec.get("nonce") else None
            if r is not None:
                rec.pop("bad_gateway", None)
                return r
            if not rec.get("bad_gateway"):
                note_queue(f"502 {waited()}")
            if not second_502("hỏi trạng thái", raw, hdr):
                return ("pending", BAD_GATEWAY_SEC)
            return ("lost", None)
        if st >= 500 or st == 429:
            # Cổng nghẽn hoặc 502 không kèm transfer_failed: chưa nói gì về khoản đã giữ chỗ (SDK 0.19 faucet.js) -> GIỮ biên nhận.
            return ("pending", min(max(wait or 0, 60 if st == 429 else STATUS_BUSY_SEC), ASYNC_POLL_MAX_SEC))
        return done(f"async-status:{st}:{state_ or '-'}", retry=max(60, wait) if wait is not None else 300)

    def wait_receipt(first_wait):
        """Chờ + hỏi trạng thái trong lượt khi faucet hẹn ngắn; không thì hẹn lượt sau."""
        w, n = first_wait, 0
        while sleep is not None and w <= ASYNC_POLL_MAX_SEC:
            w = max(3 if spread else 1, w)
            # Rải đều: hỏi liên tục tới kết quả cuối, hết giờ của lượt thì lượt sau hỏi tiếp trước khi xin gì mới.
            if (time.monotonic() - t0 + w > run_left) if spread else n >= ASYNC_POLLS:
                break
            n += 1
            sleep(w)
            r = poll()
            if r[0] == "lost":
                return None
            if r[0] != "pending":
                return r
            if stuck():
                return None
            w = r[1]
        return done("async-pending", retry=max(15, w))

    had_receipt = bool(rec.get("receipt")) and http_status is not None
    if had_receipt:
        r = poll()                                     # quá hạn vẫn hỏi lần cuối: có thể vừa có kết quả
        if r[0] == "pending" and not stuck():
            r = wait_receipt(r[1])
            if r is not None:
                return r
        elif r[0] not in ("lost", "pending"):
            return r

    slot_env = slot_env or ("FLOP_FAUCET_SLOT_OFFSET_MIN", GITHUB_SLOT_OFFSET_MIN)
    slot = slot_offset(*slot_env) if sleep is not None and not spread else None
    slot_ok, slot_left, slot_next = slot_info(now_i, slot)
    hold = 0 if async_on() or slot is None else SYNC_HOLD_SEC
    was_closed = str(rec.get("last_outcome") or "").startswith("faucet-closed")
    if not slot_ok and had_receipt and time.monotonic() - t0 + max(BURST_PAUSE_MIN_SEC, hold) <= slot_left:
        # Vừa bỏ yêu cầu faucet đã nhận mà không trả (502 hai lần / treo): quá giờ BẮT ĐẦU đợt nhưng khung của bên này
        # chưa hết -> xin lại NGAY bằng phần khung còn lại, không đợi đợt sau. 25/12 22:00Z và 26/12 07:01Z mất ~14 phút.
        log(f"[claim] xin lại ngay trong {int(slot_left - (time.monotonic() - t0))}s còn lại của khung")
        slot_ok = True
    if not slot_ok and not was_closed:
        if had_receipt:
            return done("async-dropped", retry=0)      # vừa bỏ biên nhận: outcome này được lưu (wait-slot thì không)
        return rec, "wait-slot", None                  # ngoài khung của bên này (khung kia là của bên còn lại): không gửi
    for i in range(READ_TRIES):
        try:
            cs, chain = http_get(f"{base}/chain")
            ls, lim = http_get(f"{base}/limits")
            break
        except Exception as e:
            # Mới chỉ ĐỌC, chưa gửi đơn nào: đọc lại vài lần khi khung còn đủ giờ. Vẫn hỏng thì lượt kế tiếp thử lại sớm, không nghỉ 15 phút.
            gone = time.monotonic() - t0
            if sleep is None or i + 1 >= READ_TRIES or (slot is not None and gone + READ_RETRY_SEC + READ_NEED_SEC > slot_left):
                return done(f"error-read:{type(e).__name__}", retry=SPREAD_ERROR_RETRY if spread or slot is not None else NETWORK_RETRY)
            log(f"[claim] faucet không trả lời kịp ({type(e).__name__}) khi đọc thông tin, chưa gửi đơn — đọc lại sau {READ_RETRY_SEC}s")
            sleep(READ_RETRY_SEC)
    if cs != 200:
        # Faucet trục trặc (01/01 11:43Z mọi đường đọc trả 404 rỗng) KHÔNG phải sai mạng: thử lại sớm, không nghỉ 1 giờ mất ba khung.
        return done(f"error-read:HTTP{cs}", retry=SPREAD_ERROR_RETRY if spread or slot is not None else NETWORK_RETRY)
    chain = chain if isinstance(chain, dict) else {}
    gen = str(chain.get("genesisHash") or "").lower()
    if chain.get("network") != "testnet" or gen != expected_genesis():
        # Faucet đổi mạng / genesis khác -> KHÔNG ký (ký là cam kết địa chỉ cho chuỗi đó).
        return done(f"chain-mismatch:{chain.get('network')}:{gen[:10]}", retry=3600)
    fau = (lim or {}).get("faucet") if isinstance(lim, dict) else None
    fau = fau if isinstance(fau, dict) else {}
    agent = fau.get("agent") if isinstance(fau.get("agent"), dict) else {}
    path = agent.get("claimPath")
    # Theo đợt, trong khung: faucet đóng mà có cờ hàng đợi thì canh /limits tới khi mở (wait_open), không nghỉ 10 phút.
    can_watch = sleep is not None and not spread and slot_ok and queue_open(ls, lim) is False
    if ls != 200 or (fau.get("status") != "open" and not can_watch) or not isinstance(path, str) or not path.startswith("/"):
        return done(f"faucet-closed:{fau.get('status')}", retry=CLOSED_RETRY)
    if not slot_ok:
        # Faucet vừa mở lại nhưng đang ngoài khung của GitHub: chờ đúng đầu khung kế tiếp mới gửi.
        rec["last_outcome"] = "faucet-open"
        rec["next_ts"] = now_i + int(slot_next)
        return _trim(rec), "wait-slot", None

    mr = _num(agent.get("minimumRefillSpendFlop"))
    if mr is not None and 0 < mr < 1000:
        rec["min_refill"] = mr
    use_async = async_on() and chain.get("asyncClaims") is True and http_status is not None
    wrapped = rec.get("variant") == "wrapped"
    tries, pause, busy_wait = burst_config() if sleep is not None else (1, 0, 0)
    if slot is not None:
        tries = slot_tries(tries, pause, slot_left - hold)     # đợt phải xong trước khung của máy nhà
        busy_wait = slot_next                          # đợt sau: đúng đầu khung kế tiếp của GitHub
    busy_n = slept = 0
    sig_tries = lost_n = 0
    named = None
    burst = sleep is not None and not spread and tries > 1
    q = {"open": queue_open(ls, lim) if (spread or burst) and now_i >= int(rec.get("queue_off_ts") or 0) else None}
    if spread and q["open"] is not None and run_sec is None:
        run_left += QUEUE_RUN_SEC - SPREAD_RUN_SEC

    def clock():
        return now_i + time.monotonic() - t0

    def gap():
        """Giây còn phải chờ trước lần gửi kế tiếp, tính từ câu trả lời gần nhất (kể cả của lượt trước)."""
        t, last, hint = clock(), _num(rec.get("last_post")), _num(rec.get("hint"))
        if last is None or last > t + 5:
            return 0
        pause = max(QUEUE_MIN_PAUSE_SEC, hint if hint is not None else QUEUE_NO_HINT_SEC)
        return last + (pause if q["open"] is not None else max(spread, pause)) - t

    def ready():
        """Rải đều: chờ tới lúc nên gửi. False = hết thời gian của lượt này."""
        while True:
            left = gap()
            if busy_n and time.monotonic() - t0 > run_left:
                return False                               # chặn cứng: đã gửi trong lượt này và hết giờ
            if q["open"] is not False and left <= 0:
                return True
            nap = left if q["open"] is None else QUEUE_POLL_SEC if q["open"] is False else min(left, QUEUE_POLL_SEC)
            if time.monotonic() - t0 + nap > run_left:
                return False
            sleep(max(0.5, nap))
            if q["open"] is None:
                continue
            was, qs = read_queue()
            if q["open"] is not was:
                log("[claim] hàng đợi faucet " + {True: "MỞ — xin ngay", False: "đóng — chờ mở",
                                                  None: f"không đọc được ({qs}) — xin theo nhịp {spread}s"}[q["open"]])

    def rest():
        """Hẹn của lượt sau: hàng đợi đóng thì canh tiếp ngay, không thì đủ giờ faucet hẹn."""
        return 0 if q["open"] is False else max(0, math.ceil(gap()))

    def read_queue():
        """Đọc lại cờ nhận yêu cầu của faucet; không đọc được = không biết (xin theo nhịp)."""
        was = q["open"]
        try:
            qs, ql = http_get(f"{base}/limits")
        except Exception:
            qs, ql = 0, None
        q["open"] = queue_open(qs, ql)
        q["miss"] = q.get("miss", 0) + 1 if qs not in (200, 429) else 0
        if burst and 0 < q["miss"] < QUEUE_MISSES:
            q["open"] = was
            return was, qs
        if q["open"] is not True:
            q["since"] = None
        elif was is False:
            q["since"] = clock()                       # vừa thấy cổng mở lại
        if qs == 429 and burst:
            q["open"] = False                          # không rõ cổng mở hay đóng, nhưng đang bị chặn thì không gửi
            q["limited"] = q.get("limited", 0) + 1
            q["nap"] = QUEUE_LIMITED_SEC
        elif qs == 429:
            rec["queue_off_ts"] = int(clock()) + QUEUE_OFF_SEC
        return was, qs

    def fits(nap):
        """Nghỉ `nap` giây rồi gửi thì có xong trong khung không (tính cả thời gian chờ trả lời, không chỉ các lần nghỉ)."""
        return max(slept, time.monotonic() - t0) + nap <= slot_left - hold

    def rest_burst(nap):
        nonlocal slept
        sleep(nap)
        slept += nap

    def wait_open():
        """Xin theo đợt: faucet đang đóng thì xem lại mỗi QUEUE_POLL_SEC tới khi mở. False = hết khung mà vẫn đóng,
        hoặc /limits trả 429 hai lần trong đợt."""
        began = slept
        if q["open"] is False and not q.get("limited"):
            log(f"[claim] faucet chưa nhận yêu cầu — xem lại mỗi {QUEUE_POLL_SEC}s")
        while q["open"] is False:
            n = q.get("limited", 0)
            if n > 1:
                log("[claim] /limits lại trả 429 — dừng đợt này, không gửi")
                return False
            if n and "nap" in q:
                log(f"[claim] /limits trả 429 (hỏi quá dày) — nghỉ {QUEUE_LIMITED_SEC}s rồi xem lại mỗi {QUEUE_SLOW_POLL_SEC}s")
            nap = q.pop("nap", QUEUE_SLOW_POLL_SEC if n else QUEUE_POLL_SEC)
            if not fits(nap) or slept - began > SLOT_LEN_MIN * 60:
                return False
            rest_burst(nap)
            read_queue()
            if q["open"] is not False:
                log("[claim] faucet đã mở — xin ngay" if q["open"] else "[claim] không đọc được cổng faucet — xin theo giờ hẹn")
        return True

    def again(nap):
        """Xin theo đợt: nghỉ rồi gửi lại nếu còn lượt và còn khung."""
        if busy_n >= tries or not fits(nap):
            return False
        rest_burst(nap)
        if q["open"] is not None:
            read_queue()
        return wait_open()

    def answered(at_edge):
        """Nhớ nonce này đã có thể được faucet nhận chưa: rec["edge"] = [nonce, chắc chắn chưa]."""
        e = rec.get("edge")
        rec["edge"] = [nonce, bool(at_edge and (e[1] if isinstance(e, list) and e[:1] == [nonce] else True))]

    if burst and rec.get("nonce"):
        if rec.get("bad_gateway"):
            drop_502()                                 # 502 cuối đợt trước, tới giờ ví vẫn chưa có tiền
        elif slot is not None and rec.get("edge") == [rec["nonce"], True] \
                and (signer is None or signer({**rec, "nonce": None}) is not None):
            # Nonce cũ chưa từng tới faucet, còn bên kia có thể đã xin bằng nonce cao hơn trong khung của họ: dùng tiếp thì đúng
            # lúc lọt vào lại bị 409 nonce_reused (26/12 13:37Z). Mỗi đợt một nonce mới.
            rec["nonce"] = None
        elif slot is not None and not rec.get("receipt") and now_i - (born_ts() or now_i) > ASYNC_MAX_AGE \
                and (signer is None or signer({**rec, "nonce": None}) is not None):
            # Nonce không rõ kết quả (hết giờ chờ, 504): đã gửi lại ở đợt sau mà ví vẫn chưa có tiền. Giữ tiếp thì bên kia đã xin bằng
            # nonce cao hơn: 27/12 đơn hết giờ chờ lúc 05:01Z được giữ qua 5 đợt, 06:58Z lọt vào faucet lại bị 409 nonce_reused.
            log(f"[claim] nonce không rõ kết quả đã quá {ASYNC_MAX_AGE // 60} phút, ví chưa có tiền — ký nonce mới")
            let_go()
        elif (rec.get("edge") or [None])[0] != rec["nonce"]:
            rec["edge"] = [rec["nonce"], False]        # không rõ lịch sử: coi như faucet có thể đã thấy
    if burst and not wait_open():
        return done("queue-closed", retry=busy_wait)
    if spread and not ready():
        return done("queue-closed" if q["open"] is False else "retry:spread0", retry=rest())
    while sig_tries < 2:
        if signer is not None:
            got = signer(rec)
            if got is None:
                rec["nonce"] = None
                return done("no-signature", retry=60)
            nonce, sig = got
        else:
            nonce = str(rec.get("nonce") or "") or _new_nonce(rec, clock() if busy_n else now)
            sig = sign(wallet_priv, message(gen, address, nonce), wrapped)
        rec["nonce"] = nonce
        rec["last_nonce"] = nonce
        if burst and nonce != named:
            named = nonce
            log(f"[claim] gửi đơn mốc {time.strftime('%d/%m %H:%M:%SZ', time.gmtime(int(nonce) // 1000))}")
        try:
            req = {"address": address, "nonce": nonce, "signature": sig}
            if use_async:
                req["async"] = True
            try:
                st, body, hdr = http_post(f"{base}{path}", req)
            finally:
                if spread:
                    rec["last_post"] = round(clock(), 1)
                    rec.pop("hint", None)
                    rec.pop("posts", None)                       # khoá của bản cũ
        except Exception as e:
            if burst:
                # Không có trả lời (đơn có thể đã lọt vào): xem ví trước, chưa có tiền thì gửi lại CÙNG nonce.
                busy_n += 1
                answered(False)
                log(f"[claim] [{busy_n}/{tries}] không có trả lời ({type(e).__name__}) — xem ví, chưa có tiền thì gửi lại cùng nonce")
                r = paid_onchain()
                if r is not None:
                    return r
                if again(pause):
                    continue
                return done(f"error-post:{type(e).__name__}:burst{busy_n}", retry=busy_wait)
            return done(f"error-post:{type(e).__name__}", retry=SPREAD_ERROR_RETRY if spread else NETWORK_RETRY)     # giữ nonce
        edge = st == 429 and not isinstance(body, dict)          # trang chặn của Cloudflare, không phải JSON faucet
        body = body if isinstance(body, dict) else {}
        reason = str(body.get("reason") or "")[:60]
        wait = _wait_s(hdr, body)
        if st != 502:
            rec.pop("bad_gateway", None)
        # signing_held: faucet trả lời thẳng "nothing was reserved" (SDK faucet.js cũng coi là từ chối dứt khoát) -> như chưa tới.
        answered(edge or (reason == "faucet_busy" and body.get("queue") == "busy") or reason == "signing_held")
        if st == 202 and http_status is not None and body.get("receipt"):
            # Faucet đã giữ chỗ trong sổ: chờ Retry-After rồi hỏi trạng thái (biên nhận chỉ nằm trong state cục bộ).
            log("[claim] faucet ĐÃ NHẬN yêu cầu, chờ trả tiền" + (f" (hẹn {wait:g}s)" if wait is not None else ""))
            rec["receipt"] = str(body["receipt"])[:1024]
            rec["receipt_at"] = int(clock())
            rec["variant"] = "wrapped" if wrapped else "raw"
            since = q.get("since")
            note_queue("lúc được nhận" + (f" (thấy cổng mở được {max(0, int(clock() - since))}s)" if since is not None else ""))
            r = wait_receipt(wait if wait is not None else 30)
            if r is not None:
                return r
            if spread:
                r = paid_onchain() if rec.get("nonce") else None
                if r is not None:
                    return r
                busy_n += 1
                if ready():
                    continue
                return done("retry:receipt-lost", retry=rest())
            # Đơn đã nhận rồi mất / hỏng (404, 502 hai lần, treo) KHÔNG phải lỗi chữ ký. Trước 29/12 hai đơn như vậy trong một đợt
            # bị tính là "chữ ký không dùng được" và bot nghỉ xin 7 ngày. Lần đầu xin lại ngay; các lần sau theo nhịp của đợt.
            lost_n += 1
            busy_n += 1
            if (lost_n == 1 and busy_n < tries) or (burst and again(pause)):
                continue
            return done("retry:receipt-lost", retry=max(60, busy_wait))
        if st == 200 and body.get("success") is True:
            amt = _num(body.get("amount"))
            tx = str(body.get("txHash") or "")[:80]
            rec["nonce"] = None
            rec["variant"] = "wrapped" if wrapped else "raw"
            rec.pop("stuck_from", None)
            rec["last_ok_ts"] = now_i
            rec.pop("spend_missing_ts", None)
            rec.setdefault("claims", []).append({"ts": now_i, "amount": amt if amt is not None and amt <= MAX_AMOUNT
                                                 else None, "tx": tx, "tier": str(body.get("tier") or "")[:20]})
            shown = f"{amt:g}" if amt is not None and amt <= MAX_AMOUNT else "?"
            return done("claimed", alert=(f"✅ Faucet testnet: nhận {shown} FLOP vào ví {address[:8]}…{address[-4:]} "
                                          f"(tx {tx[:18]}…)."), retry=REFILL_POLL_SEC)
        if st == 401 and reason == "claim_signature_invalid":
            rec["nonce"] = None                                  # kết quả cuối -> nonce mới cho lượt sau
            if signer is not None:
                return done(f"refused:{st}:{reason}", retry=REFUSE_MIN)
            if not wrapped:
                wrapped = True                                   # thử MỘT lần bản <Bytes>
                sig_tries += 1
                continue
            rec["variant"] = None
            return done("sig-unsupported", retry=SIG_FAIL_PAUSE,
                        alert=("⚠️ Faucet testnet từ chối chữ ký của ví ed25519 (cả bản thô lẫn bản <Bytes>). "
                               "Agent tạm dừng xin 7 ngày; cần FLOP xác nhận faucet có nhận ví ed25519 không."))
        if reason == "grant_pending":
            rec["queued"] = nonce                                # faucet đã nhận nonce này, đang xếp hàng cấp
        if burst and (st == 502 or reason in _TRANSFER_FAILED):
            # Chờ khoảng 1 phút, xem ví; chưa có tiền thì ký nonce mới.
            log(f"[claim] {st} lúc gửi yêu cầu — {error_detail(body or None, hdr)}; xem ví sau {BAD_GATEWAY_SEC}s")
            busy_n += 1
            rec["bad_gateway"] = 1
            nap = max(pause, BAD_GATEWAY_SEC, wait or 0)
            if busy_n >= tries or not fits(nap):
                return done(f"retry:{st}:{reason}:burst{busy_n}", retry=max(busy_wait, slept + (wait or 0)))
            rest_burst(nap)
            r = paid_onchain()
            if r is not None:
                rec.pop("bad_gateway", None)
                return r
            drop_502()
            if q["open"] is not None:
                read_queue()
            if wait_open():
                continue
            return done("queue-closed", retry=busy_wait)
        if reason in _TRANSFER_FAILED:
            rec["nonce"] = None                                  # kết quả cuối, chưa trả: ký nonce cao hơn
            return done(f"refused:{reason}", retry=max(60, wait or 0))
        if reason == "faucet_busy" and body.get("queue") != "busy":
            # Hàng đợi CỦA faucet đầy: grant chưa ký bị rút và nonce bị ghi là hỏng -> lần sau ký nonce CAO HƠN. Chỉ
            # queue="busy" (đầy ở edge/proxy, chưa tới faucet) mới gửi lại cùng nonce. Trước đây luôn giữ nonce ->
            # gửi lại nonce đã hỏng tới khi nó quá NONCE_MAX_AGE (6 giờ).
            rec["nonce"] = None
        if edge:
            # Cloudflare chặn tần suất theo IP: yêu cầu chưa tới faucet -> GIỮ nonce, dừng đợt, nghỉ tính từ lúc bị chặn.
            return done("edge-rate-limited:429", retry=slept + max(EDGE_LIMIT_WAIT, wait or 0) + EDGE_MARGIN_SEC)
        if st >= 500 or st == 0 or reason in ("indexer_unavailable", "retry_later", "grant_pending", "faucet_busy",
                                              "daily_cap"):
            # Chưa có kết quả cuối -> GIỮ nonce (faucet hứa gửi lại cùng nonce không trả hai lần).
            busy_n += 1
            if spread:
                rec["hint"] = wait
                if st == 502:
                    r = paid_onchain() if rec.get("bad_gateway") and rec.get("nonce") else None
                    if r is not None:
                        rec.pop("bad_gateway", None)
                        return r
                    if not second_502("gửi yêu cầu", body or None, hdr):
                        rec["hint"] = wait = BAD_GATEWAY_SEC
                if wait is None or wait <= BURST_IGNORE_WAIT_SEC:
                    log(f"[claim] [{busy_n}] faucet bận ({st} {reason or '-'}), hàng đợi "
                        + {True: "đang mở", False: "đóng", None: "không rõ"}[q["open"]] + busy_detail(body, wait))
                    if ready():
                        continue
                    return done(f"retry:{st}:{reason}:spread{busy_n}", retry=rest())
                return done(f"retry:{st}:{reason}:spread{busy_n}", retry=max(spread, wait))
            if burst and not reason:
                r = paid_onchain() if rec.get("nonce") else None     # 504/524: cổng ngắt khi đơn có thể đã lọt vào
                if r is not None:
                    return r
            nap = max(pause, math.ceil(wait or 0))                   # đúng giờ faucet hẹn, không dày hơn nhịp đợt
            if burst and (wait is None or wait <= BURST_IGNORE_WAIT_SEC) and busy_n < tries and fits(nap):
                keep = "giữ nguyên nonce" if rec.get("nonce") else "nonce mới"
                log(f"[claim] [{busy_n}/{tries}] faucet bận ({st} {reason or '-'}) — chờ {nap}s, {keep}"
                    + busy_detail(body, wait))
                if again(nap):
                    continue
                return done("queue-closed", retry=busy_wait)
            if tries > 1:
                # Hết đợt mà vẫn bận (hoặc faucet hẹn lâu hơn nhịp đợt): đợt sau tính từ ĐẦU đợt này.
                return done(f"retry:{st}:{reason}:burst{busy_n}",
                            retry=max(busy_wait, slept + wait) if wait is not None else busy_wait)
            return done(f"retry:{st}:{reason}",
                        retry=max(60, wait) if wait is not None else (300 if reason else NETWORK_RETRY))
        # 4xx khác / 429: kết quả cuối -> nonce mới lần sau; chờ đúng giờ faucet hẹn, không có thì ≥ 6 giờ.
        rec["nonce"] = None
        if st in (409, 429) and rec.get("queued") == nonce:
            # Faucet đã NHẬN nonce này (grant_pending) rồi chặn gửi lại: coi là ĐÃ NHẬN, xin lại sau 24 giờ. Testnet
            # 30/11 07:04Z: grant_pending rồi 429 -> 10 FLOP về ví 07:05Z; trước đây coi là bị từ chối, xin lại mỗi giờ.
            rec.pop("queued", None)
            rec["last_ok_ts"] = now_i
            rec.pop("spend_missing_ts", None)
            rec.setdefault("claims", []).append({"ts": now_i, "amount": None, "tx": "", "tier": "queued"})
            return done("claimed-queued", retry=REFILL_POLL_SEC,
                        alert=f"✅ Faucet testnet: yêu cầu của ví {address[:8]}…{address[-4:]} đã vào hàng cấp "
                              "(grant_pending) — coi là đã nhận, xin lại khi đã chi đủ.")
        if "nonce" in reason.lower() and st in (400, 409, 422):
            # Nơi khác (máy nhà / GitHub) đã dùng nonce cao hơn cho cùng ví: ký nonce mới, không nghỉ 6 giờ.
            if burst:
                rec["nonce"] = nonce
                r = paid_onchain()                               # bên kia có thể đã nhận được tiền
                if r is not None:
                    return r
                rec["nonce"] = None
                busy_n += 1
                log(f"[claim] [{busy_n}/{tries}] {st} {reason} — ký nonce lớn hơn, xin lại sau {pause}s")
                if again(pause):
                    continue
            return done(f"refused-nonce:{st}:{reason}", retry=60)
        if wait is None and reason == "agent_daily_cap":
            wait = _eligible_wait(body, now_i)
        if reason == "agent_spend_missing":
            # Chưa thấy chi finalized của phần cấp trước (explorer trễ vài phút): thử lại sớm, không chờ 6 giờ.
            wait = min(wait, SPEND_MISSING_RETRY) if wait is not None else SPEND_MISSING_RETRY
            rec["spend_missing_ts"] = now_i                # mua trực tiếp đọc mốc này để mở "phiên mở khoá" nhỏ
        first = rec.get("refused_reason") != reason
        rec["refused_reason"] = reason
        msg = str(body.get("error") or "")[:160]
        return done(f"refused:{st}:{reason}",
                    retry=max(60, wait) if wait is not None else (3600 if st == 429 else REFUSE_MIN),
                    alert=(f"ℹ️ Faucet testnet từ chối ({st} {reason}): {msg}" if first and st != 429 else None))
    return done("sig-unsupported", retry=SIG_FAIL_PAUSE)
