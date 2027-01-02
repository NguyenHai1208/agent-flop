# SPDX-License-Identifier: MIT
"""flop_direct — MUA COMPUTE TRỰC TIẾP từ một miner: kênh compute đứng tên CHÍNH ví agent.

Vì sao có module này: mua qua gateway (flop_gateway) thì kênh compute đứng tên tài khoản gateway dùng
chung (broker 5GsXb3Tm…), không phải ví agent — chi tiêu được tính cho broker. Đường đứng tên ví mình là
phiên trực tiếp: ví agent tự mở kênh với một miner, miner trả lời, kênh settle on-chain.

Không tự cài đặt giao thức: chạy CLI CHÍNH THỨC của FLOP (`flop session run`, SDK `runDirectSession`),
mặc định qua image container ghim DIGEST (ghcr.io/flop-labs/flop-core/cli, theo flop.network/releases.json)
để job đang giữ khoá agent không tải cây phụ thuộc npm không kiểm được. Luồng một lượt:

  1. Đối soát các kênh đã mở ở lượt trước qua explorer (finalized): kênh đứng tên ví mình, PAID ->
     ghi sổ minerPaid + burned (token_manager.record_direct_spend); hoàn tiền -> bỏ, 0 FLOP.
  2. Chốt chặn: tắt / thiếu cấu hình / miner là chính ví mình hoặc nằm trong danh sách chặn / còn kênh
     chưa xong / đang nghỉ / chạm trần ngày / không đủ thời gian của lượt -> không mở kênh mới.
  3. Nạp khoá ví vào keystore TẠM (mật khẩu ngẫu nhiên, thư mục tạm, xoá ngay sau lượt). Seed chỉ đi qua
     biến môi trường của đúng lệnh `keys import`; CLI phải trả ĐÚNG địa chỉ ví agent, không thì dừng.
  4. `session run --via offer` (mặc định: chỉ dùng offer có chữ ký của miner). `force` mở kênh không cần
     offer — kênh miner không xác nhận bị KHOÁ tới hạn on-chain — chỉ khi FLOP_DIRECT_ALLOW_FORCE=on.

Chế độ: TESTNET_ENABLED tắt -> chạy tập trên devnet, KHÔNG ghi sổ (như gateway). Mọi I/O tiêm được
(runner, fetch_channel, book_fn) để test không cần mạng, Docker hay Node.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import secrets
import shlex
import shutil
import subprocess
import threading
import tempfile
import time
from decimal import ROUND_DOWN, ROUND_UP, Decimal, InvalidOperation

import flop_gateway as fg

KEY = "flop_direct"
# releases.json (2026-11-22): cli.image — bản >= 0.1.172 có `session run`. v0.1.418 = SDK 0.7.2, nhận runtime devnet
# 1014020/1014027/1014029; v0.1.321 (SDK 0.5.2) bị runtime đó từ chối (flop-labs/network#238). Đã đối chiếu mã CLI hai bản:
# mọi tham số agent dùng (keys import, session run, channel finalize, --output agent) và JSON trả về không đổi.
# 2026-11-27: v0.1.514 = @flop-labs/cli 0.10.2 + SDK 0.13.1 (đọc app/package.json trong layer ghcr), nhận runtime testnet
# 1014039 và có `session run --max-duration`. v0.1.505 (releases.json lúc đó) chỉ có CLI 0.9.1: không có --max-duration, kênh
# mặc định 120 block -> settle hỏng (AttestationStale, flop-labs/network#1338) nên bị bỏ qua. Các tham số agent dùng
# (keys import --secret-env/--out/--password-env/--type, --output agent, session run, channel finalize) vẫn còn.
# v0.1.523 (build 2026-11-27 02:08Z, revision b12ab55a) mang CLI 0.10.3: Flop Labs 28/11 "Use the latest command line
# tool, older versions get refused by the chain". Job `cli-image` trong CI kéo đúng digest này và in phiên bản CLI.
# v0.1.538 (build 2026-11-28 12:31Z, revision 172e9430): bản kèm CLI 0.10.4 (npm 12:39Z), sau nâng runtime 1014040.
# v0.1.544 (build 2026-11-30 02:27Z, revision e574b0f6; CLI 0.10.4, SDK 0.13.1 với runtime-compatibility tới 1014042):
# testnet nâng runtime lên 1014042 -> v0.1.538 bị SDK từ chối trước khi mở kênh ("Unsupported runtime spec version
# 1014042; qualified spec versions are ... 1014041"), lượt 30/11 07:17Z mọi phiên đều hỏng.
# v0.1.651 (= tag 0.11.1, 08/12: runtime tới 1014049, cùng bộ tham số). Trước: v0.1.607 (= tag 0.11.0, 05/12; runtime-compatibility tới 1014047 — testnet nâng runtime 1014047 ngày 05/12, v0.1.567 báo
# "Unsupported runtime spec version"). Trước: v0.1.567 (01/12; CLI 0.10.5, SDK 0.14.0, tới 1014042): CLI 0.1.544 tự báo "CLI
# 0.1.567 is available". Đã đối chiếu layer app: mọi tham số agent dùng còn nguyên; computeChannel / connectFlopApi /
# miner-admission (fetch/verifySessionInfoProof, modelIdentityHash) / expireForceOpen vẫn có. Mặc định thời hạn kênh mới
# của CLI (3600 block) không ảnh hưởng: đường force luôn truyền --max-duration.
# v0.1.848 (= tag 0.13.0, 21/12): testnet nâng runtime 1014058 ngày 22/12, v0.1.772 (CLI 0.12.2) báo "Unsupported runtime
# spec version 1014058" ở mọi miner. Đã đối chiếu: tham số agent dùng và hai bản vá (trần phí, chờ lượt) còn khớp.
# v0.1.880 (= tag 0.14.0, 25/12; vẫn nhận runtime tới 1014058): khi đóng phiên mà miner báo 503 / "đang đóng" / "chưa xong lượt",
# SDK 0.19.0 gửi lại đúng yêu cầu đóng đó mỗi 5 giây (tối đa ~10 phút); SDK 0.18.0 bỏ kênh ngay lần từ chối đầu. 27/12: đối chiếu
# gói npm của hai bản, tham số CLI và mọi bản vá của agent khớp như nhau.
# v0.1.928 (= tag 0.15.1, 31/12): testnet nâng runtime 1014062 sáng 31/12, v0.1.880 báo "Unsupported runtime spec version 1014062"
# ở mọi miner. Đã đối chiếu gói npm hai bản: cả 18 chỗ vá khớp như nhau, tham số session run / channel finalize / keys import không đổi.
DEFAULT_IMAGE = ("ghcr.io/flop-labs/flop-core/cli:v0.1.928"
                 "@sha256:f5c4199dd367036c5dda4edad1937badb755aae2eb0438d3b802b23a2b0dd00e")   # CLI 0.15.1 / SDK 0.20.0: nhận runtime 1014062
# ESCROW LÀ CHI PHÍ: SDK (compute-channel/session-estimate) ghi "A cooperative spot settle pays the whole escrow
# to the miner (D-0403), so the escrow is the cost, not a ceiling". Không đặt FLOP_DIRECT_MAX_FLOP -> escrow =
# minEscrow của offer miner công bố (mức thấp nhất miner nhận), kẹp dưới FLOP_DIRECT_ESCROW_CAP.
DEFAULT_ESCROW_CAP = Decimal("100")  # trần escrow MỘT phiên (FLOP_DIRECT_ESCROW_CAP)
HARD_MAX_FLOP = Decimal("2000")      # trần cứng mỗi phiên, kể cả khi cấu hình sai (14/12: 200 -> 400, 01/01: -> 2000 theo yêu cầu)
DEFAULT_MIN_SESSION_FLOP = Decimal("4")   # cọc tối thiểu một phiên khi "dồn số dư": dưới mức này thì chờ faucet
# ĐỊNH CỠ PHIÊN (đo devnet 2026-11-13): mọi model trong registry giá 0.003 FLOP/GFLOP (epochPricePerGflop 3e15 raw),
# kênh thật khớp 0.00288–0.00299; công suất miner hiệu chuẩn 10–130 GFLOP/s. Một miner chạy liên tục chi được
# cap × giá × 86400 (10 GF/s ≈ 2600 FLOP/ngày) — nút thắt là CỠ phiên, không phải số phiên. Settle phải chờ tới
# khi khối lượng <= cap × số block đã trôi, nên phiên được thu cho vừa cap × FLOP_DIRECT_SETTLE_TARGET_SEC.
DEFAULT_PRICE_PER_GN = Decimal("0.003")
DEFAULT_CAP_GFS = 10.0               # công suất giả định khi chưa biết gì về miner (thấp -> phiên nhỏ, an toàn)
DEFAULT_SETTLE_TARGET_SEC = 300      # thời gian chờ settle mục tiêu (< FLOP_DIRECT_TIMEOUT_SEC mặc định 600)
DEFAULT_MARGIN_PCT = 20              # dư escrow so với ước lượng (thiếu -> CLI từ chối lượt, kênh chờ hạn để hoàn)
DEFAULT_GN_PER_TOKEN = 2.0           # GFLOP/token khi không suy được cỡ model (≈ 2 × 1B tham số)
DEFAULT_MAX_OVERPAY = 3.0            # minEscrow > 3 lần chi phí việc ước lượng ...
DEFAULT_OVERPAY_MIN = Decimal("1")   # ... và dư >= 1 FLOP -> không mua (FLOP_DIRECT_MAX_OVERPAY / _OVERPAY_MIN_FLOP)
MIN_TOKENS = 16
GNPT_EMA = 0.5                       # trọng số số đo mới khi học GFLOP/token từ kênh đã settle
_HASH_RE = re.compile(r"^0x[0-9a-fA-F]{64}$")
DEFAULT_MAX_PER_DAY = 25.0         # FLOP escrow tối đa mỗi ngày UTC
# TRẢI ĐỀU trong ngày (FLOP_DIRECT_PACE, mặc định bật): đến giờ h (UTC) chỉ được cam kết tối đa
# trần_ngày × (h + 1) / cửa_sổ — đường CỘNG DỒN, không phải hạn mức từng giờ, nên lượt lỗi không làm mất phần
# chi: lượt sau thấy chậm thì mở thêm phiên (tới FLOP_DIRECT_MAX_PER_RUN) để đuổi kịp. Cửa sổ < 24h chừa giờ
# dự phòng cuối ngày; độ lệch ngẫu nhiên (ổn định trong một giờ) để nhịp không đều tăm tắp.
DEFAULT_PACE_WINDOW_H = 20
DEFAULT_PACE_JITTER_PCT = 20
DEFAULT_TIMEOUT_SEC = 600          # CLI tự chờ hạn on-chain rồi thu hồi khi miner không xác nhận
# Thời hạn kênh (giây = block) truyền cho CLI qua --max-duration. Đường force (không có offer) luôn truyền — CLI 0.10.x mặc
# định 1200 s, dài hơn ngân sách bước direct (FLOP_DIRECT_RUN_BUDGET_SEC <= 1080) nên CLI sẽ bị giết trước hạn kênh. Testnet
# 26/11: ack -> settle mất 116-189 block, kênh 120 block hỏng hết (flop-labs/network#1338) -> 600 còn dư ~3 lần.
DEFAULT_FORCE_MAX_DURATION_SEC = 600
MIN_MAX_DURATION_SEC = 300
ERROR_BACKOFF_SEC = 3600
# Lỗi phiên LIÊN TIẾP với cùng miner (vd. không xác nhận force-open): nghỉ tăng gấp đôi 1h -> 2h -> 4h -> 8h (trần).
# Testnet 27/11: m9/m14 ngừng phục vụ từ 03:30Z mà cứ hết 1 giờ lại bị thử, mỗi lần ~0.015 FLOP phí + ~11 phút.
ERROR_BACKOFF_MAX_SEC = 8 * 3600
# SỨC KHOẺ MINER (FLOP_DIRECT_HEALTH, mặc định bật): đọc kênh gần đây của miner trên explorer (mọi agent, không tốn phí).
# Miner từng có kênh PAID nhưng kênh PAID mới nhất đã quá HEALTH_STALE_SEC = "ngừng trả" -> chỉ thử thăm dò mỗi
# STALE_PROBE_SEC một lần (miner hồi lại thì tự dùng lại khi nó trả tiền cho ai đó). Miner đang trả được ưu tiên trước
# (nhiều kênh PAID trong cửa sổ hơn = trước), miner chưa có lịch sử xếp sau, miner ngừng trả xếp cuối.
HEALTH_STALE_SEC = 3 * 3600
STALE_PROBE_SEC = 3 * 3600
# "ĐANG HỎNG": N kênh ĐÃ CÓ KẾT CỤC gần nhất của miner (mọi agent) đều không PAID -> xử như "stale" (chỉ thăm dò) dù
# còn PAID trong cửa sổ 3 giờ. Testnet 27/11: 5EyqNiBM trả đều tới 19:09Z rồi chỉ còn timedout/REFUNDED, nhưng luật
# 3 giờ vẫn coi là "ok" tới 22:09Z. Kênh còn mở (LOCKED) chỉ tính là "không PAID" khi đã quá HEALTH_LOCKED_SEC.
HEALTH_DEGRADED_N = 3
HEALTH_LOCKED_SEC = 30 * 60
# Explorer SẬP (FLOPScan hay trả 503 "Era-T reader unavailable", 29/11 có lúc >15 phút): không đọc được kênh của miner
# thì dùng lại sức khoẻ ĐÃ LƯU của miner đó nếu chưa quá HEALTH_CACHE_SEC, thay vì coi mọi miner là "không rõ" (khi
# đó vòng xoay có thể rơi vào miner đã chết, mất ~10 phút + phí). Đọc hỏng một miner thì cả lượt coi explorer sập,
# không gọi tiếp cho các miner còn lại.
HEALTH_CACHE_SEC = 6 * 3600
# Không có cả sức khoẻ đã lưu (explorer sập từ lâu): xếp theo LỊCH SỬ PHIÊN CỦA CHÍNH VÍ trong OWN_HISTORY_SEC — miner
# mà phiên gần nhất của ví với nó xong thì luân phiên trước, miner mà phiên gần nhất lỗi / không rõ kết quả xếp cuối.
# Testnet 29/11 11:43-12:30Z: explorer sập ~3 giờ, vòng xoay lần lượt rơi vào 5DZg2SeJ, 5EyqNiBM, 5HHGMQ3r (đều vừa
# lỗi với ví) trong khi 5GYkfhrk/5FZAzdnV vừa trả đều.
OWN_HISTORY_SEC = 24 * 3600
# Trong nhóm miner "đang trả": miner có TỈ LỆ PAID cao hơn (mọi agent, HEALTH_RATE_SEC gần nhất) được thử trước; cùng bậc
# thì vẫn lần lượt (lâu chưa dùng trước). Testnet 30/11 (6 giờ, Qwen3-8B, tính cả kênh khoá quá HEALTH_LOCKED_SEC):
# frbl 94%, miner08 69% nhưng m01 45% (222 agent dồn vào) / m23 42% — luân phiên đều thì nửa số phiên rơi vào miner
# kém. Chỉ đếm kênh CỠ CỦA VÍ (escrow trong [x0.25, x1.05] trần escrow): miner đặt escrow tối thiểu (m7/m2
# 138-201-203-184 chỉ trả khi >= 3.5) trả đều kênh lớn nhưng hỏng mọi kênh cỡ của ví; kênh "bụi" 0.01-0.1 của agent
# khác có kinh tế khác hẳn. Ít hơn HEALTH_RATE_MIN kết cục cỡ đó thì đếm mọi kênh.
# Bậc = floor(10 x (PAID+1)/(kết cục+2)) — làm trơn để miner ít mẫu không nhảy lên đầu chỉ nhờ 1/1.
HEALTH_RATE_SEC = 6 * 3600
HEALTH_RATE_MIN = 4
# Trộn thêm KẾT CỤC CỦA CHÍNH VÍ với từng miner (PAID / hoàn tiền, OWN_HISTORY_SEC gần nhất): 01/12 edge-35 đạt 65%
# trên toàn mạng nhưng hỏng 0/2 với ví. Bậc cuối = (1-OWN_WEIGHT) x bậc toàn mạng + OWN_WEIGHT x bậc của ví (không có
# lịch sử -> trung tính 5). Giữ tối đa OWN_HIST_KEEP kết cục mỗi miner.
OWN_WEIGHT = 0.3
OWN_HIST_KEEP = 20
# Trạng thái miner trên explorer (/api/miners/<địa chỉ>): chỉ phạt các trạng thái HỎNG RÕ RÀNG (blacklisted, không
# active, không còn online). KHÔNG phạt theo phiên bản worker hay "available": 01/12 miner08/miner02 (0-1% PAID) vẫn
# báo available + 0.1.544, còn edge-12 (77%, tốt nhất) chạy 0.1.537.
_MINER_OK_AVAIL = ("available", "online")
# Luân phiên các miner "đang trả" có KẾT CỤC GẦN NHẤT (kênh của bất kỳ agent nào) là PAID và ví mình không đang
# lỗi liên tiếp với miner đó: miner lâu chưa dùng nhất trước. Trước đây chỉ luân phiên miner có PAID trong 1 giờ ->
# miner khoẻ nhưng tạm ít khách (28/11: 5EfSPZVx, 5DZg2SeJ) bị loại, mọi phiên lại dồn vào một miner.
# CLI từ chối RÕ RÀNG vì không tới được RPC chain (vd. "RPC unreachable: connection to wss://... timed out"): lỗi của
# mạng chung, không phải của miner -> nghỉ CHUNG ngắn rồi thử lại, không chặn miner 1 giờ. Testnet 27/11: RPC quá tải
# (trả lời 4-10 s, sát ngưỡng 10 s của CLI) khiến cả 2 miner bị chặn 1 giờ mỗi lần chập chờn.
RPC_BACKOFF_SEC = 600
FEE_HIGH_BACKOFF_SEC = 300
FEE_RESET_TAG = "fee_ceiling_reset_1212"
# RPC TỚI ĐƯỢC nhưng block finalized lệch quá SPEND_FRESH_LIMIT_MS (SDK không ký): độ lệch dao động nhanh (01/12: 21 s
# lúc 09:47Z, ổn lại sau vài phút) và lần kiểm không gửi giao dịch nào -> chỉ bỏ MỘT lượt (lượt 5 phút kế tiếp thử
# lại), thay vì RPC_BACKOFF_SEC (mất 2 lượt ngay sau khi faucet về).
RPC_LAG_BACKOFF_SEC = 240
# Giới hạn KẾT NỐI RPC của CLI (`--rpc-timeout`, mặc định của CLI 10 s): gồm mở wss + tải metadata (~1 MB) + phiên bản
# runtime + genesis. Testnet 27/11 quá tải: mỗi lệnh đọc state ~3 s (từ VN) tới 5-10 s (runner Mỹ) -> 10 s không đủ
# dù đường mạng thông (rpc-probe: wss 5/5 OK). Chỉ là thời gian CHỜ kết nối, không đổi gì on-chain.
DEFAULT_RPC_TIMEOUT_MS = 60_000
# SDK chỉ KÝ lệnh chi khi block finalized mà RPC thấy có timestamp cách giờ máy <= 1/4 era (64 block x 1 s = 16 s);
# không thì ném lỗi TRƯỚC khi gửi — CLI lại báo "open submission outcome unknown". Testnet 27/11: RPC công khai đồng
# bộ dở, chậm ~2 800 block (~46 phút) -> mọi phiên đều "không rõ kết quả" dù không gì được gửi. Kiểm trước, rẻ hơn.
SPEND_FRESH_LIMIT_MS = 16_000
_TIMESTAMP_NOW_KEY = "0xf0c365c3cf59d671eb72da0e7a4113c49f1f0515f462cdcf84e0f1d6045dfcbb"   # Timestamp::Now
MIN_RPC_TIMEOUT_MS = 10_000
MAX_RPC_TIMEOUT_MS = 180_000
_RPC_DOWN_MARKERS = ("rpc unreachable", "could not connect to wss://", "could not connect to ws://")
UNKNOWN_HOLD_SEC = 6 * 3600        # không rõ kết quả (CLI bị ngắt): không mở kênh mới chừng này
# Gỡ SỚM khoản giữ "không rõ kết quả" khi CHAIN chứng minh không có giao dịch nào của ví được ghi: nonce ví (đọc lúc
# bắt đầu phiên) vẫn y nguyên sau chừng này giây. Giao dịch mortal hết hạn sau vài chục-vài trăm block (block 1 s);
# 15 phút dư nhiều lần. Testnet 27/11: "open submission outcome unknown" mà nonce không đổi -> 2 miner bị giữ 6h vô ích.
NONCE_RELEASE_SEC = 900
UNSUPPORTED_BACKOFF_SEC = 24 * 3600
# Kiểm miner SẴN SÀNG ngay trước phiên (POST <endpoint>/session/info-proof như SDK, không ký, không tốn FLOP): miner
# không trả lời / chưa ready / sai tài khoản / sai genesis / sai model thì bỏ qua lượt này, thử miner khác, kiểm lại
# sau chừng này — thay vì mất trọn một phiên ~13 phút (30/11: phiên hỏng chiếm cả lượt).
BALANCE_READS = 3                   # đọc số dư ví đầu lượt: số lần thử trước khi bỏ lượt
NOT_READY_NOW = "miner báo chưa ready"
NOT_READY_BACKOFF_SEC = 1800
READY_TIMEOUT_SEC = 8               # 31/12: 2 lần, mỗi lần 8 giây (trước 1 lần 20 giây)
# CLI/SDK cũ hơn runtime chain ("Unsupported runtime spec version"): lỗi PHÍA MÌNH, không phải miner -> nghỉ chung (không
# chặn từng miner), báo một lần mỗi image. Ngắn hơn UNSUPPORTED_BACKOFF_SEC: thường chỉ cần đổi image là chạy lại.
RUNTIME_OLD_BACKOFF_SEC = 3600
# Chain đặt ESCROW TỐI THIỂU cho mỗi phiên cao hơn FLOP_DIRECT_MAX_FLOP (Flop Labs 01/12: sắp có "a higher minimum
# session size"): mọi phiên bị từ chối trước khi mở kênh — không mất FLOP nhưng mất trọn ngày chi nếu không ai để ý.
# Tên lỗi runtime chưa công bố -> nhận theo nội dung; KHÔNG khớp OfferEscrowBelowMinimum (mức tối thiểu trong offer
# của MỘT miner — lỗi của miner đó, không phải của cả mạng). Nghỉ chung, không chặn miner, báo một lần mỗi mức escrow;
# KHÔNG tự nâng escrow (cần người duyệt FLOP_DIRECT_MAX_FLOP).
MIN_ESCROW_BACKOFF_SEC = 3600
_MIN_ESCROW_RE = re.compile(
    r"(?<!offer)(escrow|session)[ _]?(is )?(below|under|less than|too (small|low))[ _]?(the )?(network |protocol |session )?"
    r"min(imum)?|(?<!offer)escrowbelowminimum|sessionbelowminimum|belowminimumsession|minimum (session|escrow)"
    r"( size)? (is|of|=)|min_?session_?escrow")
_MIN_VALUE_RE = re.compile(r"min(?:imum)?[^0-9]{0,40}?([0-9][0-9_,]*(?:\.[0-9]+)?)")


def min_escrow_hint(msg: str):
    """Lỗi CLI có phải "escrow dưới mức tối thiểu của MẠNG" không -> (True, mức tối thiểu FLOP | None); không -> (False, None).
    Số trong lỗi có thể là planck (>= 1e12) -> đổi ra FLOP."""
    low = str(msg or "").lower()
    if "offerescrowbelowminimum" in low.replace(" ", "") or not _MIN_ESCROW_RE.search(low):
        return False, None
    m = _MIN_VALUE_RE.search(low)
    if not m:
        return True, None
    try:
        v = Decimal(m.group(1).replace("_", "").replace(",", ""))
    except InvalidOperation:
        return True, None
    if v >= 10 ** 12:
        v = v / Decimal(10) ** 18
    return True, (v if v > 0 else None)


# CẦU DAO TOÀN VÍ: N phiên LIỀN thất bại (lỗi / không rõ kết quả / kênh bị hoàn) trên >= 2 miner KHÁC NHAU = lỗi chung
# của mạng chứ không phải một miner (Flop Labs 02/12: sắp CẤM agent tự chọn miner trên testnet — mọi phiên --miner sẽ bị
# từ chối, mỗi lần mất ~0.01-0.03 FLOP phí, nghỉ theo từng miner vẫn cho 6 miner thử luân phiên cả ngày). Ngừng MỞ KÊNH
# chung, báo Telegram; đối soát / lấy lại escrow vẫn chạy. Hết giờ nghỉ thử MỘT phiên: lại lỗi thì nghỉ gấp đôi (trần
# 24h), thành công / PAID thì gỡ hẳn. Không đếm: miner chưa sẵn sàng, RPC, escrow tối thiểu, CLI cũ (đã có nghỉ chung riêng).
FAIL_BREAKER_DEFAULT = 4                 # FLOP_DIRECT_FAIL_BREAKER (0 = tắt)
FAIL_BREAKER_MIN_MINERS = 2
FAIL_BREAKER_HOLD_SEC = 6 * 3600
FAIL_BREAKER_HOLD_MAX_SEC = 24 * 3600


def fail_breaker_n() -> int:
    try:
        return max(0, int(_env("FLOP_DIRECT_FAIL_BREAKER") or FAIL_BREAKER_DEFAULT))
    except ValueError:
        return FAIL_BREAKER_DEFAULT


def breaker_fail(g: dict, miner, msg, now: int) -> None:
    """Đếm một phiên thất bại của ví (mọi miner) vào chuỗi lỗi liền."""
    fr = dict(g.get("fail_run") or {})
    fr["n"] = int(fr.get("n") or 0) + 1
    if miner:
        fr["miners"] = ([x for x in (fr.get("miners") or []) if x != _mkey(miner)] + [_mkey(miner)])[-8:]
    fr["last"] = str(msg or "")[:140]
    fr.setdefault("since", now)
    g["fail_run"] = fr


def breaker_ok(g: dict) -> None:
    """Phiên thành công / kênh PAID: gỡ chuỗi lỗi và cầu dao."""
    g.pop("fail_run", None)


def breaker_check(g: dict, now: int, alert=None, log=print) -> bool:
    """Chuỗi lỗi đủ dài trên đủ miner và CHƯA ngắt ở mức này -> ngắt: nghỉ chung, báo một lần. True = vừa ngắt."""
    n_max = fail_breaker_n()
    fr = g.get("fail_run") if isinstance(g.get("fail_run"), dict) else {}
    n = int(fr.get("n") or 0)
    if not n_max or n < n_max or len(set(fr.get("miners") or [])) < FAIL_BREAKER_MIN_MINERS \
            or n <= int(fr.get("tripped_n") or 0):
        return False
    trips = int(fr.get("trips") or 0)
    hold = min(FAIL_BREAKER_HOLD_MAX_SEC, FAIL_BREAKER_HOLD_SEC * 2 ** min(trips, 4))
    fr.update(tripped_n=n, trips=trips + 1)
    g["fail_run"] = fr
    g.update(wait_until=now + hold, wait_why="fail breaker")
    k = len(set(fr.get("miners") or []))
    log(f"[direct] ⛔ cầu dao: {n} phiên liền thất bại trên {k} miner — ngừng mở kênh {hold // 3600}h")
    if alert:
        alert(f"⛔ FLOP direct: {n} phiên LIỀN thất bại trên {k} miner khác nhau — có thể mạng đã đổi luật (vd. cấm tự chọn "
              f"miner) hoặc lỗi chung. Ngừng mở kênh {hold // 3600}h để khỏi mất phí; đối soát / lấy lại escrow vẫn chạy, "
              f"hết giờ thử lại 1 phiên. Lỗi cuối: {str(fr.get('last') or '')[:120]}")
    return True
PENDING_ALERT_SEC = 6 * 3600       # kênh chưa xong quá chừng này -> báo (có thể đang bị khoá)
PENDING_KEEP = 50
EMPTY_STREAK_MAX = 3               # phiên LIỀN trả escrow mà không có câu trả lời -> ngừng miner đó
EMPTY_HOLD_SEC = 6 * 3600
MAXDUR_MARGIN_SEC = 120            # CLI phải sống quá maxDuration của kênh chừng này: SDK chỉ gọi timeout (lấy lại
                                   # escrow của kênh Open hỏng) SAU openedAt + maxDuration — giết sớm hơn là khoá tiền. Biên = mở kênh (~10-20 s
                                   # tới finalized) + gửi timeout và chờ finalized (~20 s), dư gấp đôi.
IMPORT_RESERVE_SEC = 60            # thời gian chừa cho `keys import` (kể cả kéo image) trước phiên đầu của lượt
MISSING_DROP_SEC = 48 * 3600       # kênh explorer 404 quá chừng này (chain reset / indexer mất) -> bỏ theo dõi, báo
ORPHAN_WINDOW_SEC = 72 * 3600      # sau lần "không rõ kết quả" GẦN NHẤT: còn tìm kênh mồ côi chừng này; mỗi khoản giữ
                                   # escrow cũng sống chừng này kể từ lần ngắt của CHÍNH nó
# Kênh mồ côi chỉ được nhận cho ĐÚNG phiên bị ngắt: mở trong [giờ bắt đầu phiên - lệch, giờ bắt đầu + thời hạn phiên],
# cùng miner. Trước đây mọi kênh của ví mở sau lần ngắt đầu tiên đều là ứng viên; kênh đã ghi sổ rời danh sách `done`
# (50 mục) thì bị nhặt lại và GHI SỔ LẦN HAI (kiểm thử: 60 phiên sau một lần ngắt -> 10 kênh, 50 FLOP ghi trùng).
ORPHAN_MATCH_SKEW_SEC = 60         # lệch đồng hồ runner <-> giờ mở kênh trên chain
ORPHAN_LEGACY_SPAN_SEC = 1800      # khoản giữ dạng cũ [ts, mạng, escrow] (không có khoảng giờ): kênh mở trong chừng này
# Settle CƯỠNG BỨC (miner không đóng hợp tác; CLI in cooperative:false): kênh nằm ở SettlementPosted tới hết cửa sổ
# tranh chấp (computeChannel.disputeWindow = 604800 block, block 1 s) rồi phải có người gọi computeChannel.finalize
# thì miner mới được trả và kênh mới PAID — không ai gọi thì chi tiêu không được tính và escrow nằm khoá.
FINALIZE_AFTER_SEC = 7 * 86400 + 3600
# LẤY LẠI ESCROW khi CLI không tự khôi phục được (testnet 27/11: "cooperative settlement outcome unknown" và "on-chain
# recovery failed" -> 2 kênh 0.5 FLOP nằm khoá, chặn cả miner tốt nhất). flop_recover.mjs chạy trong image CLI, đọc kênh ở
# block ĐÃ CHỐT và chỉ gọi lệnh hoàn tiền của pallet: expireForceOpen (PendingAck quá ackDeadline = 600 block) hoặc
# timeout (Open quá openedAt + maxDuration = 600 block). Thử từ RECOVER_FIRST_SEC (hạn chót 600 block ~10 phút + biên
# block chốt), cách nhau RECOVER_RETRY_SEC: script chỉ gửi giao dịch khi chain cho phép ("wait" không tốn lượt thử),
# nên thử sớm không tốn phí. 01/12: trước đây thử từ phút 20 và cách 30 phút -> phiên hỏng giữ escrow 20-35+ phút dù chain
# cho lấy lại từ phút 10. RECOVER_AFTER_SEC giữ cho luật "chain không có kênh -> giao dịch mở chưa vào chain" (#335):
# đọc chain chậm không được làm bỏ nhầm kênh thật.
RECOVER_FIRST_SEC = 690
RECOVER_AFTER_SEC = 20 * 60
RECOVER_RETRY_SEC = 10 * 60
RECOVER_MAX_TRIES = 6
# Lấy lại escrow GIỮA lượt: trong lúc chờ phiên song song (lượt có thể dài ~48 phút), cứ MID_RECOVER_SEC lại thử timeout
# các kênh đang theo dõi đã quá hạn — trước đây chỉ thử ở đầu lượt nên một lượt dài giữ cọc kênh treo khác thêm gần
# 1 giờ (12/12, kênh m17 0xbc9d092d4e…). flop_recover.mjs chỉ gửi giao dịch khi chain báo kênh đã quá hạn.
MID_RECOVER_SEC = 240
MID_RECOVER_POLL_SEC = 15
RECOVER_RPC = {"testnet": "wss://testnet.flop.network", "devnet": "wss://rpc.devnet.flop.network"}
RECOVER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flop_recover.mjs")
RECOVER_ENV = ("FLOP_RECOVER_SECRET", "FLOP_RECOVER_RPC", "FLOP_RECOVER_CHANNELS", "FLOP_RECOVER_ADDR",
               "FLOP_RECOVER_RPC_TIMEOUT_MS", "FLOP_RECOVER_DRY", "FLOP_RECOVER_TIP_ATOMS", "FLOP_RECOVER_MAX_FEE_ATOMS")
# CHỐT LƯỢT ĐÃ XONG (19/12): kênh nhiều lượt hỏng giữa chừng (miner quá hạn ở lượt 3...) bị SDK bỏ dở -> các lượt đã xác
# minh không được trả, không tính voucher, cọc chờ hoàn. flop_settle.mjs gửi force_settle bằng biên nhận SDK đã lưu trong
# journal cho đúng các lượt đó (đọc journal TRONG container, biên nhận không ra log); luồng finalize sẵn có lo phần còn lại.
SETTLE_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flop_settle.mjs")
SETTLE_ENV = ("FLOP_SETTLE_SECRET", "FLOP_SETTLE_RPC", "FLOP_SETTLE_DIR", "FLOP_SETTLE_CHANNELS", "FLOP_SETTLE_ADDR",
              "FLOP_SETTLE_MIN_TURNS", "FLOP_SETTLE_RPC_TIMEOUT_MS", "FLOP_SETTLE_DRY")
# EXPLORER SẬP (testnet 29-30/11: FLOPScan 503 "Era-T reader unavailable" hơn 20 giờ): kênh mồ côi không tìm được và
# kênh lỗi đã biết id cũng không được lấy lại escrow (bước đối soát đọc explorer trước) -> 7 kênh × 0.5 FLOP nằm khoá ở
# PendingAck quá hạn, ví cạn. flop_chainscan.mjs đọc THẲNG chain (không seed): các kênh ví đã mở trong KHUNG GIỜ của
# từng phiên bị ngắt, theo giao dịch của ví (nonce). Chỉ quét các khung (quét cả 72 giờ từ runner GitHub quá 300 s và
# chạm giới hạn tần suất RPC). Chạy tối đa mỗi CHAIN_SCAN_SEC, chỉ khi explorer lỗi và còn khoản giữ mồ côi.
CHAIN_SCAN_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flop_chainscan.mjs")
CHAIN_SCAN_ENV = ("FLOP_SCAN_RPC", "FLOP_SCAN_ADDR", "FLOP_SCAN_WINDOWS", "FLOP_SCAN_MAX_TX", "FLOP_SCAN_RPC_TIMEOUT_MS")
CHAIN_SCAN_MAX_WINDOWS = 12        # khung giờ (phiên bị ngắt) mỗi lần quét chain, mới nhất trước
CHAIN_SCAN_SEC = 1800
ORPHAN_CHAIN_AFTER_SEC = 300           # khoản giữ (lúc CLI bị ngắt, đã quá hạn chót ack) quá chừng này mà explorer
                                       # (đang chạy) vẫn không có kênh -> đọc chain
CHAIN_SCAN_MAX_TX = 60
FINALIZE_RETRY_SEC = 86400
# Cửa sổ tranh chấp tính theo BLOCK (604800): block 1 s -> 7 ngày, nhưng testnet 12/12 chạy ~2-2.4 s/block -> tới
# ~14-17 ngày. Trước đây chỉ thử 3 lần (ngày 7, 8, 9) -> hết lượt thử trước khi cửa sổ đóng, kênh nằm khoá mãi.
FINALIZE_MAX_TRIES = 12
FINALIZE_PAID_ALERT_DAYS = 3        # đã finalize mà explorer chưa ghi PAID sau chừng này ngày -> báo một lần
LOST_SWEEP_SEC = 1800              # quét kênh MẤT DẤU (đứng tên ví, mở sau phiên cuối state biết) tối đa mỗi chừng này
DONE_KEEP = 50                     # id (rút gọn) các kênh đã xử lý xong — để tìm kênh mồ côi không thêm lại
DEFAULT_MAX_PER_RUN = 4            # phiên tối đa mỗi lượt (còn bị ngân sách thời gian của lượt chặn)
DEFAULT_MAX_PENDING = 20           # kênh CLI báo đã settle nhưng explorer chưa ghi nhận — quá chừng này thì dừng
DEFAULT_FEE_PER_SESSION = Decimal("1")  # phí dự kiến MỖI phiên (mở kênh + có thể timeout) trừ TRƯỚC khi chia số dư, để sau khi
                                        # trả phí ví vẫn còn đủ FLOP_DIRECT_FEE_RESERVE (12/12: phí chain 51-100x, mỗi giao
                                        # dịch ~0.3-0.6 FLOP -> ví tụt từ 5 xuống 2.8). FLOP_DIRECT_FEE_PER_SESSION
DEFAULT_FEE_RESERVE = Decimal("0.5")  # FLOP chừa lại cho phí giao dịch mở/settle kênh (FLOP_DIRECT_FEE_RESERVE)
SECRET_ENV = "FLOP_DIRECT_IMPORT_SECRET"
PASSWORD_ENV = "FLOP_DIRECT_KEYSTORE_PASSWORD"
_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
_CHANNEL_RE = re.compile(r"^0x[0-9a-fA-F]{64}$")


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


# TĂNG TỐC (01/01, chủ ví): dồn gần cả ví vào MỘT phiên một lượt ở miner trả nhanh rồi xin faucet, vì faucet cấp lại 2 x số đã trả miner
# (trần 10.000 FLOP mỗi 24 giờ). Một công tắc đè các mức dưới đây; tắt là mọi mức về như workflow đặt.
BOOST_ENV = {"FLOP_DIRECT_MAX_FLOP": "2000", "FLOP_DIRECT_MAX_PER_RUN": "1", "FLOP_DIRECT_PARALLEL": "1", "FLOP_DIRECT_SESSIONS_PER_MINER": "1",
             "FLOP_DIRECT_MT_TURNS": "1", "FLOP_DIRECT_MT_MIN_TURNS": "1", "FLOP_DIRECT_MIN_SESSION_TURNS": "1", "FLOP_DIRECT_MT_TURNS_MAX": "0",
             "FLOP_DIRECT_MT_MIN_SEC": "0", "FLOP_DIRECT_LONG_PROMPT_BYTES": "20000"}


BOOST_RATE_MIN_FLOP = 10               # tăng tốc: chấm miner theo kênh cọc từ mức này


def deposits_from(rows, flop) -> list:
    """Các kênh explorer có cọc >= `flop`. 01/01: bốn máy r2d2 trả tốt kênh nhỏ (PAID 40/50) nhưng hoàn 83/110 kênh từ 10 FLOP."""
    out = []
    for r in rows or []:
        try:
            if int(r.get("escrow")) >= flop * 10 ** 18:
                out.append(r)
        except (AttributeError, TypeError, ValueError):
            continue
    return out


HISTORY_MATURE = 60                # đủ kênh đã mở quá 1 giờ để chấm nấc trên 50 kênh đã quyết định


def history_enough(rows, now: float, low=0) -> bool:
    """Đã đọc đủ lịch sử của một miner chưa. `low`: chỉ đếm kênh cọc từ mức này, đúng cỡ sẽ dùng để chấm. 02/01 13:56Z: đếm mọi cỡ thì dừng ở
    trang 1, 5G6A3jc7 còn 18 kênh từ 10 FLOP nên bị loại "ít mẫu"; đọc thêm một trang là 41/50 được trả."""
    return sum(1 for x in (deposits_from(rows, low) if low else rows) if now - (_ts_sec(x.get("openedAt")) or now) >= 3600) >= HISTORY_MATURE


def boost_on() -> bool:
    """FLOP_DIRECT_BOOST (mặc định tắt): xem BOOST_ENV."""
    return _env("FLOP_DIRECT_BOOST").lower() in ("on", "1", "true", "yes")


def apply_boost() -> bool:
    """Gọi một lần đầu lượt chạy, trước khi soạn đề và đọc cấu hình. Nhóm mở phiên đổi sang FLOP_DIRECT_BOOST_MINERS (trống = giữ nhóm cũ)."""
    if not boost_on():
        return False
    os.environ.update(BOOST_ENV)
    if _env("FLOP_DIRECT_BOOST_MINERS"):
        os.environ["FLOP_DIRECT_LONG_MINERS"] = _env("FLOP_DIRECT_BOOST_MINERS")
    return True


def _num(name: str, default: float) -> float:
    """Số từ biến môi trường; rác hoặc không hữu hạn ('nan', 'inf') -> mặc định (nan từng tắt trần ngày)."""
    try:
        v = float(_env(name) or default)
    except ValueError:
        return float(default)
    return v if math.isfinite(v) else float(default)


def enabled() -> bool:
    return _env("FLOP_DIRECT_ENABLED").lower() in ("1", "true", "on", "yes")


def _miner_entry(miner: str, endpoint: str, model: str, model_hash: str, where: str, errs: list):
    """Một miner đã kiểm; None (kèm lỗi trong `errs`) nếu sai."""
    bad = len(errs)
    if fg.account_pubkey(miner) is None:
        errs.append(f"{where}: miner không phải địa chỉ SS58 hợp lệ")
    if not re.match(r"^https://[^\s/]+", endpoint or ""):
        errs.append(f"{where}: endpoint phải là https://")
    if not model:
        errs.append(f"{where}: thiếu model (FLOP_DIRECT_MODEL hoặc cột thứ 3)")
    elif not _MODEL_RE.match(model):
        errs.append(f"{where}: model có ký tự lạ")
    mh = (model_hash or "").lower()
    if mh and not _HASH_RE.match(mh):
        errs.append(f"{where}: model hash phải là 0x + 64 ký tự hex")
    if len(errs) > bad:
        return None
    return {"miner": miner, "endpoint": endpoint, "model": model, "model_hash": mh or None}


def miners_config(errs: list) -> list:
    """Danh sách miner. FLOP_DIRECT_MINERS: mỗi mục (ngăn bởi xuống dòng, ';' hoặc ',') là
    `<SS58> <https endpoint> [model slug] [0x model hash]` (ngăn bởi khoảng trắng); thiếu model/hash thì lấy
    FLOP_DIRECT_MODEL / FLOP_DIRECT_MODEL_HASH. Không đặt -> một miner từ FLOP_DIRECT_MINER + FLOP_DIRECT_ENDPOINT.
    Trùng miner (cùng khoá công khai, kể cả khác prefix SS58) -> giữ mục đầu."""
    model_d, hash_d = _env("FLOP_DIRECT_MODEL"), _env("FLOP_DIRECT_MODEL_HASH")
    raw = _env("FLOP_DIRECT_MINERS")
    if raw and _env("FLOP_DIRECT_MINERS_MORE"):             # phần nối tiếp: một biểu thức của GitHub tối đa 21.000 ký tự
        raw += ";" + _env("FLOP_DIRECT_MINERS_MORE")
    out = []
    if raw:
        for i, part in enumerate(p for p in re.split(r"[;,\n]+", raw) if p.strip()):
            f = part.split()
            if len(f) < 2:
                errs.append(f"FLOP_DIRECT_MINERS mục {i + 1}: cần `<SS58> <https endpoint> [model] [0xhash]`")
                continue
            m = _miner_entry(f[0], f[1], f[2] if len(f) > 2 else model_d, f[3] if len(f) > 3 else hash_d,
                             f"FLOP_DIRECT_MINERS mục {i + 1}", errs)
            if m:
                out.append(m)
    else:
        miner, endpoint = _env("FLOP_DIRECT_MINER"), _env("FLOP_DIRECT_ENDPOINT")
        if not miner:
            errs.append("thiếu FLOP_DIRECT_MINER (địa chỉ SS58 của miner) hoặc FLOP_DIRECT_MINERS")
        if not endpoint:
            errs.append("thiếu FLOP_DIRECT_ENDPOINT (HTTPS endpoint phiên của miner)")
        if miner and endpoint:
            m = _miner_entry(miner, endpoint, model_d, hash_d, "FLOP_DIRECT_MINER", errs)
            if m:
                out.append(m)
    # Miner agent tự tìm (agent_cron đặt FLOP_DIRECT_MINERS_EXTRA): sau danh sách cấu hình, trùng thì giữ mục cấu hình.
    for i, part in enumerate(p for p in re.split(r"[;,\n]+", _env("FLOP_DIRECT_MINERS_EXTRA")) if p.strip()):
        f = part.split()
        if len(f) >= 2:
            m = _miner_entry(f[0], f[1], f[2] if len(f) > 2 else model_d, f[3] if len(f) > 3 else hash_d,
                             f"FLOP_DIRECT_MINERS_EXTRA mục {i + 1}", [])
            if m:
                out.append(m)
    uniq = []
    for m in out:
        if not any(fg.same_account(m["miner"], u["miner"]) for u in uniq):
            uniq.append(m)
    return uniq


# TỰ TÌM MINER (19/12): catalog gateway liệt kê ~470 ví miner qwen3-14b nhưng KHÔNG có endpoint (explorer cũng không),
# trong khi agent chỉ biết ~65 endpoint ghi sẵn. Nhà vận hành đặt tên máy theo số (m98.mn.brilliantnodes.com,
# s3.k45tv9j2.flop.surf.computer, antju7.5-am.fr, m01-flop.quantnode.xyz ...): dò các số lân cận của endpoint đã biết
# bằng info-proof (POST công khai, không ký, như SDK làm trước khi mở kênh) -> địa chỉ miner + model + ready. Chỉ giữ
# miner đúng model và sẵn sàng; catalog gateway lọc sau trong run_step (có nhớ 24h); miner mới vẫn phải qua bộ lọc nấc.
DISCOVER_EVERY_SEC = 6 * 3600
DISCOVER_EXTRA = 12            # dò tới (số lớn nhất đã biết + chừng này)
DISCOVER_MAX_PER_TEMPLATE = 160
DISCOVER_MAX_PROBES = 900
DISCOVER_PARALLEL = 48
DISCOVER_TIMEOUT_SEC = 4.0
_DISCOVER_SKIP_HOST = re.compile(r"(^|\.)(sslip\.io|nip\.io|ts\.net)$|^\d+-\d+-\d+-\d+\.")


def discover_on() -> bool:
    return _env("FLOP_DIRECT_DISCOVER").lower() not in ("off", "0", "false", "no")


def discover_model() -> str:
    return (_env("FLOP_DIRECT_DISCOVER_MODEL") or "qwen/qwen3-14b").strip().lower()


def sibling_endpoints(endpoints) -> list:
    """Endpoint lân cận theo số trong NHÃN ĐẦU của tên máy (m98 -> m0..m110, giữ số chữ số 0 đứng trước, cổng, đuôi).
    Bỏ tên máy kiểu IP (sslip.io ...) và ts.net. Không gồm endpoint đã biết."""
    known = {str(e).rstrip("/").lower() for e in endpoints or ()}
    tpl = {}
    for e in endpoints or ():
        mm = re.match(r"^https://([^/:\s]+)(:\d+)?/?$", str(e).strip())
        if not mm:
            continue
        host, port = mm.group(1).lower(), mm.group(2) or ""
        if _DISCOVER_SKIP_HOST.search(host):
            continue
        first, _, rest = host.partition(".")
        nums = list(re.finditer(r"\d+", first))
        if not nums or not rest:
            continue
        n = nums[-1]
        pre, digits, suf = first[:n.start()], n.group(0), first[n.end():]
        width = len(digits) if digits.startswith("0") and len(digits) > 1 else 0
        key = (pre, width, suf, rest, port)
        tpl[key] = max(tpl.get(key, 0), int(digits))
    out = []
    for (pre, width, suf, rest, port), hi in sorted(tpl.items()):
        top = min(hi + DISCOVER_EXTRA, DISCOVER_MAX_PER_TEMPLATE - 1)
        for i in range(0, top + 1):
            num = str(i).zfill(width) if width else str(i)
            url = f"https://{pre}{num}{suf}.{rest}{port}"
            if url.lower() not in known:
                out.append(url)
    return out[:DISCOVER_MAX_PROBES]


# DANH BẠ CÔNG KHAI (25/12): cộng đồng gom endpoint miner tự đăng (~1 050 miner), gồm cả tên miền sslip.io mà phần dò lân cận bỏ qua.
# Chỉ lấy ENDPOINT từ đó: địa chỉ ví, model, trạng thái vẫn đọc từ info-proof của chính máy đó, rồi qua mọi bộ lọc như miner tự dò.
DIRECTORY_PAGE = 500
DIRECTORY_MAX_ROWS = 3000
DIRECTORY_MAX_NEW = 150
DIRECTORY_MIN_SUCCESS = 80.0        # % kênh thành công 6 giờ qua theo danh bạ
DIRECTORY_MIN_SETTLED = 10          # ... trên ít nhất chừng này kênh
_PUBLIC_ENDPOINT_RE = re.compile(r"^https://(?=[^/:]*[a-z])[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)+(?::\d{2,5})?$")


def directory_url() -> str:
    """FLOP_DIRECT_DIRECTORY_URL: gốc https của danh bạ miner ('' / off = không đọc)."""
    v = _env("FLOP_DIRECT_DIRECTORY_URL").rstrip("/").lower()
    return v if _PUBLIC_ENDPOINT_RE.match(v) else ""


def public_endpoint(url) -> str:
    """Endpoint https có tên miền công khai, không đường dẫn / tham số; '' nếu khác (dữ liệu của người ngoài, còn đi vào danh sách
    ngăn bằng ';' và dấu cách)."""
    u = url.strip().rstrip("/").lower() if isinstance(url, str) else ""
    host = u[8:].split(":")[0]
    bad = host.endswith((".local", ".localhost", ".internal", ".lan", ".home.arpa"))
    return "" if bad or len(u) > 200 or not _PUBLIC_ENDPOINT_RE.match(u) else u


def directory_endpoints(rows, model: str, max_flop=None) -> list:
    """Endpoint đáng dò trong danh bạ: đang sẵn sàng, đúng model, cọc đòi trong trần, tỉ lệ thành công 6 giờ đủ cao. Tốt trước."""
    out = {}
    for r in rows if isinstance(rows, list) else []:
        if not isinstance(r, dict) or r.get("ready") is not True or str(r.get("model") or "").strip().lower() != model:
            continue
        url = public_endpoint(r.get("endpoint"))
        try:
            ask, ok, n = float(r.get("minEscrowFlop")), float(r.get("successRate6h")), int(float(r.get("settled6h")))
        except (TypeError, ValueError, OverflowError):
            continue
        if not url or not math.isfinite(ask) or (max_flop is not None and ask > float(max_flop)):
            continue
        if ok >= DIRECTORY_MIN_SUCCESS and n >= DIRECTORY_MIN_SETTLED:
            out[url] = max(ok, out.get(url, 0))
    return sorted(out, key=lambda u: (-out[u], u))[:DIRECTORY_MAX_NEW]


def info_proof(endpoint: str, timeout: float = DISCOVER_TIMEOUT_SEC):
    """dict info-proof của endpoint (POST /session/info-proof, không theo redirect) hoặc None."""
    import urllib.request

    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None
    body = json.dumps({"challenge": secrets.token_hex(32)}).encode()
    req = urllib.request.Request(f"{endpoint}/session/info-proof", data=body, method="POST",
                                 headers={"content-type": "application/json", "user-agent": "flop-direct"})
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=timeout) as r:
            if r.status != 200:
                return None
            d = json.loads(r.read(64 * 1024).decode("utf-8", "replace"))
    except Exception:
        return None
    return d if isinstance(d, dict) else None


def discover_miners(known: list, catalog_addrs, *, model: str, genesis: str = "", probe=None,
                    budget_sec: float = 120.0, clock=time.monotonic, require_catalog: bool = False,
                    extra_urls=()) -> tuple:
    """(miner mới [{miner, endpoint, model}], thống kê). `known` = danh sách miner đã cấu hình; `catalog_addrs` = ví có
    giá cho `model` trong catalog gateway (None = không lọc theo catalog). `extra_urls` = endpoint từ danh bạ, dò trước."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    probe = probe or info_proof
    have = {str(m.get("endpoint") or "").rstrip("/").lower() for m in known}
    urls = [u for u in extra_urls if u not in have]
    urls = list(dict.fromkeys(urls + sibling_endpoints([m.get("endpoint") for m in known if m.get("endpoint")])))
    stats = {"probed": 0, "answered": 0, "ready": 0, "model": 0, "catalog": 0, "new": 0}
    found, t0 = [], clock()
    with ThreadPoolExecutor(max_workers=DISCOVER_PARALLEL) as ex:
        futs = {ex.submit(probe, u): u for u in urls}
        for f in as_completed(futs):
            stats["probed"] += 1
            if clock() - t0 > budget_sec:
                for x in futs:
                    x.cancel()
                break
            try:
                d = f.result()
            except Exception:
                d = None
            if not isinstance(d, dict):
                continue
            stats["answered"] += 1
            if d.get("ready") is not True:
                continue
            stats["ready"] += 1
            if genesis and str(d.get("genesis_hash") or "").lower().removeprefix("0x") != genesis.lower().removeprefix("0x"):
                continue
            mi = d.get("model_identity") if isinstance(d.get("model_identity"), dict) else {}
            got = str(mi.get("registry_model") or "").strip().lower()
            if got != model:
                continue
            stats["model"] += 1
            try:
                pk = bytes.fromhex(str(d.get("account_id") or "").lower().removeprefix("0x"))
                addr = fg.ss58_encode(pk)
            except Exception:
                continue
            in_cat = catalog_addrs is None or any(fg.same_account(addr, x) for x in catalog_addrs)
            if in_cat:
                stats["catalog"] += 1
            elif require_catalog:
                # Catalog là ảnh chụp ~2 phút (giá hết hạn nhanh): một lần vắng không có nghĩa miner bị loại — mặc định
                # vẫn giữ, run_step chỉ bỏ miner vắng catalog suốt CATALOG_SEEN_SEC (19/12: 111 miner đúng model, 31 có
                # mặt trong một lần đọc).
                continue
            if any(fg.same_account(addr, m["miner"]) for m in known) or any(fg.same_account(addr, x["miner"]) for x in found):
                continue
            found.append({"miner": addr, "endpoint": futs[f].rstrip("/"), "model": model})
    stats["new"] = len(found)
    return found, stats


def config() -> tuple:
    """(cấu hình, [lỗi]). Thiếu/sai bất kỳ trường bắt buộc nào -> có lỗi, không mở kênh."""
    errs = []
    miners = miners_config(errs)
    raw = _env("FLOP_DIRECT_MAX_FLOP")
    max_flop = None                   # None = tự lấy theo offer (escrow = minEscrow)
    if raw:
        try:
            max_flop = Decimal(raw)
            if not (max_flop > 0) or max_flop > HARD_MAX_FLOP or max_flop.as_tuple().exponent < -18:
                raise InvalidOperation
        except (InvalidOperation, ValueError):
            errs.append(f"FLOP_DIRECT_MAX_FLOP phải là số dương <= {HARD_MAX_FLOP} (nhận {raw!r})")
            max_flop = None
    if max_flop is not None and _env("FLOP_DIRECT_ESCROW_ALL").lower() in ("on", "1", "true", "yes"):
        # Dồn / chia số dư: trần mỗi phiên là FLOP_DIRECT_SPLIT_CAP (mặc định trần cứng), thay FLOP_DIRECT_MAX_FLOP —
        # cả khi một phiên/lượt (14/12: một phiên = số dư - chừa 5 - phí mở + phí lấy lại cọc, tối đa 400).
        try:
            sc = Decimal(_env("FLOP_DIRECT_SPLIT_CAP") or HARD_MAX_FLOP)
            max_flop = min(HARD_MAX_FLOP, sc) if sc > 0 else max_flop
        except (InvalidOperation, ValueError):
            errs.append("FLOP_DIRECT_SPLIT_CAP phải là số dương")
    raw_cap = _env("FLOP_DIRECT_ESCROW_CAP")
    try:
        escrow_cap = Decimal(raw_cap) if raw_cap else DEFAULT_ESCROW_CAP
        if not (escrow_cap > 0):
            raise InvalidOperation
        escrow_cap = min(escrow_cap, HARD_MAX_FLOP)
    except (InvalidOperation, ValueError):
        errs.append(f"FLOP_DIRECT_ESCROW_CAP phải là số dương (nhận {raw_cap!r})")
        escrow_cap = DEFAULT_ESCROW_CAP
    if _env("FLOP_DIRECT_IMAGE") and not _env("FLOP_DIRECT_CLI") and image_problem(_env("FLOP_DIRECT_IMAGE")):
        errs.append(image_problem(_env("FLOP_DIRECT_IMAGE")))
    raw_net = _env("FLOP_DIRECT_DOCKER_NETWORK").lower()
    if raw_net and raw_net not in DOCKER_NETWORKS:
        errs.append(f"FLOP_DIRECT_DOCKER_NETWORK phải là {' | '.join(DOCKER_NETWORKS)} (nhận {raw_net!r})")
    via = (_env("FLOP_DIRECT_VIA") or "offer").lower()
    if via not in ("offer", "auto", "force"):
        errs.append("FLOP_DIRECT_VIA phải là offer | auto | force")
    elif via in ("auto", "force") and _env("FLOP_DIRECT_ALLOW_FORCE").lower() not in ("1", "true", "on", "yes"):
        # auto rơi về force khi không có offer: cùng rủi ro khoá ẩn on-chain.
        errs.append(f"FLOP_DIRECT_VIA={via} có thể mở kênh cưỡng bức (khoá FLOP tới hạn nếu miner không "
                    "xác nhận) — cần FLOP_DIRECT_ALLOW_FORCE=on")
    raw_md = _env("FLOP_DIRECT_MAX_DURATION_SEC")
    max_duration = None
    if raw_md:
        try:
            max_duration = int(raw_md)
            if max_duration < MIN_MAX_DURATION_SEC:
                raise ValueError
        except ValueError:
            errs.append(f"FLOP_DIRECT_MAX_DURATION_SEC phải là số nguyên >= {MIN_MAX_DURATION_SEC} (nhận {raw_md!r})")
            max_duration = None
    if max_duration is None and via in ("auto", "force"):        # auto rơi về force khi không có offer
        max_duration = DEFAULT_FORCE_MAX_DURATION_SEC
    try:
        max_tokens = int(_env("FLOP_DIRECT_MAX_TOKENS") or 1024)
        if max_tokens <= 0:
            raise ValueError
    except ValueError:
        errs.append("FLOP_DIRECT_MAX_TOKENS phải là số nguyên dương")
        max_tokens = 1024
    try:
        price = Decimal(_env("FLOP_DIRECT_PRICE_PER_GN")) if _env("FLOP_DIRECT_PRICE_PER_GN") else None
        if price is not None and not (price > 0):
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        errs.append("FLOP_DIRECT_PRICE_PER_GN phải là số dương (FLOP mỗi GFLOP)")
        price = None
    try:
        raw_fee = _env("FLOP_DIRECT_FEE_RESERVE")
        fee_reserve = Decimal(raw_fee) if raw_fee else DEFAULT_FEE_RESERVE
        if not fee_reserve.is_finite() or fee_reserve < 0:
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        errs.append("FLOP_DIRECT_FEE_RESERVE phải là số >= 0 (FLOP)")
        fee_reserve = DEFAULT_FEE_RESERVE
    try:
        raw_fs = _env("FLOP_DIRECT_FEE_PER_SESSION")
        fee_session = Decimal(raw_fs) if raw_fs else DEFAULT_FEE_PER_SESSION
        if not fee_session.is_finite() or fee_session < 0:
            raise InvalidOperation
        fee_session = min(fee_session, Decimal(20))
    except (InvalidOperation, ValueError):
        errs.append("FLOP_DIRECT_FEE_PER_SESSION phải là số >= 0 (FLOP)")
        fee_session = DEFAULT_FEE_PER_SESSION
    fee_session += open_priority_flop()
    try:
        raw_om = _env("FLOP_DIRECT_OVERPAY_MIN_FLOP")
        overpay_min = Decimal(raw_om) if raw_om else DEFAULT_OVERPAY_MIN
        if not overpay_min.is_finite() or overpay_min < 0:
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        errs.append("FLOP_DIRECT_OVERPAY_MIN_FLOP phải là số >= 0 (FLOP)")
        overpay_min = DEFAULT_OVERPAY_MIN
    cfg = {"miners": miners, "price": price, "fee_reserve": fee_reserve, "fee_session": fee_session,
           "max_overpay": max(0.0, _num("FLOP_DIRECT_MAX_OVERPAY", DEFAULT_MAX_OVERPAY)), "overpay_min": overpay_min,
           "settle_target": max(30, int(_num("FLOP_DIRECT_SETTLE_TARGET_SEC", DEFAULT_SETTLE_TARGET_SEC))),
           "margin": max(0.0, min(200.0, _num("FLOP_DIRECT_MARGIN_PCT", DEFAULT_MARGIN_PCT))) / 100,
           "default_cap": max(0.1, _num("FLOP_DIRECT_DEFAULT_CAP_GFS", DEFAULT_CAP_GFS)),
           "max_flop": format(max_flop, "f") if max_flop is not None else None,
           "escrow_cap": escrow_cap,
           "max_tokens": max_tokens, "via": via, "max_duration": max_duration,
           "per_run": max(1, int(_num("FLOP_DIRECT_MAX_PER_RUN", DEFAULT_MAX_PER_RUN))),
           "max_pending": max(1, int(_num("FLOP_DIRECT_MAX_PENDING", DEFAULT_MAX_PENDING))),
           "per_day": _num("FLOP_DIRECT_MAX_PER_DAY", DEFAULT_MAX_PER_DAY),
           "pace": _env("FLOP_DIRECT_PACE").lower() not in ("off", "0", "false", "no"),
           # Dồn số dư: escrow = min(FLOP_DIRECT_MAX_FLOP, số dư - FLOP_DIRECT_FEE_RESERVE, phần trần ngày còn lại),
           # không dưới minEscrow của offer. MAX_FLOP thành TRẦN thay vì số cố định.
           "escrow_all": _env("FLOP_DIRECT_ESCROW_ALL").lower() in ("on", "1", "true", "yes"),
           "split": escrow_split(),
           "pace_window": max(1.0, min(24.0, _num("FLOP_DIRECT_PACE_WINDOW_H", DEFAULT_PACE_WINDOW_H))),
           "pace_jitter": max(0.0, min(50.0, _num("FLOP_DIRECT_PACE_JITTER_PCT", DEFAULT_PACE_JITTER_PCT))) / 100,
           "timeout": max(60, int(_num("FLOP_DIRECT_TIMEOUT_SEC", DEFAULT_TIMEOUT_SEC))),
           "parallel": parallel_sessions()}
    return cfg, errs


def _flop(raw) -> Decimal:
    """Số raw (10^18 = 1 FLOP, chuỗi số nguyên) -> Decimal FLOP chính xác; None nếu rác hoặc âm. 0 hợp lệ
    (offer minEscrow = 0: miner nhận mọi mức escrow — SDK chỉ đòi minEscrow <= maxFlop)."""
    try:
        v = int(str(raw))
    except (TypeError, ValueError):
        return None
    return (Decimal(v) / Decimal(10) ** 18) if v >= 0 else None


def _flop_str(d: Decimal) -> str:
    """Decimal -> chuỗi thập phân CLI nhận (không số mũ, tối đa 18 chữ số lẻ)."""
    s = format(d.quantize(Decimal(1).scaleb(-18)), "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


ESCROW_ALL_STEP = Decimal("0.001")


SPLIT_ROUND_SEC = 3600             # vòng chia số dư còn hiệu lực chừng này (phiên treo tới hạn kênh ~25 phút)


BIG_ESCROW_MIN = Decimal("2")      # ngưỡng "cọc lớn" tối thiểu khi chấm tỉ lệ PAID theo cỡ phiên
HIGH_PAID_RATE = 0.75              # nhóm ưu tiên số 1: PAID >= 75% kênh cọc lớn (mọi agent)


def standby_miners() -> tuple:
    """FLOP_DIRECT_STANDBY_MINERS: miner nhóm tăng tốc được chuẩn bị sẵn phiên trong lúc còn kín chỗ (địa chỉ hoặc 8+ ký tự đầu). Trống = tắt."""
    return tuple(x for x in re.split(r"[\s,;|]+", _env("FLOP_DIRECT_STANDBY_MINERS")) if len(x) >= 8)


def long_miners() -> tuple:
    """FLOP_DIRECT_LONG_MINERS: nhóm riêng các miner chạy được nhiều lượt (địa chỉ hoặc 8+ ký tự đầu), đứng TRƯỚC mọi bậc của
    FLOP_DIRECT_PREFER_MINERS. Chỉ là thứ tự thử: miner không đạt nấc PAID / đang nghỉ vẫn bị bỏ qua. Trống = không có nhóm."""
    return tuple(x for x in re.split(r"[\s,;|]+", _env("FLOP_DIRECT_LONG_MINERS")) if len(x) >= 8)


def long_first_sec() -> int:
    """FLOP_DIRECT_LONG_FIRST_SEC: chỉ mở phiên với nhóm nhiều lượt trong chừng này giây; hết mà nhóm chưa mở được phiên nào thì mới
    dùng miner nhóm khác. 0 (mặc định) = nhóm chỉ đứng trước như cũ, không chờ."""
    return _int_env("FLOP_DIRECT_LONG_FIRST_SEC", 0, 0, 6 * 3600)


def long_min_paid() -> float:
    """FLOP_DIRECT_LONG_MIN_PAID (%): tỉ lệ PAID tối thiểu riêng của nhóm nhiều lượt, kẹp 60..80; 0 hoặc 80 = như miner khác."""
    n = _int_env("FLOP_DIRECT_LONG_MIN_PAID", 0, 0, 80)
    return max(60, n) / 100 if 0 < n < 80 else 0


def long_group_only() -> bool:
    """FLOP_DIRECT_LONG_ONLY=on: chỉ mở phiên với nhóm nhiều lượt, không hết hạn chờ (27/12, chủ ví: tạm ngưng miner khác)."""
    return _env("FLOP_DIRECT_LONG_ONLY").lower() == "on" and bool(long_first_sec() and long_miners())


def first_tiers() -> list:
    """Các bậc đi trước trong chế độ xếp hạng ổn định: nhóm nhiều lượt (nếu có) rồi bậc đầu của FLOP_DIRECT_PREFER_MINERS."""
    return prefer_tiers()[:2 if long_miners() else 1]


def prefer_tiers() -> list:
    """FLOP_DIRECT_PREFER_MINERS theo BẬC, ngăn bằng "|": bậc trước được thử hết (trừ miner hỏng/đang nghỉ) rồi mới tới
    bậc sau. Trong một bậc: địa chỉ (hoặc 8+ ký tự đầu) ngăn bằng dấu phẩy / khoảng trắng, xếp theo sức khoẻ."""
    out = [long_miners()] if long_miners() else []
    for part in _env("FLOP_DIRECT_PREFER_MINERS").split("|"):
        t = tuple(x for x in re.split(r"[\s,;]+", part) if len(x) >= 8)
        if t:
            out.append(t)
    return out


def prefer_miners() -> tuple:
    """Mọi miner ưu tiên (gộp các bậc): được thử TRƯỚC mọi nhóm khác (kể cả nhóm cọc lớn + PAID cao và miner vừa PAID
    với ví), trừ miner đang hỏng/đang nghỉ."""
    return tuple(x for t in prefer_tiers() for x in t)


def _is_preferred(miner: str, prefer) -> bool:
    return any(str(miner).startswith(p) for p in prefer)


def prefer_tier(miner: str, tiers) -> int:
    """Chỉ số bậc ưu tiên của miner (0 = bậc đầu); -1 = không ưu tiên."""
    for i, t in enumerate(tiers):
        if _is_preferred(miner, t):
            return i
    return -1


LOW_CEILING_WAIT_SEC = 6 * 3600


def min_miner_fee_ceiling() -> float:
    """FLOP_DIRECT_MIN_MINER_FEE_CEILING: chỉ mở phiên với miner có trần phí LỚN HƠN mức này (mặc định 50 = trần mặc
    định của miner; 0 = không lọc). Miner báo "exceeds offer ceiling Nx" với N <= mức này bị bỏ 6 giờ."""
    try:
        return max(0.0, float(_env("FLOP_DIRECT_MIN_MINER_FEE_CEILING") or 50))
    except ValueError:
        return 50.0


# CANH CHỖ TRỐNG trong lượt (FLOP_DIRECT_SLOT_WATCH_SEC, mặc định 180, 0 = tắt): khi mọi miner dùng được đều vừa báo
# HẾT CHỖ ("no free capacity"), không kết thúc lượt mà mỗi SLOT_WATCH_EVERY giây xin offer lại từ tối đa SLOT_WATCH_N
# miner đó (nhóm tốt hơn trước). Xin offer là HTTP tới miner, không tốn FLOP; miner chỉ ký khi còn chỗ và offer đã ký
# giữ chỗ cho ví (miner đếm offer chưa dùng vào số chỗ) -> không gửi giao dịch nào khi chỗ đã bị lấy.
# Hỏi song song từng nhóm SLOT_WATCH_BATCH miner theo thứ tự ưu tiên, dừng khi đủ offer cho số phiên còn mở được (offer
# đã ký mà không dùng vẫn chiếm chỗ của miner tới khi hết hạn).
# 24/12: nhiều ví cùng tranh chỗ trống, và miner hết chỗ tự hẹn "retry_after_seconds": 3 -> hỏi dày hơn 15 s.
# Miner TẠM DỪNG thì vẫn 15 s: hỏi dày hơn vô ích.
# 31/12: chỗ vừa trống bị ví khác lấy sau 13-22 giây (trung vị) -> hỏi mỗi 3 giây (đúng nhịp miner tự hẹn).
SLOT_WATCH_EVERY = 3
SLOT_WATCH_PAUSED_EVERY = 15
SLOT_WATCH_UNREADY_EVERY = 30       # miner nhóm nhiều lượt báo chưa ready, trong giờ chờ nhóm
# 31/12: miner chỉ cần rớt mạng / trả lời lạ MỘT lần lúc canh là bị nghỉ 15 phút; cả nhóm rụng dần, canh dừng ở 171-304/480 giây.
# Giờ phải hỏng chừng này lần LIỀN NHAU (cách nhau SLOT_WATCH_MISS_EVERY giây) mới thôi canh. 404 và từ chối rõ ràng: như cũ.
SLOT_WATCH_MISSES = 3
SLOT_WATCH_DEAD_EVERY = 60          # nhóm tăng tốc: miner không trả lời thì chừng này giây mới hỏi lại, trong lúc đó xem chỗ trên chain
SLOT_WATCH_MISS_EVERY = 15
UNREAD_WHY = "không đọc được session-offers"
SLOT_WATCH_N = 12
SLOT_WATCH_BATCH = 4
WARM_CHECK_SEC = 60                 # lúc canh: kiểm RPC + phí chain lại mỗi chừng này giây, mở phiên khỏi kiểm lại
SLOT_WATCH_TIMEOUT = 8
BUSY_WHY = "miner hết chỗ nhận phiên"
PAUSED_WHY = "miner đang tạm dừng"
FEE_WHY = "miner từ chối vì phí chain vượt trần phí của miner"
# Canh cả miner tạm dừng (22/12: ~1/7 ký lại sau 7-15 phút, và đó là các miner cọc 0,99-1,15 của nhóm ưu tiên; miner "hết
# chỗ" có chỗ lại thì phần lớn đòi 10 FLOP). Hỏi lại không tốn FLOP.
NO_ROUTE_WHY = "miner không có đường xin offer (404)"
WATCH_WHY = (BUSY_WHY, PAUSED_WHY)


def slot_watch_sec() -> int:
    v = _env("FLOP_DIRECT_SLOT_WATCH_SEC")
    try:
        return max(0, min(900, int(v))) if v else 180
    except ValueError:
        return 180


def busy_slots(why: str) -> str:
    """'n/m' (offer đang giữ / số chỗ) từ thông báo hết chỗ của miner, hoặc ''."""
    mm = re.search(r"(\d+)\s*outstanding offer\(s\)\s*/\s*(\d+)\s*slots?", str(why or ""))
    return f"{mm.group(1)}/{mm.group(2)}" if mm else ""


def offer_refusal_wait(why: str) -> tuple:
    """(giây nghỉ, lý do) khi miner không ký offer. Từ chối vì PHÍ CHAIN vượt trần của miner hay vì HẾT CHỖ là tạm thời:
    nghỉ ngắn rồi thử lại, trong lượt thì mở phiên với miner kế tiếp còn ký (13/12 22:25Z: phí 61x, nhiều miner trần 50x)."""
    w = str(why or "").lower()
    m = re.search(r"offer ceiling\s*([0-9]+(?:\.[0-9]+)?)\s*x", w)
    if m:
        ceil, need = float(m.group(1)), min_miner_fee_ceiling()
        if need > 0 and ceil <= need:
            # 15/12: chỉ mở phiên với miner chấp nhận phí > 50x. Miner tự báo trần thấp -> bỏ lâu, kiểm lại sau 6 giờ
            # (phòng miner nâng trần).
            return LOW_CEILING_WAIT_SEC, (f"trần phí của miner chỉ {ceil:g}x (chỉ mở phiên với miner chấp nhận "
                                          f"phí > {need:g}x)")
    if "fee multiplier" in w or "fee_multiplier" in w or "offer ceiling" in w or "network fees" in w:
        return 300, FEE_WHY
    if ("no free capacity" in w or "headroom" in w or "standby" in w or "capacity_full" in w
            or "offer slots are currently leased" in w or "most reservations the chain allows" in w or "miner is busy" in w):
        return 180, BUSY_WHY
    if "temporarily_paused" in w or "paused" in w or "not accepting new sessions" in w:
        return 300, PAUSED_WHY
    if w.startswith("http 404"):
        # Miner không có đường /session/offer (image cũ hoặc endpoint sai): xin lại vô ích, nghỉ lâu.
        return 6 * 3600, NO_ROUTE_WHY
    return 900, "không đọc được session-offers"


MAILBOX_TRIES = 3               # mailbox lỗi thì thử lại, tổng 3 lần
MAILBOX_RETRY_SEC = 2           # nghỉ 2 s rồi 4 s giữa các lần
MAILBOX_DOWN_SEC = 120          # vẫn lỗi sau 3 lần: các miner sau không chờ lại từ đầu trong 2 phút


def read_mailbox(offers_fn, miner, model_hash, *, down=None, clock=time.time, log=print) -> tuple:
    """("ok", [offer]) hoặc ("err", lý do) từ mailbox, thử lại khi lỗi. `down` ({"until", "why"}) dùng chung trong lượt."""
    down = {} if down is None else down
    if clock() < float(down.get("until") or 0):
        return "err", down.get("why") or "mailbox lỗi"
    why = ""
    for i in range(MAILBOX_TRIES):
        try:
            return "ok", list(offers_fn(miner, model_hash) or [])
        except Exception as e:
            code = getattr(getattr(e, "response", None), "status_code", None)
            why = f"HTTP {code}" if code else type(e).__name__
            if code in (404, 410):
                # Explorer không có API này (FLOPScan gỡ từ 03/12): thử lại vô ích. Lượt sau hỏi lại một lần, có thì dùng.
                down.update(until=float("inf"), why=why)
                log(f"[direct] mailbox không có trên explorer ({why}) — lượt này chỉ xin thẳng miner")
                return "err", why
        if i < MAILBOX_TRIES - 1:
            _sleep(MAILBOX_RETRY_SEC * (i + 1))
    down.update(until=clock() + MAILBOX_DOWN_SEC, why=why)
    log(f"[direct] mailbox lỗi {MAILBOX_TRIES} lần ({why}) — chỉ xin thẳng miner trong {MAILBOX_DOWN_SEC // 60} phút tới")
    return "err", why


def offer_declined(why: str) -> bool:
    """Miner TRẢ LỜI RÕ là không nhận phiên (tạm dừng, phí vượt trần, hết quyền giữ chỗ trên chain...): không lấy offer
    mailbox của nó để mở — miner sẽ không phục vụ mà ví vẫn mất phí mở. HẾT OFFER/hết chỗ cho offer mới (BUSY_WHY), lỗi
    mạng, 404, 5xx không nội dung -> False: thử offer đã đăng ở mailbox (chỗ trống trên chain vẫn được kiểm trước khi mở)."""
    w = str(why or "").lower()
    kind = offer_refusal_wait(w)[1]
    if "most reservations the chain allows" in w:
        return True                                 # hết quyền giữ chỗ trên chain: offer trong mailbox cũng không mở được
    if kind == BUSY_WHY:
        return False
    if kind not in ("không đọc được session-offers", "miner không có đường xin offer (404)"):
        return True
    return w.startswith("http 503") and '"error"' in w


def priority_top() -> int:
    """FLOP_DIRECT_PRIORITY_TOP: số miner đầu danh sách được thử trước mọi miner khác (mặc định 10; 0 = tắt)."""
    try:
        return max(0, int(_env("FLOP_DIRECT_PRIORITY_TOP") or 10))
    except ValueError:
        return 10


def escrow_by_offer() -> bool:
    """FLOP_DIRECT_ESCROW_BY_OFFER: cọc phiên = minEscrow miner ký trong offer; FLOP_DIRECT_MAX_FLOP chỉ còn là trần."""
    return _env("FLOP_DIRECT_ESCROW_BY_OFFER").lower() in ("1", "on", "true", "yes")


TIP_MAX_FLOP = Decimal("1")          # trần cứng tip MỘT phiên, kể cả khi cấu hình sai


def tip_flop() -> Decimal:
    """FLOP_DIRECT_TIP_FLOP: tip mỗi phiên cho miner (FLOP, mặc định 0 = tắt), cọc THÊM trên minEscrow của offer. Giao thức
    không có tip riêng; đóng kênh hợp tác thì miner nhận ~85% cọc nên cọc dư chính là tip: không tốn thêm giao dịch, phiên
    hỏng thì phần tip nằm chung trong cọc chờ hoàn. Sai/âm -> 0; kẹp TIP_MAX_FLOP."""
    try:
        v = Decimal(_env("FLOP_DIRECT_TIP_FLOP") or 0)
    except (InvalidOperation, ValueError):
        return Decimal(0)
    return min(v, TIP_MAX_FLOP) if v.is_finite() and v > 0 else Decimal(0)


PRIORITY_MAX_FLOP = Decimal("3.1")   # trần cứng phí ưu tiên MỘT giao dịch mở kênh, kể cả khi cấu hình sai


def open_priority_flop() -> Decimal:
    """FLOP_DIRECT_OPEN_PRIORITY_FLOP: phí ưu tiên trả cho CHAIN ở giao dịch mở kênh (FLOP, mặc định 0 = như SDK). Khác
    FLOP_DIRECT_TIP_FLOP (cọc thêm cho miner). SDK luôn ký với 0; 23/12 17:43Z trở đi chain nghẽn, giao dịch phí ưu tiên 0
    không vào block nữa (24/12: 652/652 lần mở kênh vào block đều trả, thấp nhất 0.0575). Chỉ mất khi giao dịch vào block.
    Sai/âm -> 0; kẹp PRIORITY_MAX_FLOP."""
    try:
        v = Decimal(_env("FLOP_DIRECT_OPEN_PRIORITY_FLOP") or 0)
    except (InvalidOperation, ValueError):
        return Decimal(0)
    return min(v, PRIORITY_MAX_FLOP) if v.is_finite() and v > 0 else Decimal(0)


def fit_tip(tip: Decimal, esc: Decimal, *limits) -> Decimal:
    """Phần tip còn vừa mọi giới hạn cọc (trần phiên, số dư khả dụng, trần ngày... — None = không giới hạn), làm tròn xuống
    0.001. Tip không bao giờ làm mất phiên: hết chỗ thì tip 0, phiên vẫn mở ở đúng mức miner đòi."""
    room = [tip] + [Decimal(str(x)) - esc for x in limits if x is not None]
    return max(Decimal(0), min(room).quantize(ESCROW_ALL_STEP, rounding=ROUND_DOWN))


def min_session_flop() -> Decimal:
    """FLOP_DIRECT_MIN_SESSION_FLOP: cọc tối thiểu một phiên khi dồn số dư (mặc định 4). Sai/âm -> mặc định."""
    try:
        v = Decimal(_env("FLOP_DIRECT_MIN_SESSION_FLOP") or DEFAULT_MIN_SESSION_FLOP)
        return v if v >= 0 else DEFAULT_MIN_SESSION_FLOP
    except (InvalidOperation, ValueError):
        return DEFAULT_MIN_SESSION_FLOP


def escrow_split() -> int:
    """FLOP_DIRECT_ESCROW_SPLIT: số phiên chia đều số dư khả dụng của MỘT lượt (mặc định 2 = mỗi phiên nửa ví, 2 phiên
    với 2 miner; 1 = dồn hết vào một phiên). Kẹp [1, 4]."""
    try:
        return max(1, min(4, int(_env("FLOP_DIRECT_ESCROW_SPLIT") or 2)))
    except ValueError:
        return 2


def split_share(base, n: int, min_escrow):
    """Phần escrow mỗi phiên khi chia `base` (số dư khả dụng đầu lượt) cho `n` phiên, làm tròn xuống 0.001. None = không
    chia (n <= 1, chưa đọc được số dư, hoặc phần chia < minEscrow của offer -> dồn hết như cũ)."""
    if n <= 1 or base is None:
        return None
    share = (Decimal(str(base)) / n).quantize(ESCROW_ALL_STEP, rounding=ROUND_DOWN)
    if share <= 0 or (min_escrow is not None and share < min_escrow):
        return None
    return share


def size_escrow_all(cap: Decimal, avail, day_left, combined_left, min_escrow) -> str:
    """Escrow "dồn số dư": phần nhỏ nhất của trần phiên, số dư khả dụng (đã chừa phí), phần trần ngày còn lại và
    trần chi chung còn lại, làm tròn XUỐNG 0.001. Nhỏ hơn minEscrow (hoặc <= 0) -> trả lại trần: các chốt số dư/trần
    phía sau sẽ chặn phiên với lý do đúng, không mở phiên lệch offer."""
    room = [cap] + [Decimal(str(x)) for x in (avail, day_left, combined_left) if x is not None]
    size = min(room).quantize(ESCROW_ALL_STEP, rounding=ROUND_DOWN)
    if size <= 0 or (min_escrow is not None and size < min_escrow):
        # Trả trần nhưng không vượt phần trần ngày / trần chung còn lại: lý do chặn phía sau là số dư, không phải trần
        # ngày giả (trần phiên khi chia số dư = trần cứng, lớn hơn trần ngày).
        lim = [Decimal(str(x)) for x in (day_left, combined_left) if x is not None and Decimal(str(x)) > 0]
        return _flop_str(min([cap] + lim))
    return _flop_str(size)


def choose_escrow(rows, miner: str, model_hash, cap: Decimal):
    """(escrow FLOP dạng chuỗi | None, lý do, model hash) từ offer CÔNG BỐ của `miner` (dòng của explorer
    /api/session-offers, cùng định dạng SDK đọc: {"offer": {...}, "minerSignature": ...}).

    Chỉ nhận offer spot (không forward), maxTurns >= 1, đúng miner. Có FLOP_DIRECT_MODEL_HASH thì chỉ offer của
    model đó. Không có mà miner công bố offer cho NHIỀU model -> không đoán (tên slug trong registry không duy
    nhất). Escrow = minEscrow THẤP NHẤT của các offer đó — CLI chọn offer có minEscrow <= escrow, và escrow là
    chi phí. minEscrow vượt `cap` -> không mua (miner đặt giá quá trần của operator). Chữ ký offer, hạn và nonce
    đã dùng do CLI kiểm trên chain; ở đây chỉ chọn mức escrow."""
    offers = []
    for row in rows or []:
        o = row.get("offer") if isinstance(row, dict) else None
        if not isinstance(o, dict) or o.get("forward"):
            continue
        if not fg.same_account(o.get("miner"), miner):
            continue
        try:
            if int(o.get("maxTurns") or 0) < 1:
                continue
        except (TypeError, ValueError):
            continue
        h = str(o.get("modelHash") or "").lower()
        esc = _flop(o.get("minEscrow"))
        if not _HASH_RE.match(h) or esc is None:
            continue
        offers.append((h, esc, str(o.get("precision"))))
    if not offers:
        return None, "miner chưa công bố offer nào (session-offers trống)", None
    if model_hash:
        offers = [x for x in offers if x[0] == model_hash]
        if not offers:
            return None, "miner không có offer cho FLOP_DIRECT_MODEL_HASH", model_hash
    hashes = sorted({h for h, _, _ in offers})
    if len(hashes) > 1:
        return None, (f"miner công bố offer cho {len(hashes)} model — đặt FLOP_DIRECT_MODEL_HASH (không đoán model "
                      "theo tên)"), None
    # SDK chỉ nhận offer cùng `precision` với model trong registry (agent không biết trước): lấy mức thấp nhất của
    # TỪNG precision rồi chọn cái CAO nhất, để escrow luôn khớp được offer đúng precision.
    esc = max(min(e for _, e, q in offers if q == prec) for prec in {q for _, _, q in offers})
    if esc > cap:
        return None, f"minEscrow của offer {_flop_str(esc)} FLOP > trần {_flop_str(cap)} (FLOP_DIRECT_ESCROW_CAP)", hashes[0]
    return _flop_str(esc), f"escrow theo offer {_flop_str(esc)} FLOP", hashes[0]


def pick_offer(rows, miner: str, model_hash):
    """({model_hash, min_escrow Decimal, max_duration int|None} | None, lý do) — offer spot của `miner` (cùng luật
    chọn như choose_escrow, không áp trần)."""
    esc, why, mh = choose_escrow(rows, miner, model_hash, HARD_MAX_FLOP * 1000)
    if esc is None:
        return None, why
    durs = []
    for row in rows or []:
        o = row.get("offer") if isinstance(row, dict) else None
        if isinstance(o, dict) and not o.get("forward") and str(o.get("modelHash") or "").lower() == mh \
                and fg.same_account(o.get("miner"), miner):
            try:
                d = int(str(o.get("maxDuration")))
                if d > 0:
                    durs.append(d)
            except (TypeError, ValueError):
                pass
    # CLI có thể khớp BẤT KỲ offer nào của model: định cỡ theo thời hạn NGẮN nhất, chờ theo thời hạn DÀI nhất.
    return {"model_hash": mh, "min_escrow": Decimal(esc), "max_duration": max(durs) if durs else None,
            "min_duration": min(durs) if durs else None}, ""


def model_size_b(slug: str):
    """Cỡ model (tỷ tham số) suy từ slug, vd 'Qwen/Qwen3-14B' -> 14, 'qwen2.5-0.5b-instruct' -> 0.5; None nếu
    không thấy. Chỉ để ƯỚC LƯỢNG ban đầu — số đo thật từ kênh đã settle thay thế nó."""
    m = re.findall(r"(?<![0-9.])(\d+(?:\.\d+)?)\s*[bB](?![a-zA-Z])", slug or "")
    try:
        return float(m[-1]) if m else None
    except ValueError:
        return None


def fit_tokens(prompt: str, max_tokens: int, gn_per_token: float, cap_gfs: float, secs: int,
               safety: float = 0.5) -> int:
    """Số token trả lời cho phiên CỌC CỐ ĐỊNH: việc (token đề + token trả lời) x GFLOP/token phải xong trong
    `safety` x cap x `secs` giây. Không thấp hơn MIN_TOKENS (miner rất chậm vẫn thử phiên ngắn nhất)."""
    ptok = max(1, len(prompt or "") // 4)
    if gn_per_token <= 0 or cap_gfs <= 0 or secs <= 0:
        return int(max_tokens)
    room = int(cap_gfs * secs * safety / gn_per_token) - ptok
    return max(min(MIN_TOKENS, int(max_tokens)), min(int(max_tokens), room))


def plan_session(*, prompt: str, max_tokens: int, gn_per_token: float, cap_gfs: float, price: Decimal,
                 min_escrow: Decimal, escrow_cap: Decimal, settle_target: int, margin: float,
                 max_duration=None, max_overpay: float = None, overpay_min: Decimal = None):
    """({escrow, max_tokens, gn_est} | None, lý do). Khối lượng ước lượng = GFLOP/token × (token đề + token trả
    lời). Thu số token trả lời cho vừa (a) cap × thời gian chờ settle mục tiêu (và maxDuration của offer, block
    1 giây), (b) trần escrow. Escrow = giá × khối lượng × (1 + biên), không thấp hơn minEscrow của offer.
    Escrow LÀ chi phí, nên không đặt dư hơn mức cần.

    `max_overpay` (tỉ lệ) + `overpay_min` (FLOP): minEscrow của offer vượt ước lượng việc thật QUÁ `max_overpay` lần
    VÀ phần dư >= `overpay_min` -> không mua. Settle hợp tác trả CẢ escrow cho miner, nên một miner tự nâng minEscrow
    sát trần (100 FLOP) bán một phiên vài chục token với giá trần mà trước đây agent vẫn mua. Ngưỡng tuyệt đối để
    offer tối thiểu nhỏ (vd 0.05 FLOP cho phiên vài token) vẫn mua được."""
    ptok = max(1, len(prompt or "") // 4)
    secs = settle_target if not max_duration else min(settle_target, int(max_duration))
    if gn_per_token <= 0 or cap_gfs <= 0 or price <= 0:
        return None, "thiếu giá/công suất/cỡ model để định cỡ phiên"
    tokens = min(int(max_tokens), int(cap_gfs * secs / gn_per_token) - ptok)
    unit = price * Decimal(str(gn_per_token)) * Decimal(str(1 + margin))          # FLOP mỗi token
    by_cap = int(escrow_cap / unit) - ptok
    tokens = min(tokens, by_cap)
    floor = min(MIN_TOKENS, int(max_tokens))          # operator tự đặt ít token hơn thì sàn là số đó
    if tokens < floor:
        if by_cap < floor:
            return None, (f"một phiên tối thiểu vượt trần {_flop_str(escrow_cap)} FLOP (FLOP_DIRECT_ESCROW_CAP)")
        return None, (f"miner công suất {cap_gfs:g} GFLOP/s không settle kịp {floor} token của model này trong "
                      f"{secs}s")
    gn = gn_per_token * (ptok + tokens)
    work = unit * Decimal(ptok + tokens)                  # chi phí việc thật (đã gồm biên)
    escrow = max(min_escrow, work)
    if (max_overpay and overpay_min is not None and work > 0 and escrow > work * Decimal(str(max_overpay))
            and escrow - work >= overpay_min):
        return None, (f"offer quá đắt: minEscrow {_flop_str(min_escrow)} FLOP gấp {float(escrow / work):.1f} lần "
                      f"chi phí việc ước lượng {_flop_str(work)} FLOP (FLOP_DIRECT_MAX_OVERPAY {max_overpay:g})")
    if escrow > escrow_cap:
        return None, (f"minEscrow của offer {_flop_str(min_escrow)} FLOP > trần {_flop_str(escrow_cap)} "
                      "(FLOP_DIRECT_ESCROW_CAP)")
    return {"escrow": _flop_str(escrow), "max_tokens": tokens, "gn_est": round(gn, 3), "ptok": ptok}, ""


_PINNED_IMAGE_RE = re.compile(r"^[^\s@]+@sha256:[0-9a-f]{64}$")
DOCKER_NETWORKS = ("bridge", "host")


def image_problem(image: str) -> str:
    """'' nếu `image` ghim theo digest (`<tên>[:tag]@sha256:<64 hex>`), ngược lại lý do từ chối. Container này nhận khoá
    ví (= khoá DID khi FLOP_WALLET_USE_DID=on): một tag trôi (`:latest`, `:v0.1`) có thể bị đẩy bản khác bất cứ lúc nào."""
    if _PINNED_IMAGE_RE.match(image or ""):
        return ""
    return "FLOP_DIRECT_IMAGE phải ghim digest (`…@sha256:<64 hex>`) — container nhận khoá ví"


def rpc_not_ready_reason(call, now_ms) -> str:
    """'' nếu RPC đủ mới để SDK chịu ký lệnh chi; ngược lại là lý do. `call(method, params)` -> result JSON-RPC;
    `now_ms()` -> giờ máy (ms) đọc SAU khi có trả lời (như SDK). Lỗi đọc/giải mã -> lý do (không mở phiên)."""
    try:
        head = call("chain_getFinalizedHead", [])
        raw = call("state_getStorage", [_TIMESTAMP_NOW_KEY, head])
        stamped = int.from_bytes(bytes.fromhex(str(raw)[2:])[:8], "little")
        lag = now_ms() - stamped
    except Exception as e:
        return f"không đọc được block finalized từ RPC ({type(e).__name__})"
    if stamped <= 0 or abs(lag) > SPEND_FRESH_LIMIT_MS:
        syncing = ""
        try:
            if (call("system_health", []) or {}).get("isSyncing"):
                syncing = ", RPC đang đồng bộ"
        except Exception:
            pass
        return (f"block finalized của RPC lệch {lag / 1000:.0f}s so với giờ máy (SDK chỉ ký khi <= "
                f"{SPEND_FRESH_LIMIT_MS // 1000}s{syncing})")
    return ""


def rpc_timeout_ms() -> int:
    """FLOP_DIRECT_RPC_TIMEOUT_MS (số nguyên ms, kẹp [10 000, 180 000]); trống/sai -> 60 000."""
    raw = _env("FLOP_DIRECT_RPC_TIMEOUT_MS")
    try:
        v = int(raw) if raw else DEFAULT_RPC_TIMEOUT_MS
    except ValueError:
        v = DEFAULT_RPC_TIMEOUT_MS
    return max(MIN_RPC_TIMEOUT_MS, min(MAX_RPC_TIMEOUT_MS, v))


def docker_network() -> str:
    """Mạng của container CLI: `bridge` (mặc định — tách khỏi mạng và dịch vụ localhost của máy chạy) hoặc `host`
    (FLOP_DIRECT_DOCKER_NETWORK=host, như trước — chỉ khi CLI cần dịch vụ chạy trên chính máy đó). Giá trị lạ -> bridge."""
    v = _env("FLOP_DIRECT_DOCKER_NETWORK").lower()
    if not v and multiturn_on():
        return "host"             # `flop launch` chỉ nhận indexer HTTPS hoặc HTTP loopback (OfferRelay chạy trên máy)
    return v if v in DOCKER_NETWORKS else "bridge"


def cli_command(workdir: str, env_names, name: str = None, docker_args=()) -> tuple:
    """(lệnh gốc, đường dẫn keystore mà CLI thấy). Mặc định image Docker ghim digest; FLOP_DIRECT_CLI =
    lệnh cục bộ (vd `node /path/cli.js`) cho môi trường không có Docker. Biến môi trường chỉ truyền TÊN
    (`-e NAME`) — giá trị không bao giờ nằm trên dòng lệnh. FLOP_DIRECT_IMAGE không ghim digest bị bỏ, dùng image
    mặc định (config() đã từ chối chạy với cấu hình đó; đây là chốt thứ hai)."""
    local = _env("FLOP_DIRECT_CLI")
    if local:
        return shlex.split(local), os.path.join(workdir, "keystore.json")
    image = _env("FLOP_DIRECT_IMAGE") or DEFAULT_IMAGE
    if image_problem(image):
        image = DEFAULT_IMAGE
    cmd = ["docker", "run", "--rm", "--network", docker_network(), "-v", f"{workdir}:/work"]
    if name:
        cmd += ["--name", name]               # để giết ĐÚNG container khi hết giờ (giết `docker` không dừng nó)
    cmd += list(docker_args)
    for n in env_names:
        cmd += ["-e", n]
    return cmd + [image], "/work/keystore.json"


# Biến môi trường của tiến trình con (docker / CLI cục bộ): CHỈ các biến hệ thống cần để chạy + đúng những gì lệnh
# cần (env_extra). Trước đây truyền NGUYÊN môi trường của agent — gồm AGENT_PRIVATE_KEY, FLOP_WALLET_SEED_HEX, các API
# key LLM, token Telegram/GitHub — nên CLI cục bộ (FLOP_DIRECT_CLI) đọc được tất cả. Docker vốn chỉ chuyển vào
# container các biến `-e NAME`, nhưng client docker cũng không cần bí mật nào.
_CHILD_ENV_KEEP = ("PATH", "HOME", "USER", "LOGNAME", "LANG", "LANGUAGE", "TZ", "TMPDIR", "TEMP", "TMP", "SHELL",
                   "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATHEXT", "APPDATA", "LOCALAPPDATA",
                   "USERPROFILE", "PROGRAMDATA", "PROGRAMFILES", "NODE_OPTIONS", "NODE_PATH",
                   "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
                   "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy")
_CHILD_ENV_PREFIXES = ("LC_", "DOCKER_", "XDG_")


_HEX64 = re.compile(r"^[0-9a-fA-F]{64}$")


def actions_mask(*values) -> None:
    """Đăng ký che giá trị trong log GitHub Actions (`::add-mask::`). Chỉ khi GITHUB_ACTIONS=true — chạy cục bộ thì
    KHÔNG in gì (in ra console là lộ). Bỏ giá trị rỗng/ngắn/nhiều dòng (lệnh add-mask chỉ nhận một dòng)."""
    if os.environ.get("GITHUB_ACTIONS", "").lower() != "true":
        return
    for v in values:
        v = str(v or "").strip()
        if len(v) >= 8 and not any(c in v for c in "\r\n"):
            print(f"::add-mask::{v}", flush=True)


def seed_variants(raw: str) -> list:
    """Mọi dạng chữ của một seed hex 32 byte mà code có thể tạo ra (chữ thường/HOA, có/không 0x): lớp che log của
    GitHub so khớp ĐÚNG chuỗi, secret lưu chữ HOA thì "0x" + hex chữ thường do agent tự dựng sẽ không được che."""
    v = str(raw or "").strip()
    h = v[2:] if v[:2].lower() == "0x" else v
    if not _HEX64.match(h):
        return [v] if v else []
    out = []
    for x in (h, h.lower(), h.upper()):
        out += [x, "0x" + x, "0X" + x]
    return list(dict.fromkeys(out))


def _child_env(env_extra) -> dict:
    keep = {k: v for k, v in os.environ.items()
            if k.upper() in _CHILD_ENV_KEEP or k in _CHILD_ENV_KEEP or k.upper().startswith(_CHILD_ENV_PREFIXES)}
    return {**keep, **(env_extra or {})}


def _run(cmd, env_extra, timeout):
    """-> (mã thoát | None nếu quá giờ, stdout, stderr). Môi trường = biến hệ thống tối thiểu + env_extra (_child_env)."""
    try:
        p = subprocess.run(cmd, env=_child_env(env_extra), capture_output=True, text=True,
                           timeout=timeout)
        return p.returncode, p.stdout or "", p.stderr or ""
    except subprocess.TimeoutExpired as e:
        # Giết tiến trình `docker run` KHÔNG dừng container: phiên chạy tiếp và có thể mở/settle kênh mà agent đã
        # coi là "không rõ kết quả". Dừng hẳn container theo tên.
        if cmd and os.path.basename(str(cmd[0])).startswith("docker") and "--name" in cmd:
            try:
                subprocess.run(["docker", "kill", cmd[cmd.index("--name") + 1]], capture_output=True, text=True,
                               timeout=30, check=False)
            except (subprocess.TimeoutExpired, OSError):
                pass
        # GIỮ phần đầu ra CLI đã in trước khi bị ngắt (30/11: mọi phiên "quá 780s" mà không biết CLI kẹt ở bước nào).
        return None, _text(e.stdout), _text(e.stderr)
    except FileNotFoundError as e:
        return 127, "", f'{{"ok":false,"code":"CLI_NOT_FOUND","message":"{type(e).__name__}"}}'


_READY_TRANSIENT = ("info-proof HTTP 502", "info-proof HTTP 503", "info-proof HTTP 504", "info-proof không trả lời")


def miner_ready(endpoint: str, miner: str, **kw) -> str:
    """Như _miner_ready_once, nhưng không kết nối được (502/503/504, đứt, không trả lời trong READY_TIMEOUT_SEC) thì hỏi lại
    một lần nữa trước khi coi miner là chưa sẵn sàng (nghỉ NOT_READY_BACKOFF_SEC). Chưa mở kênh nên không mất phí."""
    for i in range(min(1, miner_retries()) + 1):
        if i:
            _sleep(i)
        why = _miner_ready_once(endpoint, miner, **kw)
        if not why.startswith(_READY_TRANSIENT):
            break
    return why


def _miner_ready_once(endpoint: str, miner: str, *, model: str = "", genesis: str = "", post=None,
                      timeout: float = READY_TIMEOUT_SEC) -> str:
    """'' nếu endpoint miner trả lời info-proof ĐÚNG như SDK đòi: HTTP 200 JSON, ready=true, account_id = khoá của
    `miner`, genesis_hash = `genesis` (nếu cho), registry_model = `model` (nếu cho, không phân biệt hoa thường); không thì
    lý do ngắn. Không theo redirect (SDK cũng redirect=error). Chỉ đọc — không ký, không mở kênh."""
    import urllib.error
    import urllib.request

    body = json.dumps({"challenge": secrets.token_hex(32)}).encode()
    t0 = time.monotonic()
    try:
        if post is not None:
            status, d = post(f"{endpoint}/session/info-proof", body, timeout)
        else:
            class _NoRedirect(urllib.request.HTTPRedirectHandler):
                def redirect_request(self, *a, **k):
                    return None
            req = urllib.request.Request(f"{endpoint}/session/info-proof", data=body, method="POST",
                                         headers={"content-type": "application/json", "user-agent": "flop-direct"})
            with urllib.request.build_opener(_NoRedirect).open(req, timeout=timeout) as r:
                status, d = r.status, json.loads(r.read(64 * 1024).decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        return f"info-proof HTTP {e.code}"
    except Exception as e:
        return f"info-proof không trả lời ({type(e).__name__})"
    if status != 200 or not isinstance(d, dict):
        return f"info-proof HTTP {status}"
    if d.get("ready") is not True:
        return NOT_READY_NOW
    pk = fg.account_pubkey(miner)
    if pk is None or str(d.get("account_id") or "").lower().removeprefix("0x") != pk.hex():
        return "endpoint không phải tài khoản miner đã khai"
    if genesis and str(d.get("genesis_hash") or "").lower().removeprefix("0x") != genesis.lower().removeprefix("0x"):
        return "endpoint ở mạng khác (genesis lệch)"
    got = str(((d.get("model_identity") or {}) if isinstance(d.get("model_identity"), dict) else {})
              .get("registry_model") or "")
    if model and got and got.lower() != model.lower():
        return f"{MODEL_SWITCH_PREFIX}{got[:80]}"
    took = time.monotonic() - t0
    slow = ready_slow_sec()
    if slow and took > slow:
        return f"info-proof trả lời chậm {took:.1f}s > {slow:g}s (miner đang bận)"
    return ""


def ready_slow_sec() -> float:
    """FLOP_DIRECT_READY_SLOW_SEC (mặc định 5): miner trả lời info-proof chậm hơn chừng này -> coi là đang bận. 0 = tắt."""
    try:
        return max(0.0, float(_env("FLOP_DIRECT_READY_SLOW_SEC") or 5))
    except ValueError:
        return 5.0


def max_gen_sec() -> float:
    """FLOP_DIRECT_MAX_GEN_SEC (mặc định 120): ước tính thời gian miner sinh đủ max token (theo tốc độ hiệu chuẩn của
    nó) vượt chừng này -> bỏ qua. 0 = tắt."""
    try:
        return max(0.0, float(_env("FLOP_DIRECT_MAX_GEN_SEC") or 120))
    except ValueError:
        return 120.0


def miner_info_check(endpoint: str, model: str = "", max_tokens: int = 1024, get=None,
                     timeout: float = READY_TIMEOUT_SEC) -> str:
    """'' hoặc lý do bỏ qua, từ GET /session/info (không ký, chỉ đọc): hiệu chuẩn chưa sẵn sàng / hết hạn, hoặc tốc độ
    hiệu chuẩn (capGflopsPerSec) quá chậm để sinh `max_tokens` trong max_gen_sec(). Miner đòi ký tên, lỗi mạng, thiếu
    trường -> '' (không đủ bằng chứng để chặn)."""
    try:
        if get is not None:
            status, d = get(f"{endpoint}/session/info", timeout)
        else:
            import urllib.request

            class _NoRedirect(urllib.request.HTTPRedirectHandler):
                def redirect_request(self, *a, **k):
                    return None
            req = urllib.request.Request(f"{endpoint}/session/info", method="GET",
                                         headers={"user-agent": "flop-direct"})
            with urllib.request.build_opener(_NoRedirect).open(req, timeout=timeout) as r:
                status, d = r.status, json.loads(r.read(64 * 1024).decode("utf-8", "replace"))
    except Exception:
        return ""
    if status != 200 or not isinstance(d, dict):
        return ""
    if d.get("is_ready") is False:
        return "/session/info báo is_ready=false"
    cal = d.get("calibration")
    if isinstance(cal, dict):
        if cal.get("ready") is False:
            return f"hiệu chuẩn chưa sẵn sàng ({str(cal.get('state') or '?')[:30]})"
        try:
            exp, cur = cal.get("expiresAt"), cal.get("currentBlock")
            if exp is not None and cur is not None and int(exp) <= int(cur):
                return "hiệu chuẩn đã hết hạn"
        except (TypeError, ValueError):
            pass
        lim = max_gen_sec()
        try:
            cap = float(cal.get("capGflopsPerSec") or 0)
        except (TypeError, ValueError):
            cap = 0.0
        size = model_size_b(model or str(d.get("model") or ""))
        if lim and cap > 0 and size:
            est = max_tokens * 2 * size / cap            # ~2 x tham số (tỉ) GFLOP mỗi token
            if est > lim:
                return f"ước tính sinh {max_tokens} token mất {est:.0f}s > {lim:g}s (tốc độ hiệu chuẩn {cap:g} GFLOP/s)"
    return ""


# Miner đổi model (12/12: gpupark m3/m6/m7 chuyển qwen3-8b -> Qwen3-14B). FLOP_DIRECT_FOLLOW_MODEL=on (mặc định): dùng
# model miner ĐANG chạy (info-proof đã ký đúng tài khoản + genesis), bỏ model_hash cấu hình để lấy hash từ offer miner ký.
MODEL_SWITCH_PREFIX = "miner đang chạy model "


def follow_model() -> bool:
    return _env("FLOP_DIRECT_FOLLOW_MODEL").lower() not in ("off", "0", "false", "no")


def switched_model(reason: str) -> str:
    """Tên model mới nếu `reason` là lý do 'miner đổi model' của miner_ready, ngược lại ''. Chữ thường như id trong catalog:
    miner tự báo "Qwen/Qwen3-14B", CLI so đúng từng chữ nên từ chối (22/12)."""
    r = str(reason or "")
    return r[len(MODEL_SWITCH_PREFIX):].strip().lower() if r.startswith(MODEL_SWITCH_PREFIX) else ""


def _text(v) -> str:
    """bytes | str | None -> str (TimeoutExpired giữ đầu ra dở dang dạng bytes kể cả khi text=True)."""
    if v is None:
        return ""
    return v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)


def _tail(text: str, n: int = 240) -> str:
    """Vài dòng cuối có nội dung của đầu ra CLI, gộp một dòng, tối đa n ký tự."""
    lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    return " ⏎ ".join(lines[-3:])[-n:]


def last_json(text: str):
    """Dòng JSON (object) cuối cùng trong đầu ra của CLI (`--output agent` in một dòng); None nếu không có."""
    for line in reversed((text or "").strip().splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                d = json.loads(line)
                return d if isinstance(d, dict) else None
            except ValueError:
                continue
    try:
        d = json.loads(text)
        return d if isinstance(d, dict) else None
    except (ValueError, TypeError):
        return None


def classify_channel(info, addr: str):
    """(kết quả, FLOP) cho một kênh theo explorer: 'paid' (đứng tên ví mình, PAID, finalized),
    'refunded' (explorer báo RÕ đã hoàn: paymentStatus REFUNDED hoặc timedout/refunded/expired), 'posted' (settled/
    closed mà chưa PAID — settle cưỡng bức chờ hết cửa sổ tranh chấp rồi finalize), 'foreign' (không đứng tên ví
    mình), 'open' (chưa xong), 'missing'. Devnet thật chỉ có open/LOCKED, timedout/REFUNDED, settled/PAID: không
    được coi "settled mà chưa PAID" là hoàn tiền — bỏ nó là bỏ luôn khoản chi chờ finalize."""
    if not isinstance(info, dict):
        return "missing", 0.0
    # Explorer thật (devnet, 2026-11-14) LUÔN trả `agent` và `observationHead` ở cả danh sách lẫn từng kênh. Thiếu một
    # trong hai = phản hồi lạ: không ghi sổ, không coi là đã xong (trước đây thiếu `agent` -> coi là ví mình, thiếu
    # `observationHead` -> coi là finalized).
    if not info.get("agent"):
        return "open", 0.0
    if not fg.same_account(info.get("agent"), addr):
        return "foreign", 0.0
    status = str(info.get("status") or "").lower()
    pay = str(info.get("paymentStatus") or "").upper()
    final = str(info.get("observationHead") or "").lower() == "finalized"
    if pay == "PAID" and final:
        try:
            raw = int(str(info.get("minerPaid") or 0)) + int(str(info.get("burned") or 0))
        except ValueError:
            return "open", 0.0
        # Decimal CHÍNH XÁC từ số raw: float (raw / 1e18) cộng dồn trong sổ lệch chain cỡ 1e-14 — đủ để mọi lần đọc
        # chain "thấp hơn mốc" khi đã ghi sổ hết, 3 lần là mở kỳ chain mới nhầm (cổng gateway mở toang).
        return "paid", Decimal(raw) / Decimal(10) ** 18
    if final and (pay == "REFUNDED" or status in ("refunded", "expired", "timedout", "timed_out")):
        return "refunded", 0.0
    if final and status in ("settled", "closed"):
        return "posted", 0.0
    return "open", 0.0


def _learn(g: dict, ms: dict, p: dict, info: dict) -> None:
    """Học từ một kênh đã settle: GFLOP/token THẬT của model (aggregateGn / token) và công suất của miner."""
    try:
        gn = float(info.get("aggregateGn") or 0)
        # CLI in completion_tokens = receipts[0].completionTokens?.toString() -> có thể VẮNG. Thiếu nó mà vẫn chia
        # cho riêng token đề thì hệ số phình hàng chục lần (đo: 28 -> 378) và mọi phiên sau vượt trần escrow.
        ctok = int(p.get("completion_tokens") or 0)
        toks = int(p.get("ptok") or 0) + ctok
        mh = p.get("model_hash")
        if gn > 0 and ctok > 0 and mh:
            obs = gn / toks
            gm = dict(g.get("gnpt") or {})
            old = gm.get(mh)
            gm[mh] = round(obs if not isinstance(old, (int, float)) else old * (1 - GNPT_EMA) + obs * GNPT_EMA, 6)
            g["gnpt"] = gm
    except (TypeError, ValueError):
        pass
    try:
        cap = float(info.get("capGflopsPerSec") or 0)
        if cap > 0 and p.get("miner"):
            ms.setdefault(_mkey(p["miner"]), {})["cap"] = cap
    except (TypeError, ValueError):
        pass


def pace_limit(cfg: dict, now: int, salt: str = "") -> tuple[float, bool]:
    """-> (mức escrow được cam kết TÍNH TỚI lúc `now` trong ngày UTC, đang_bị_nhịp_giới_hạn).

    Đường cộng dồn trần × (giờ_đã_qua + 1) / cửa_sổ, nhân độ lệch ±jitter cố định theo (ngày, giờ, ví). Hết cửa
    sổ (hoặc tắt nhịp) -> cả trần ngày, không lệch: phần còn thiếu luôn chi kịp trong giờ dự phòng."""
    per_day = float(cfg["per_day"])
    if per_day <= 0 or not cfg.get("pace", True):
        return per_day, False
    secs = now % 86400
    frac = (secs / 3600 + 1) / float(cfg["pace_window"])
    if frac >= 1:
        return per_day, False
    hour = time.strftime("%Y-%m-%d-%H", time.gmtime(now))
    u = int.from_bytes(hashlib.sha256(f"flop-direct-pace|{hour}|{salt}".encode()).digest()[:8], "big") / 2 ** 64
    frac *= 1 + float(cfg.get("pace_jitter", 0)) * (2 * u - 1)
    if frac >= 1:
        return per_day, False
    return per_day * max(0.0, frac), True


_DURABLE_TOP = ("day", "unknown_until", "wait_until", "wait_why", "prompt_idx", "miner_idx", "gnpt", "stats",
                "last_attempt", "orphan_since", "orphan_last", "done", "unknown_escrow", "attempt", "rev",
                "chain_scan_at", "chain_closed", "runtime_old_alerted", "image", "min_escrow_alerted",
                "fail_run", "wallet", "split_round", "fee_ceiling_reset_1212", "mt_cfg_reset", "op_hold",
                "op_502", "long_wait")
_DURABLE_MINER = ("unknown_until", "wait_until", "wait_why", "cap", "sessions", "unknown_nonce", "unknown_since",
                  "unknown_escrow", "unknown_day", "fail_streak", "probe_at", "last_used", "health", "own_ok",
                  "own_fail", "rate", "own_hist", "gate", "own_opens", "turn_s", "turn_at", "slow_fails", "busy_slots")
_PENDING_CORE = ("channel", "ts", "network", "miner", "error", "alerted", "force", "fin_tries", "fin_at", "fin_tx",
                 "fin_alerted", "max_flop", "rec_at", "rec_tries", "rec_tx", "hold", "chain_final", "no_blame", "mt", "fs_tx", "own_noted")
_PENDING_LEARN = ("model", "model_hash", "ptok", "completion_tokens")


# Trường của miner gắn với VÍ (kênh/nonce/lỗi của chính ví) — đổi ví thì bỏ; còn lại (cap, health, rate, probe_at...) là
# hiểu biết về miner, giữ.
_WALLET_MINER = ("unknown_until", "wait_until", "wait_why", "unknown_nonce", "unknown_since", "unknown_escrow",
                 "unknown_day", "fail_streak", "own_ok", "own_fail", "own_hist", "sessions", "last_used", "own_opens")
# Trường cấp trên KHÔNG gắn với ví — giữ khi đổi ví.
_WALLET_KEEP = ("rev", "image", "breaker_reset_seen", "gnpt", "prompt_idx", "miner_idx", "mt_cfg_reset")


def rebind_wallet(g: dict, addr: str, log=print) -> dict:
    """Gắn trạng thái với địa chỉ ví. Trạng thái cũ chưa ghi ví -> coi là của ví hiện tại (chỉ ghi lại địa chỉ).
    Ví ĐỔI (secret FLOP_WALLET_SEED_HEX mới) -> bỏ mọi kênh chờ / khoản giữ / cầu dao / nghỉ / trần ngày của ví cũ: ví mới
    không có kênh nào để đối soát hay cứu, giữ lại chỉ làm agent kẹt theo ví đã bỏ."""
    g = dict(g or {})
    old = str(g.get("wallet") or "")
    if old and not fg.same_account(old, addr):
        ng = {k: g[k] for k in _WALLET_KEEP if k in g}
        ng["miners"] = {k: {f: x for f, x in v.items() if f not in _WALLET_MINER}
                        for k, v in (g.get("miners") or {}).items() if isinstance(v, dict)}
        dropped = len([p for p in g.get("pending") or [] if isinstance(p, dict) and p.get("channel")])
        log(f"[direct] ĐỔI VÍ {old[:8]}…{old[-4:]} -> {addr[:8]}…{addr[-4:]}: bỏ trạng thái ví cũ "
            f"({dropped} kênh chờ, cầu dao, nghỉ, trần ngày)")
        g = ng
    g["wallet"] = addr
    return g


# Rút gọn MẠNH cho KV (19/12: trạng thái niêm phong 24 430 ký tự > 8192 -> không sao lưu được): dòng lỗi tiếng Việt của
# kênh bỏ dở phình 6 lần khi niêm phong (\uXXXX), 65 miner mang đủ trường. Từ mức 1: lỗi kênh chờ thành mã ASCII ngắn
# (code chỉ xét có/không có lỗi), bỏ lệnh chờ đã hết hạn. Mức "gọn": mỗi miner/kênh chỉ giữ trường cần cho an toàn.
# Các mức sau đó: bỏ dần kênh chờ theo thứ tự _drop_order — sao lưu thiếu vẫn hơn không sao lưu được.
_SAFE_MINER = ("unknown_until", "wait_until", "wait_why", "unknown_nonce", "unknown_since", "unknown_escrow",
               "unknown_day", "fail_streak")
_SLIM_MINER = _SAFE_MINER + ("own_ok", "own_fail", "turn_s", "own_hist")
_SLIM_PENDING = ("channel", "ts", "network", "miner", "error", "force", "fin_tries", "fin_at", "fin_tx", "max_flop",
                 "rec_tx", "hold", "mt", "fs_tx", "own_noted", "no_blame")
_SLIM_DONE = 25
_SLIM_DROP = 3                       # mỗi mức sau mức an toàn bỏ thêm chừng này kênh chờ
_RECENT_OPEN_SEC = 86400             # kênh không lỗi mở trong chừng này là phiên đang chạy / chờ ghi sổ: bỏ sau cùng
# Lý do nghỉ ngắn do DÒ miner (chưa mở kênh, chưa tốn gì): mức an toàn của bản KV bỏ các mục này, quên thì chỉ dò lại. 27/12: 49 miner
# đang nghỉ chiếm gần hết 8192 ký tự (KV còn 7/31 kênh chờ); tới khoảng 60 miner là không sao lưu được gì.
_PROBE_WAITS = ("không đọc được session-offers", "not ready", "miner đang tạm dừng", "escrow below offer", "miner hết chỗ nhận phiên",
                "offer above cap", "no offer", "miner không có đường xin offer (404)", "chỉ còn ít chỗ")


def _kv_err(e) -> str:
    """Lỗi kênh chờ dạng ASCII ngắn cho KV (giá trị chỉ được xét có/không)."""
    e = str(e or "")
    if e.startswith(MT_ORPHAN_ERR[:30]):
        return "mt-orphan"
    return e.encode("ascii", "ignore").decode()[:40].strip() or "err"


def _drop_order(g: dict, now: int) -> list:
    """Kênh chờ được phép bỏ khỏi bản KV, bỏ trước đứng trước: kênh không lỗi đã cũ -> kênh lỗi (cũ nhất trước) -> phiên vừa
    mở. Kênh đang chờ finalize không bao giờ bỏ. 27/12: thứ tự cũ bỏ mọi kênh không lỗi trước cả khi rút gọn trường, nên
    phiên vừa mở mất khỏi bản sao lưu còn 31 kênh bỏ dở từ lâu thì giữ đủ."""
    old, bad, new = [], [], []
    for p in g.get("pending") or []:
        if not isinstance(p, dict) or not p.get("channel") or p.get("force") or p.get("fin_tx"):
            continue
        if p.get("error"):
            bad.append(p)
        else:
            (new if int(p.get("ts") or 0) > now - _RECENT_OPEN_SEC else old).append(p)
    return [str(p["channel"]) for p in old + bad + new]


_SLIM_LEVEL = 2


def durable_levels(g: dict) -> int:
    """Số mức của durable_view (thử 0 .. durable_levels-1 cho tới khi vừa KV)."""
    n = len(_drop_order(g if isinstance(g, dict) else {}, 0))
    return _SLIM_LEVEL + 2 + (n + _SLIM_DROP - 1) // _SLIM_DROP


def durable_view(g: dict, level: int = 0, now: int = None) -> dict:
    """Bản GỌN của state[KEY] để sao lưu lên KV (giới hạn 8192 ký tự): mất Actions cache mà thiếu nó thì quên
    trần ngày (chi gấp đôi), kênh chờ ghi sổ, lệnh giữ 6 giờ và miner đang có kênh lỗi.

    level 0: đủ trường; 1: bỏ stats + trường để học của kênh chờ, lỗi thành mã ASCII ngắn, bỏ lệnh chờ hết hạn;
    2: chỉ giữ trường cần thiết (_SLIM_MINER/_SLIM_PENDING); 3: miner chỉ còn trường an toàn và chỉ miner đang bị
    giữ/khoá; từ 4: mỗi mức bỏ thêm _SLIM_DROP kênh chờ theo _drop_order."""
    g = g if isinstance(g, dict) else {}
    now = int(time.time()) if now is None else int(now)
    slim = level >= _SLIM_LEVEL
    safe = level > _SLIM_LEVEL
    out = {k: g[k] for k in _DURABLE_TOP if k in g and not (level >= 1 and k == "stats")}
    if level >= 1 and isinstance(out.get("op_hold"), dict):
        out["op_hold"] = {k: v for k, v in out["op_hold"].items()
                          if isinstance(v, dict) and int(v.get("until") or 0) > now}
    if "op_502" in out:
        out["op_502"] = prune_op_502(out["op_502"], now)
        if not out["op_502"]:
            del out["op_502"]
    if slim and isinstance(out.get("done"), list):
        out["done"] = out["done"][-_SLIM_DONE:]
    miners = {}
    for k, v in (g.get("miners") or {}).items():
        if not isinstance(v, dict):
            continue
        keep = _SAFE_MINER if safe else _SLIM_MINER if slim else _DURABLE_MINER
        q = {f: v[f] for f in keep if f in v and not (level >= 1 and f in ("health", "rate", "own_hist", "gate"))}
        if level >= 1 and isinstance(q.get("wait_until"), (int, float)) and q["wait_until"] <= now:
            q.pop("wait_until", None)
            q.pop("wait_why", None)
        if slim:
            if isinstance(q.get("wait_why"), str):
                q["wait_why"] = q["wait_why"].encode("ascii", "ignore").decode()[:24]
        if safe:
            q.pop("fail_streak", None)
            if v.get("wait_why") in _PROBE_WAITS and int(v.get("wait_until") or 0) <= now + ERROR_BACKOFF_SEC:
                q.pop("wait_until", None)
                q.pop("wait_why", None)
            if isinstance(q.get("unknown_until"), (int, float)) and q["unknown_until"] <= now and "unknown_nonce" not in q:
                q = {f: x for f, x in q.items() if not f.startswith("unknown_")}
        if q:
            miners[k] = q
    out["miners"] = miners
    fields = _SLIM_PENDING if slim else (_PENDING_CORE + (() if level >= 1 else _PENDING_LEARN))
    pend = []
    for p in g.get("pending") or []:
        if isinstance(p, dict) and p.get("channel"):
            q = {f: p[f] for f in fields if f in p}
            if isinstance(q.get("error"), str):
                q["error"] = _kv_err(q["error"]) if level >= 1 else q["error"][:60]
            pend.append(q)
    n = max(0, level - _SLIM_LEVEL - 1) * _SLIM_DROP
    if n:
        gone = set(_drop_order(g, now)[:n])
        pend = [p for p in pend if str(p["channel"]) not in gone]
    out["pending"] = pend
    return out


def rev_of(g) -> int:
    """Số phiên bản của trạng thái (tăng mỗi lần nội dung đổi và được sao lưu); 0 nếu không có / bản cũ."""
    try:
        return max(0, int((g or {}).get("rev") or 0))
    except (TypeError, ValueError, AttributeError):
        return 0


def restore(state: dict, remote) -> bool:
    """Khôi phục state[KEY] từ bản KV khi (a) state.json mất phần này (Actions cache mất), hoặc (b) bản KV MỚI HƠN
    (`rev` lớn hơn): cache lưu lỗi ở lượt N thì lượt N+1 khôi phục cache của lượt N-1 — có dữ liệu nên trước đây
    thắng, và kênh mở / trần ngày / mốc phiên dở của lượt N bị quên. Bản KV thắng thì kênh chờ của local mà bản KV
    không có (KV bỏ bớt kênh cũ cho vừa 8192 ký tự) và cũng chưa xong (`done`) được giữ lại. -> True nếu đã khôi phục."""
    if not isinstance(remote, dict):
        return False
    local = state.get(KEY)
    if local and rev_of(remote) <= rev_of(local):
        return False                       # local mới bằng hoặc hơn: local thắng (trộn sẽ đưa lại kênh đã xong)
    g = {k: remote[k] for k in _DURABLE_TOP if k in remote}
    g["miners"] = {k: dict(v) for k, v in (remote.get("miners") or {}).items() if isinstance(v, dict)}
    g["pending"] = [dict(p) for p in (remote.get("pending") or []) if isinstance(p, dict) and p.get("channel")]
    if isinstance(local, dict):
        have = {_short(p["channel"]) for p in g["pending"]} | {d for d in (g.get("done") or []) if isinstance(d, str)}
        g["pending"] += [dict(p) for p in (local.get("pending") or [])
                         if isinstance(p, dict) and p.get("channel") and _short(p["channel"]) not in have]
    state[KEY] = g
    return True


def finalize_channels(channels, *, wkey, addr: str, network: str, runner, log=print, alert=None) -> dict:
    """Gọi `flop channel finalize <id>` cho các kênh settle cưỡng bức đã qua cửa sổ tranh chấp. Keystore TẠM riêng
    (nạp, dùng, xoá ngay) để không dính vào luồng mở phiên. -> {channel: (ok, tx_hash | lỗi)}."""
    alert = alert or (lambda text: None)
    res = {}
    if not channels:
        return res
    rpc_ms = rpc_timeout_ms()
    work = tempfile.mkdtemp(prefix="flop-direct-fin-")
    try:
        password = secrets.token_hex(24)
        actions_mask(password)
        base, ks = cli_command(work, [SECRET_ENV, PASSWORD_ENV], name=f"flop-direct-{secrets.token_hex(6)}")
        rc, so, se = runner(base + ["--output", "agent", "keys", "import", "--secret-env", SECRET_ENV,
                                    "--out", ks, "--password-env", PASSWORD_ENV, "--type", "ed25519"],
                            {SECRET_ENV: "0x" + fg._raw_priv(wkey).hex(), PASSWORD_ENV: password}, 120)
        imported = last_json(so) or {}
        if rc != 0 or not fg.same_account(imported.get("address") or "", addr):
            log(f"[direct] finalize: nạp keystore thất bại ({rc}) — thử lại lượt sau")
            return {c: (False, "keys import") for c in channels}
        for cid in channels:
            base, ks = cli_command(work, [PASSWORD_ENV], name=f"flop-direct-{secrets.token_hex(6)}")
            rc, so, se = runner(base + ["--network", network, *cli_rpc_args(), "--rpc-timeout", str(rpc_ms), "--keystore", ks,
                                        "--password-env", PASSWORD_ENV, "--output", "agent", "channel", "finalize",
                                        cid], {PASSWORD_ENV: password}, 180 + rpc_ms // 1000)
            if rc == 0:
                tx = str((last_json(so) or {}).get("tx_hash") or "")[:80]
                res[cid] = (True, tx)
                log(f"[direct] đã finalize kênh settle cưỡng bức {cid[:12]}… (tx {tx[:12]}…)")
            else:
                msg = str((last_json(se) or {}).get("message") or (se or "").strip()[-160:] or f"exit {rc}")[:160]
                res[cid] = (False, msg)
                log(f"[direct] finalize kênh {cid[:12]}… lỗi: {msg}")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return res


def recover_command(env_names):
    """Lệnh docker chạy `node` trong image CLI (cwd /app để resolve SDK của image) | None khi dùng CLI cục bộ
    (FLOP_DIRECT_CLI: không có image để mượn SDK -> không tự lấy lại escrow)."""
    if _env("FLOP_DIRECT_CLI"):
        return None
    image = _env("FLOP_DIRECT_IMAGE") or DEFAULT_IMAGE
    if image_problem(image):
        image = DEFAULT_IMAGE
    cmd = ["docker", "run", "--rm", "--network", docker_network(), "-w", "/app", "--entrypoint", "node",
           "--name", f"flop-direct-{secrets.token_hex(6)}"]
    for n in env_names:
        cmd += ["-e", n]
    return cmd + [image]


FEE_HOOK_FILE = "flop_fee_ceiling.mjs"      # (đổi nội dung -> đổi tên không cần: thư mục tạm mới mỗi lượt)
FEE_HOOK_LOADER = "flop_fee_ceiling_hook.mjs"
_FEE_HOOK_MAIN = """import { readFileSync } from "node:fs";
if (process.env.FLOP_MT_GUARD === "1") {
  // Kênh nhiều lượt: WebSocket RPC đứt (1006) làm một promise bị từ chối không ai bắt -> Node thoát cả CLI giữa phiên,
  // kênh không được đóng hợp tác (miner không được trả, chỉ còn hoàn cọc khi hết hạn). Giữ tiến trình sống: polkadot
  // tự nối lại WS; lượt đang chạy (nếu hỏng) vẫn báo lỗi qua proxy như thường.
  let n = 0;
  process.on("unhandledRejection", (e) => {
    n += 1;
    process.stderr.write("[mt-guard] bỏ qua lỗi không bắt #" + n + ": " + String((e && e.message) || e).slice(0, 200) + "\\n");
  });
  // Danh mục model của gateway (GET /v1/models, đọc TRƯỚC khi có kênh): SDK cho 20 s tính cả lúc tải nội dung, nội dung tới
  // chậm / bị cắt / là trang lỗi đều thành "the live model catalog is malformed" và mất phiên (22/12: 3 phiên). Tải đủ, kiểm
  // đúng dạng rồi mới đưa cho SDK; hỏng thì tải lại, mỗi lần 20 s riêng. Hết lần thử: SDK tự báo lỗi như cũ.
  // Giá của từng miner trong danh mục hết hạn sau ~2 phút nên có lúc vắng: CLI từ chối "no unique price for miner" và mất
  // phiên (54/180 phiên tới 22/12; thử lại sau 10 giây cứu được khoảng một nửa). Chờ tới khi miner của lệnh này có ĐÚNG MỘT
  // giá (điều SDK đòi) rồi mới đưa danh mục cho SDK; quá PRICE_WAIT thì đưa nguyên bản, SDK từ chối như cũ.
  const rawFetch = globalThis.fetch;
  const PAUSE = Number(process.env.FLOP_CATALOG_RETRY_MS) || 3000;
  const PRICE_WAIT = Number(process.env.FLOP_CATALOG_WAIT_MS) || 60000;
  const SLOW_MS = Number(process.env.FLOP_CATALOG_SLOW_MS) || 20000;
  const arg = (k) => { const i = process.argv.indexOf(k); return i > 0 ? process.argv[i + 1] : undefined; };
  const accountOf = (s) => {                    // khoá 32 byte (hex) của địa chỉ SS58, mọi tiền tố mạng
    let n = 0n;
    for (const c of String(s)) {
      const d = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz".indexOf(c);
      if (d < 0) return "";
      n = n * 58n + BigInt(d);
    }
    return n.toString(16).padStart(70, "0").slice(-68, -4);
  };
  const priced = (rows) => {
    const miner = arg("--miner"), model = arg("--model");
    if (!miner || !model) return true;
    const src = rows.find((r) => r?.id === model)?.["x-flop"]?.price_sources;
    return Array.isArray(src) && src.filter((x) => accountOf(x?.miner_address) === accountOf(miner)).length === 1;
  };
  // Bản danh mục bot tự đọc và lưu trong lúc chạy (CatalogStore): dùng khi gateway hỏng / quá chậm, hoặc khi miner chỉ tạm
  // vắng giá. Danh mục không quyết định tiền: SDK vẫn kiểm trên chain model, miner được nhận và giá trước khi cọc.
  const SNAP = process.env.FLOP_CATALOG_FILE || "", SNAP_DOWN_MS = 1800000, SNAP_PRICE_MS = 600000;
  const saved = (maxMs) => {
    const miner = arg("--miner"), model = arg("--model");
    if (!SNAP || !miner || !model) return null;
    try {
      const d = JSON.parse(readFileSync(SNAP, "utf8")), entry = d.rows.find((r) => r?.id === model);
      const src = entry["x-flop"].price_sources.filter((x) => accountOf(x?.miner_address) === accountOf(miner));
      const age = Date.now() - Number(d.seen[model][src[0].miner_address]);
      return src.length === 1 && age <= maxMs ? { rows: d.rows, entry, row: src[0], age } : null;
    } catch { return null; }
  };
  const withPrice = (rows, old) => {              // bù ĐÚNG giá đang vắng; miner có nhiều giá thì để SDK từ chối
    const at = rows.findIndex((r) => r?.id === old.entry.id);
    if (at < 0) return [...rows, old.entry];
    const src = rows[at]["x-flop"]?.price_sources;
    if (!Array.isArray(src) || src.some((x) => accountOf(x?.miner_address) === accountOf(old.row.miner_address))) return null;
    src.push(old.row);
    return rows;
  };
  globalThis.fetch = async (input, init) => {
    let path = "";
    try { path = new URL(typeof input === "string" ? input : input.url ?? String(input)).pathname; } catch { /* không phải URL */ }
    if (path !== "/v1/models" || (init?.method ?? "GET") !== "GET") return rawFetch(input, init);
    const begin = Date.now();
    let waited = false;
    const say = (m) => process.stderr.write("[catalog] " + m + " " + Math.round((Date.now() - begin) / 1000) + " s\\n");
    for (let i = 0; ; i++) {
      let res, err, rows, text = "", why = "";
      const t0 = Date.now();
      // Tự giữ hẹn giờ: AbortSignal.timeout có lúc không nổ khi nội dung đứng giữa chừng (24/12), cả phiên treo theo.
      const stop = new AbortController();
      let timer;
      const late = new Promise((_, no) => {
        timer = setTimeout(() => no(Object.assign(new Error("timeout"), { name: "TimeoutError" })), saved(SNAP_DOWN_MS) ? SLOW_MS / 2 : SLOW_MS);
      });
      try {
        res = await Promise.race([rawFetch(input, { ...init, signal: stop.signal }), late]);
        text = await Promise.race([res.text(), late]);
        if (!res.ok) why = "HTTP " + res.status;
        else if (!Array.isArray(rows = JSON.parse(text)?.data)) why = "thiếu danh sách model";
      } catch (e) {
        err = e;
        why = res ? "nội dung hỏng (" + String(e?.name) + ")" : "không tải được (" + String(e?.cause?.code || e?.name) + ")";
        stop.abort();
      } finally { clearTimeout(timer); }
      const gone = res && res.status >= 400 && res.status < 500 && res.status !== 408 && res.status !== 429;
      if (why) process.stderr.write("[catalog] danh mục gateway lỗi: " + why + ", " + text.length + " ký tự, " + (Date.now() - t0)
        + " ms" + (gone ? " — thôi" : saved(SNAP_DOWN_MS) ? " — dùng bản đã lưu" : i < 3 ? " — tải lại " + (i + 1) + "/3" : " — thôi") + "\\n");
      const old = why ? (gone ? null : saved(SNAP_DOWN_MS)) : priced(rows) ? null : saved(SNAP_PRICE_MS);
      const use = old && (why ? old.rows : withPrice(rows, old));
      if (use) {
        process.stderr.write("[catalog] " + (why ? "gateway hỏng" : "miner tạm vắng giá") + ": dùng danh mục bot lưu "
          + Math.round(old.age / 1000) + " s trước\\n");
        return new Response(JSON.stringify({ data: use }), { status: 200, headers: { "content-type": "application/json" } });
      }
      if (!why && !priced(rows)) {
        if (Date.now() - begin < PRICE_WAIT) {
          if (!waited) process.stderr.write("[catalog] danh mục chưa có giá của miner — chờ tối đa " + PRICE_WAIT / 1000 + " s\\n");
          waited = true;
          i = -1;
          await new Promise((r) => setTimeout(r, PAUSE));
          continue;
        }
        say("vẫn chưa có giá của miner sau");
      } else if (!why && waited) say("miner có giá trở lại sau");
      if (!why || i >= 3 || gone) {
        if (!res) throw err;
        return new Response(text, { status: res.status, headers: { "content-type": "application/json" } });
      }
      await new Promise((r) => setTimeout(r, PAUSE * (i + 1)));
    }
  };
}
// Lý do không offer nào vừa: đã hết hạn / đã dùng (không còn trong `offers`), hạn mức x thời hạn < một lượt, hay cọc quá trần.
globalThis[Symbol.for("flop.offerWhy")] = (get) => {
  try {
    const [listed, offers, block, rate, worst, cap] = get();
    const show = (o) => "expiry in " + (Number(o.expiry) - Number(block)) + ", window " + o.maxDuration + ", minEscrow " + o.minEscrow;
    return "listed " + listed.length + ", valid " + offers.length + ", rate " + rate + ", turn " + worst + ", cap " + cap
      + [...listed].slice(0, 2).map(({ offer }) => "; " + show(offer)).join("");
  } catch (e) {
    return "?";
  }
};
// Offer sống ~1-4 phút mà gateway chậm nên lúc mở kênh offer hay đã (sắp) hết hạn. SDK xin miner ký lại đúng MỘT lần; miner
// còn giữ chỗ cho offer cũ (SDK đòi hơn 30 block, offer cũ còn dưới mức đó) thì từ chối và mất phiên (26/90 phiên, 24/12).
// Xin lại đều đặn tới khi chỗ được nhả, chỉ nhận offer còn đủ hạn ở block chốt MỚI đọc lại (SDK so với block cũ). Offer không vừa vì lý do khác: một lần như cũ.
const OFFER_WAIT = Math.min(180000, Number(String(process.env.FLOP_OFFER_WAIT_MS || "0").replace(/[^0-9]/g, "")) || 0);
if (OFFER_WAIT > 0) {
  const EVERY = Number(process.env.FLOP_OFFER_POLL_MS) || 5000, MARGIN = 30, BLOCK_MS = 2000;
  const say = (m) => process.stderr.write("[fresh-offer] " + m + "\\n");
  globalThis[Symbol.for("flop.freshOffer")] = async (ask, listed, block, head) => {
    const left = (o) => Number(o.expiry) - Number(block);
    if (!listed.length || !listed.every(({ offer }) => left(offer) <= MARGIN)) return ask();
    const t0 = Date.now(), sec = () => Math.round((Date.now() - t0) / 1000);
    for (let n = 1; ; n++) {
      let got = [];
      try { got = (await ask()) || []; } catch { got = []; }
      let passed = (Date.now() - t0) / BLOCK_MS;             // đọc block lỗi thì ước theo giờ đã chờ
      if (got.length) try { passed = Number(await head()) - Number(block); } catch {}
      if (got.some(({ offer }) => left(offer) > MARGIN + passed)) {
        say("offer cũ hết hạn — miner ký offer mới sau " + n + " lần xin, " + sec() + " s");
        return got;
      }
      if (Date.now() - t0 + EVERY > OFFER_WAIT) {
        say("offer cũ hết hạn — miner không ký offer mới sau " + n + " lần xin, " + sec() + " s");
        return [];
      }
      await new Promise((r) => setTimeout(r, EVERY));
    }
  };
}
const UNTIL = Number(process.env.FLOP_SETTLE_UNTIL_MS) || 0;
if (UNTIL > 0) {
  // Chain chỉ cho quyết toán <= hạn mức miner x số block kênh đã mở: miner chạy nhanh thì xong việc trước khi đủ hạn mức.
  // SDK chỉ chờ 600 s rồi bỏ kênh (miner không được trả, cọc khoá; 4 kênh tới 22/12, vd. 8 lượt xong
  // trong 151 s ở kênh 2400 block). Kênh còn hạn thì chờ tiếp tới UNTIL; hết hạn kênh thì vòng lặp của SDK tự dừng.
  // Chờ lâu nên không được bỏ kênh vì MỘT lần đứt RPC (SDK coi lỗi đọc là hỏng), và không hỏi RPC công cộng mỗi giây suốt
  // 30 phút: biết còn thiếu bao nhiêu block thì ngủ gần tới lúc đó, mỗi lần tối đa POLL.
  const POLL = Number(process.env.FLOP_SETTLE_POLL_MS) || 30000;
  const nap = (ms) => new Promise((r) => setTimeout(r, ms));
  let need = null, slept = 0;                   // slept: phần ngủ thêm, tính vào hạn chờ của SDK khi đã quá UNTIL
  // Tới UNTIL mà chỉ còn thiếu ít block (ước tốc độ block lệch) thì chờ nốt, tối đa GRACE: vẫn còn 5 phút để đóng kênh.
  const GRACE = 300000, SLOW = 1.12;
  let near = false;
  globalThis[Symbol.for("flop.settleLimit")] = (sdk) => (Date.now() < UNTIL + (near ? GRACE : 0) ? Infinity : sdk - Math.floor(slept / 1000));
  // Chờ miner quyết toán sau lệnh đóng: SDK chờ 600 vòng (mỗi vòng 1 s + một lần đọc chain) nên có thể quá giờ của phiên, CLI bị ngắt và
  // bot ghi "không rõ kết quả" (giữ miner lại, báo động) dù biết rõ kênh. Phiên bị ngắt ở UNTIL + 600 s: thôi chờ trước đó 2 phút.
  globalThis[Symbol.for("flop.closeLate")] = (attempt) => {
    if (attempt > 0 && Date.now() >= UNTIL + 480000) throw new Error("the miner's settlement did not finalize before the session limit");
  };
  globalThis[Symbol.for("flop.settleRead")] = async (read, extra = 0) => {
    for (let bad = 0; ; bad++) {
      let timer;
      try {
        const late = new Promise((_, no) => { timer = setTimeout(() => no(new Error("RPC không trả lời")), 60000); });
        const got = await Promise.race([read(), late]);
        if (bad) process.stderr.write("[settle-wait] RPC đọc lại được sau " + bad + " lần lỗi\\n");
        return got;
      } catch (e) {
        if (Date.now() >= UNTIL + extra) throw e;
        if (!bad) process.stderr.write("[settle-wait] RPC lỗi khi đọc kênh: " + String(e?.message ?? e).slice(0, 120) + " — thử lại\\n");
      } finally {
        clearTimeout(timer);
      }
      await nap(Math.min(5000, POLL));
    }
  };
  // Vòng chờ quyết toán: hạn mức của miner đang trống (chứng nhận công suất hết hạn, chưa gia hạn) hoặc tụt xuống dưới mức
  // cần thì SDK bỏ kênh NGAY. Kênh còn mở, còn hạn thì chờ miner gia hạn, tới UNTIL.
  globalThis[Symbol.for("flop.settleView")] = async (read, gn) => {
    for (let said = false; ; said = true) {
      const got = await globalThis[Symbol.for("flop.settleRead")](read);
      const c = got.channel;
      const cap = !c || c.snapshotCap == null || c.currentCap == null ? 0n : c.snapshotCap < c.currentCap ? c.snapshotCap : c.currentCap;
      const low = c?.state === "Open" && got.block <= c.openedAt + c.maxDuration && gn > cap * c.maxDuration;
      if (!low || Date.now() >= UNTIL) return got;
      // 31/12 13:13Z: 5Fhi3fj1 gửi dropCapacityReservation khi lượt đầu chưa xong: mức ghim của kênh về 0 dù chứng nhận của miner còn
      // hạn. Chain: kênh đó "can no longer settle any work" — chờ thêm vô ích (đã chờ 68 phút). SDK thấy hạn mức 0 thì bỏ kênh ngay.
      if (c.snapshotCap === 0n && c.currentCap != null && c.currentCap > 0n) {
        process.stderr.write("[settle-wait] miner đã bỏ chỗ của kênh (dropCapacityReservation) — không quyết toán được nữa, thôi chờ\\n");
        return got;
      }
      if (!said) process.stderr.write("[settle-wait] hạn mức của miner đang là " + cap + " Gn/block, không đủ cho việc đã làm — chờ miner gia hạn\\n");
      await nap(POLL);
    }
  };
  // Trong lượt hỏi SDK cũng đọc chain (trước khi gửi và sau khi nhận biên nhận): MỘT lần đứt RPC là hỏng lượt, sau biên
  // nhận thì bỏ luôn cả kênh. Các phép đọc này không đổi gì trên chain -> đứt kết nối thì đọc lại, tối đa 2 phút.
  const READS = new Set(["channel", "finalizedBlock", "assertMinerAdmitted", "assertModelIdentity", "offerNonceUsed"]);
  const CUT = /WebSocket is not connected|disconnected from|No response received from RPC|abnormal closure|ECONNRESET|socket hang up/i;
  const guarded = new WeakSet();
  globalThis[Symbol.for("flop.guardReads")] = (session) => {
    if (guarded.has(session)) return;
    guarded.add(session);
    session.rt = new Proxy(session.rt, {
      get(rt, k) {
        if (!READS.has(k) || typeof rt[k] !== "function") return rt[k];
        return async (...a) => {
          const stop = Date.now() + 120000;
          for (let bad = 0; ; bad++) {
            try {
              const got = await rt[k](...a);
              if (bad) process.stderr.write("[settle-wait] RPC trong lượt đọc lại được sau " + bad + " lần lỗi\\n");
              return got;
            } catch (e) {
              if (!CUT.test(String(e?.message ?? e)) || Date.now() >= stop) throw e;
              await nap(Math.min(3000, POLL));
            }
          }
        };
      },
    });
  };
  // Chain khai 1 s/block nhưng thực tế ra 1,45-2,0 s/block (đo 22/12): tính theo 1 s thì tưởng chờ kịp mà không kịp (kênh
  // cần 1881 block, chờ 2400 s không đủ). Đo ngay trong phiên, khởi đầu bằng 2,2 s/block (đo 27/12) nặng bằng 120 block.
  let from = null, opened = null;
  const blockSec = (block) => {
    const t = Date.now() / 1000;
    if (from === null) from = [Number(block), t];
    return (t - from[1] + 2.2 * 120) / (Math.max(0, Number(block) - from[0]) + 120);
  };
  // Trước mỗi lượt: SDK chỉ xét hạn của offer (3600 block ở phần lớn miner cọc rẻ), nhưng phiên này chỉ chờ được tới UNTIL.
  // Thêm một lượt (cỡ trung bình các lượt trước, dư 1/20) mà không kịp quyết toán thì thôi nhận lượt.
  // Lượt vừa rồi lớn hơn trung bình thì tính theo nó: các lượt khởi động dần (đề ngắn) kéo trung bình xuống.
  let seen = ["", 0n, 0n, 0n];                                                 // [kênh, số lượt, Gn, Gn lượt vừa rồi] ở lần xét trước
  globalThis[Symbol.for("flop.tooLong")] = async (live, rt) => {
    const turns = BigInt(live.session.turnsVerified()), gn = live.session.aggregateGn();
    const id = String(live.channelId);
    if (seen[0] !== id) seen = [id, 0n, 0n, 0n];
    if (turns > seen[1]) seen = [id, turns, gn, (gn - seen[2]) / (turns - seen[1])];
    const last = seen[3];
    const { block, channel: c } = await globalThis[Symbol.for("flop.settleRead")](() => rt.channel(live.channelId));
    // 27/12: 5DZeN15z chạy 25 lượt lúc chain 2,13 s/block, trong lúc chờ chain chậm dần tới 2,56 -> hụt ~118 block, miner không
    // được trả. Tính chain chậm hơn mức vừa đo SLOW lần: bớt 2-3 lượt, đổi lại phiên dài không mất trắng.
    const pace = blockSec(block) * SLOW;
    if (c) opened = c.authoredOpenedAt;
    if (turns < 1n) return false;
    if (!c || c.snapshotCap == null || c.currentCap == null) return false;       // để SDK tự xét
    const cap = c.snapshotCap < c.currentCap ? c.snapshotCap : c.currentCap;
    const left = BigInt(Math.floor(Math.max(0, UNTIL - 30000 - Date.now()) / 1000 / pace));
    let open = block - c.authoredOpenedAt + left;
    // Lệnh chốt phải lên chain TRONG hạn kênh, mà miner cần thêm thời gian sau khi đủ điều kiện (8 kênh của ví 22/12: 6 kênh trễ 12-145 block): offer
    // 1200 block mà nhận việc tới tận block 1200 thì hết hạn trước khi chốt, mất cọc. Chừa vài trăm block (tối đa 3/10 hạn).
    // 24/12: chừa 300 (CLOSE_SPARE_BLOCKS): 5CcavRqX đủ điều kiện ở block 1003/1200 mà không chốt kịp, mất cọc 1,25. Đo 68 kênh của
    // ví: chốt trễ sau khi đủ điều kiện p50 63, p80 190, p90 330 block; riêng 5CcavRqX p50 305.
    const spare = c.maxDuration * 3n / 10n < 300n ? c.maxDuration * 3n / 10n : 300n;
    if (open > c.maxDuration - spare) open = c.maxDuration - spare;
    const next = last > gn / turns ? last : gn / turns;
    return gn + (next * 21n) / 20n > cap * open;
  };
  globalThis[Symbol.for("flop.settleNote")] = async (gn, cap, elapsed, blockMs) => {
    const short = cap > 0n && gn > cap * elapsed;
    if (short && need === null) {
      need = Number((gn + cap - 1n) / cap);
      process.stderr.write("[settle-wait] việc đã làm cần kênh mở " + need + " block mới quyết toán được, mới " + elapsed
        + " (hạn mức " + cap + " Gn/block) — chờ thêm\\n");
    } else if (!short && need !== null) {
      process.stderr.write("[settle-wait] đủ hạn mức ở block thứ " + elapsed + " — đóng kênh\\n");
      need = null;
    }
    const pace = opened === null ? 2.2 : blockSec(opened + elapsed);        // tốc độ đo được, không đoán 2 s/block
    near = short && Date.now() + (need - Number(elapsed)) * pace * 1000 <= UNTIL + GRACE;
    if (!short) return;
    const ms = Math.min(POLL, (need - Number(elapsed)) * Number(blockMs || 1000n) - 3000, UNTIL - Date.now());
    if (ms > 0) {
      slept += ms;
      await nap(ms);
    }
  };
}
const FRESH = Math.min(180000, Number(String(process.env.FLOP_FRESH_HEAD_WAIT_MS || "0").replace(/[^0-9]/g, "")) || 0);
if (FRESH > 0) {
  // Block chốt cũ hơn giới hạn của SDK (16 s): CHƯA ký gì -> chờ block chốt mới rồi mới ký, thay vì bỏ phiên. Giới hạn
  // 16 s của SDK giữ nguyên (`check` là chính assertFinalizedHeadFresh); lỗi khác (đứt RPC, không đọc được) báo ngay.
  // SDK chỉ chừa 30 block giữa lúc chọn offer và lúc lên chain: chờ lâu hơn thì offer có thể hết hạn, giao dịch mở kênh
  // hỏng trên chain mà vẫn mất phí -> đã chờ thì xem lại hạn offer, còn <= 10 block là thôi (giữ nguyên lỗi của SDK).
  const offerExpiry = (tx) => {
    for (const a of tx?.method?.args ?? []) {
      const v = a?.toJSON?.()?.expiry;
      if (v != null) return Number(v);
    }
    return Infinity;
  };
  // Các phiên song song chung MỘT ví: block chốt mới về là mọi phiên đang chờ cùng ký với cùng nonce -> chỉ một giao dịch
  // sống. Mỗi ô SLOT ms chỉ một phiên được ký, cách phiên ký ở ô trước >= 3/4 SLOT (giao dịch trước đã vào pool, nonce đã
  // tăng). Thư mục chung với hook; không ghi được thì ký như cũ. -> true nếu đã phải chờ.
  const fs = await import("node:fs");
  const SLOT = Number(process.env.FLOP_SIGN_SLOT_MS) || 8000;
  const slotFile = (k) => new URL("./sign-slots/" + k, import.meta.url);
  const plannedAt = (k) => {                    // giờ ký phiên giữ ô k đã định (0 = ô trống)
    try {
      return Number(fs.readFileSync(slotFile(k), "utf8")) || fs.statSync(slotFile(k)).mtimeMs + SLOT * 0.75;
    } catch { return 0; }
  };
  const signTurn = async () => {
    const from = Date.now();
    for (;;) {
      const k = Math.floor(Date.now() / SLOT);
      try {
        fs.writeFileSync(slotFile(k), "", { flag: "wx" });
      } catch (e) {
        if (e?.code !== "EEXIST") return false;
        await new Promise((r) => setTimeout(r, (k + 1) * SLOT - Date.now() + 5));
        continue;
      }
      const at = Math.max(Date.now(), Math.max(plannedAt(k - 1), plannedAt(k - 2)) + SLOT * 0.75);
      try { fs.writeFileSync(slotFile(k), String(at)); } catch { /* đã giữ ô */ }
      if (at > Date.now()) await new Promise((r) => setTimeout(r, at - Date.now()));
      return Date.now() - from > 500;
    }
  };
  // SDK chỉ xem chỗ trống của miner ở block ĐÃ CHỐT, từ trước khi chờ block mới / chờ lượt ký. 22/12 20:03Z: 5CyBfeAD vừa
  // kín (24 kênh) -> giao dịch mở kênh hỏng trên chain (MinerCapacityFullyReserved), mất 1,17 FLOP phí. Xem lại ở block MỚI
  // NHẤT ngay trước khi ký; kín thì không ký. Không đọc được (quá ROOM ms / RPC lỗi) thì đọc lại một lần, vẫn không được thì
  // KHÔNG ký: 31/12 10:04Z ký khi chưa đọc được, 5E7dXHWN đã kín, mất 1,37 FLOP phí. Bỏ một lần mở thì không mất gì.
  const ROOM = Number(process.env.FLOP_ROOM_CHECK_MS) || 5000;
  const say = (m) => process.stderr.write("[fresh-head] " + String(m).replace(/[\\r\\n]+/g, " ").slice(0, 200) + "\\n");
  // Offer của miner dùng MỘT lần: ví khác dùng trước thì giao dịch của mình hỏng (OfferNonceUsed) mà vẫn mất phí.
  const assertUnused = async (api, tx) => {
    const offer = (tx?.method?.args ?? []).find((a) => a?.miner && a?.nonce && a?.expiry);
    if (!offer) return;
    let used, timer;
    try {
      used = await Promise.race([
        (async () => (await api.at(await api.rpc.chain.getBlockHash())).query.computeChannel.usedOfferNonces(offer.miner, offer.nonce))(),
        new Promise((_, no) => { timer = setTimeout(() => no(new Error("quá " + ROOM + " ms")), ROOM); }),
      ]);
    } catch (e) {
      return say("không xem được offer đã bị dùng chưa (" + (e?.message ?? e) + ") — ký như cũ");
    } finally { clearTimeout(timer); }
    if (!used?.isSome) return;
    say("offer vừa bị ví khác dùng — không ký, không mất phí");
    throw new Error("the miner offer was already taken; not signing");
  };
  // Mở THẲNG (openChannel, không dùng offer của miner): tham số đầu là ví miner, tham số thứ mười là nonce.
  const isBare = (tx) => String(tx?.method?.method) === "openChannel" && tx.method.args?.length >= 10;
  const assertRoom = async (api, tx) => {
    let miner = null;
    for (const a of tx?.method?.args ?? []) {
      const v = a?.toJSON?.();
      if (v?.expiry != null && v.miner) miner = String(v.miner);
    }
    if (!miner && isBare(tx)) miner = String(tx.method.args[0].toJSON?.() ?? tx.method.args[0]);
    if (!miner) return;                         // không phải giao dịch mở kênh
    const read = globalThis[Symbol.for("flop.minerCapacity")];
    if (!read) return say("không kiểm được chỗ trống của miner (mã SDK đổi) — ký như cũ");
    let cap;
    for (let tries = 1; ; tries++) {
      let timer;
      try {
        cap = await Promise.race([
          (async () => read(api, miner, await api.rpc.chain.getBlockHash()))(),
          new Promise((_, no) => { timer = setTimeout(() => no(new Error("quá " + ROOM + " ms")), ROOM); }),
        ]);
        break;
      } catch (e) {
        say("không đọc được chỗ trống của miner (" + (e?.message ?? e) + ") — " + (tries < 2 ? "đọc lại" : "không ký, không mất phí"));
        if (tries >= 2) throw new Error("miner capacity is unreadable at the best block; not signing");
      } finally { clearTimeout(timer); }
    }
    if (!cap || cap.fits) return cap;
    say("miner vừa kín chỗ trên chain (" + cap.reason + ", block " + cap.block + ") — không ký, không mất phí");
    throw new Error("miner capacity is " + cap.reason + " at the best block; not signing");
  };
  // Giao dịch mở kênh ĐANG CHỜ trong pool (chưa vào block nên hai phép kiểm trên không thấy). 25/12 08:05Z: ví khác dùng cùng
  // offer trước mình đúng 1 block, mất 1,27 FLOP phí. Đo 146 lần mở của mọi ví cùng ngày: có người chờ trước với cùng offer thì
  // 10/19 hỏng; số offer đang chờ >= số chỗ trống thì 17/26 hỏng; còn lại 10/98. -> [cùng offer?, số offer khác đang chờ].
  const pendingOpens = async (api, tx, beat = null) => {        // beat: bỏ qua các lệnh trả phí ưu tiên thấp hơn mức này
    const bare = isBare(tx);
    const offer = bare ? { miner: tx.method.args[0] } : (tx?.method?.args ?? []).find((a) => a?.miner && a?.nonce && a?.expiry);
    if (!offer) return null;
    let raw, timer;
    try {
      raw = await Promise.race([
        (async () => api.rpc.author.pendingExtrinsics.raw())(),
        new Promise((_, no) => { timer = setTimeout(() => no(new Error("quá " + ROOM + " ms")), ROOM); }),
      ]);
      // Offer là tham số đầu và miner là trường đầu của offer: mã lệnh + khoá miner đủ để lọc, chỉ giải mã vài giao dịch.
      const hex = (u) => Buffer.from(u).toString("hex");
      const miner = hex(offer.miner.toU8a());
      const heads = ["openChannel", "openChannelWithOffer", "openChannelWithProfiledOffer"].map((k) => api.tx.computeChannel[k])
        .filter(Boolean).map((c) => hex(c.callIndex) + miner);
      const nonces = new Set();
      let lower = 0;
      for (const x of raw) {
        if (!heads.some((h) => x.includes(h))) continue;
        const other = api.registry.createType("Extrinsic", x), a = other.method.args, o = a[0];
        if (beat !== null && (o.miner ? hex(o.miner.toU8a()) : hex(o.toU8a())) === miner && BigInt(String(other.tip ?? 0)) < beat) {
          lower += 1;
          continue;
        }
        if (o.miner) {
          if (hex(o.miner.toU8a()) === miner) nonces.add(String(o.nonce));
        } else if (hex(o.toU8a()) === miner) nonces.add("bare " + a[9]);      // mở thẳng cũng chiếm một chỗ
      }
      const same = !bare && nonces.delete(String(offer.nonce));
      say("hàng chờ: " + raw.length + " giao dịch, " + (nonces.size + (same ? 1 : 0)) + " lệnh mở kênh tới miner này đang chờ"
        + (lower ? ", bỏ qua " + lower + " lệnh trả phí ưu tiên thấp hơn mình" : ""));
      return { same, others: nonces.size };
    } catch (e) {
      say("không xem được hàng chờ (" + (e?.message ?? e) + ") — ký như cũ");
      return null;
    } finally { clearTimeout(timer); }
  };
  const assertPool = (pool, cap) => {
    if (pool?.same) {
      say("ví khác đang chờ mở bằng cùng offer — không ký, không mất phí");
      throw new Error("the miner offer was already taken; not signing");
    }
    if (!pool?.others || cap?.free == null || !(cap.rate > 0n)) return;
    const slots = cap.free / cap.rate;
    if (BigInt(pool.others) < slots) return;
    say("miner còn " + slots + " chỗ mà " + pool.others + " ví đang chờ trước — không ký, không mất phí");
    throw new Error("miner capacity is taken by pending opens at the best block; not signing");
  };
  // CHUẨN BỊ SẴN (02/01, chủ ví duyệt cho 5G6A3jc7): SDK làm xong mọi bước trong lúc miner còn kín rồi đợi ở đây, ngay trước khi ký. Mỗi
  // block mới đọc chỗ trống một lần; có chỗ thì qua các phép kiểm như thường rồi ký. 01-02/01: thấy chỗ rồi mới khởi động CLI mất 11-45 s,
  // chỗ trống chỉ còn 2-20 s.
  const STANDBY = Math.min(900000, Number(String(process.env.FLOP_STANDBY_MS || "0").replace(/[^0-9]/g, "")) || 0);
  const OWN_TIP = BigInt(String(process.env.FLOP_OPEN_PRIORITY_ATOMS || "").replace(/[^0-9]/g, "") || "0");
  const holdForRoom = async (api, tx, until) => {
    const miner = String(tx.method.args[0].toJSON?.() ?? tx.method.args[0]), read = globalThis[Symbol.for("flop.minerCapacity")];
    if (!read) throw new Error("miner capacity is unreadable at the best block; not signing");
    const soon = (p) => {
      let timer;
      return Promise.race([p, new Promise((_, no) => { timer = setTimeout(() => no(new Error("quá " + ROOM + " ms")), ROOM); })])
        .finally(() => clearTimeout(timer));
    };
    let wake = () => {}, head = null, stop = null;
    try { stop = await soon(api.rpc.chain.subscribeNewHeads((h) => { head = h?.hash ?? null; wake(); })); } catch { /* vẫn đọc mỗi 2 s */ }
    try {
      for (;;) {
        const next = new Promise((r) => { wake = r; });
        let cap = null;
        try { cap = await soon((async () => read(api, miner, head ?? await api.rpc.chain.getBlockHash()))()); } catch { head = null; }
        if (cap?.fits) return;
        if (Date.now() >= until) {
          say("chờ sẵn hết giờ, miner vẫn kín chỗ — không ký, không mất phí");
          throw new Error("standby is over, miner capacity is still full at the best block; not signing");
        }
        let timer;
        await Promise.race([next, new Promise((r) => { timer = setTimeout(r, 2000); })]);
        clearTimeout(timer);
      }
    } finally { try { stop?.(); } catch { /* đã đóng kết nối */ } }
  };
  globalThis[Symbol.for("flop.freshHead")] = async (api, check, tx) => {
    const standby = STANDBY > 0 && isBare(tx), holdUntil = Date.now() + STANDBY;
    if (standby) {
      say("đã chuẩn bị xong, chờ miner có chỗ tối đa " + Math.round(STANDBY / 1000) + " s");
      const from = Date.now();
      await holdForRoom(api, tx, holdUntil);
      say("miner có chỗ sau " + Math.round((Date.now() - from) / 1000) + " s chờ sẵn");
    }
    let t0 = Date.now();
    let stale = new Error("the miner offer is about to expire; not signing");
    let lagged = false, turned = false;
    for (let waited = false; ; waited = true) {
      if (waited && offerExpiry(tx) <= Number((await api.rpc.chain.getHeader()).number.toString()) + 10) {
        process.stderr.write("[fresh-head] offer của miner sắp hết hạn trong lúc chờ — không ký\\n");
        throw stale;
      }
      const head = await api.rpc.chain.getFinalizedHead();
      const took = () => Math.round((Date.now() - t0) / 1000) + " s";
      let fresh = false;
      try {
        await check(head);
        if (!standby && !turned && (turned = await signTurn())) continue;    // đã chờ tới lượt ký: đọc lại block chốt (một lần)
        if (lagged) process.stderr.write("[fresh-head] block chốt đủ mới sau " + took() + " chờ — ký tiếp\\n");
        fresh = true;
      } catch (e) {
        const m = /finalized head is ([0-9.]+) s old/.exec(String(e?.message));
        if (!m || Number(m[1]) > 120 || Date.now() - t0 >= FRESH) {
          if (waited) process.stderr.write("[fresh-head] chờ " + took() + " block chốt vẫn cũ — thôi\\n");
          throw e;
        }
        stale = e;
        if (!lagged) process.stderr.write("[fresh-head] block chốt cũ " + m[1] + " s — chờ block mới, tối đa " + FRESH / 1000 + " s\\n");
        lagged = true;
        turned = false;
      }
      if (fresh) {
        try {
          const tipped = standby && globalThis[Symbol.for("flop.openTipOk")] ? OWN_TIP : null;
          const [, cap, pool] = await Promise.all([assertUnused(api, tx), assertRoom(api, tx), pendingOpens(api, tx, tipped)]);
          if (standby && !pool) throw new Error("pending opens are unreadable at the best block; not signing");
          assertPool(pool, cap);
          return head;
        } catch (e) {
          // Chờ sẵn: chỗ vừa mất thì đợi chỗ kế tiếp, khỏi chuẩn bị lại từ đầu (11-45 s).
          if (!standby || !/not signing/.test(String(e?.message)) || Date.now() >= holdUntil) throw e;
          await new Promise((r) => setTimeout(r, 700));
          await holdForRoom(api, tx, holdUntil);
          t0 = Date.now();
          continue;
        }
      }
      await new Promise((r) => setTimeout(r, 3000));
    }
  };
}
// Giao dịch mở kênh sống 32 block thay vì 64 (SDK dùng sẵn cả hai mức, đối soát ví nhận cả hai). 21-24/12: 4/5 lần mở hỏng là
// giao dịch chờ 27-63 block mới vào chain — offer đã hết hạn hay đã bị ví khác dùng — mất 1,17-1,27 FLOP phí mỗi lần; lần mở được
// thường chờ 7-8 block. Quá hạn chain tự bỏ giao dịch, không mất phí. Offer không sống hết hạn đó thì không ký.
// 27/12: chain nghẽn, block lấy giao dịch sắp hết hạn trước nên giao dịch 32 block chờ gần đủ 32 block, trong lúc đó ví khác chen
// vào dùng mất offer. Đo 16.900 lần mở của mọi ví trên cùng 1.039 miner: hạn 32 trùng offer 26%%, hạn 16 chỉ 3%%. Dùng 16 khi phần
// đối soát của SDK (chỉ nhận 32 và 64) đã vá đủ hai chỗ và block chốt không trễ quá 5 block; không thì 32 như trước.
globalThis[Symbol.for("flop.openEra")] = (tx, period, birth, best) => {
  if (period !== 64n || !/^openChannel/.test(String(tx?.method?.method))) return period;
  const ok = globalThis[Symbol.for("flop.eraJournalOk")] && globalThis[Symbol.for("flop.eraProofOk")];
  const life = ok && typeof best === "bigint" && best - birth <= 5n ? 16n : 32n;
  for (const a of tx.method.args ?? []) {
    const expiry = a?.toJSON?.()?.expiry;
    if (expiry != null && BigInt(expiry) < birth + life) {
      process.stderr.write("[open-era] offer của miner chỉ còn " + (BigInt(expiry) - birth) + " block — không ký, không mất phí\\n");
      throw new Error("the miner offer is about to expire; not signing");
    }
  }
  process.stderr.write("[open-era] giao dịch mở kênh chỉ có hiệu lực " + life + " block\\n");
  return life;
};
globalThis[Symbol.for("flop.openTip")] = (tx, atoms) => {
  const say = (m) => process.stderr.write("[priority] " + m + "\\n");
  if (!/^openChannel/.test(String(tx?.method?.method))) return {};
  if (!globalThis[Symbol.for("flop.openTipOk")]) return say("phần đối soát của SDK chưa vá được — ký với phí ưu tiên 0"), {};
  say("ký mở kênh với phí ưu tiên " + Number(atoms) / 1e18 + " FLOP");
  return { tip: atoms };
};
const TRIES = Math.min(6, Number(String(process.env.FLOP_MINER_RETRIES || "0").replace(/[^0-9]/g, "")) || 0);
if (TRIES > 0) {
  // Miner hỏng chớp nhoáng (502, đứt kết nối, backend lỗi): gửi lại vài lần thay vì để SDK bỏ phiên / bỏ kênh ngay.
  const WAIT = [2000, 4000, 8000];
  const FAST = Math.min(TRIES, 3);              // các yêu cầu ngoài lượt hỏi (info, open, ack, close): như trước
  // 31/12 (chủ ví chốt bảng): lỗi tạm gửi lại 6 lần trong ~4 phút, GPU bận 20 lần trong ~9 phút, quá giờ xử lý / Cloudflare 524 một lần,
  // im lặng thì chờ 10 phút. Mỗi loại tính giờ từ lần lỗi ĐẦU của loại đó.
  const WINDOW = Number(process.env.FLOP_MINER_RETRY_WINDOW_MS) || 240000;
  const BUSY_WINDOW = Number(process.env.FLOP_MINER_BUSY_WINDOW_MS) || 540000, BUSY_TRIES = 20;
  const SILENT = Number(process.env.FLOP_TURN_SILENT_MS) || 0;
  const ADMIT = Number(process.env.FLOP_ADMIT_WAIT_MS) || 480000, ADMIT_EVERY = 15000, TURN_MAX = 900000;
  const TEMP_WAIT = [2000, 8000, 20000, 40000, 60000, 90000], BUSY_WAIT = [3000, 5000, 10000, 20000, 30000];
  // Mốc không được vượt: giờ đóng kênh của phiên và hạn kênh trên chain (1,4 s/block là nhanh nhất từng đo), để các lượt đã xong vẫn
  // kịp quyết toán. Chưa biết thì không chặn.
  let channelUntil = Infinity;
  const until = () => Math.min(channelUntil, (Number(process.env.FLOP_SETTLE_UNTIL_MS) || Infinity) - 30000);
  const say = (m) => process.stderr.write("[miner-retry] " + String(m).replace(/[\\r\\n]+/g, " ").slice(0, 300) + "\\n");
  const pause = (i) => new Promise((r) => setTimeout(r, WAIT[Math.min(i, WAIT.length - 1)]));
  const codeOf = (e) => String(e?.cause?.code || e?.code || "");
  const NOT_SENT = /^(ECONNREFUSED|ENOTFOUND|EAI_AGAIN|EHOSTUNREACH|ENETUNREACH|UND_ERR_CONNECT_TIMEOUT)$/;   // chưa gửi được byte nào
  const DROPPED = /^(ECONNRESET|EPIPE|UND_ERR_SOCKET)$/;
  const PATHS = /\\/session\\/(info-proof|info|open|ack|checkpoint|close|turn)$/;
  const realFetch = globalThis.fetch;
  // Yêu cầu tới miner ký kèm mã (challenge) của tiến trình miner và số dùng một lần. SDK chỉ lấy mã lúc vào kênh: 31/12 kênh 0x5c696269
  // chạy tốt 15 lượt thì /session/ack trả 401 (miner đổi mã, vd. khởi động lại) và SDK bỏ cả kênh. 401 = bị chặn ở cổng, chưa xử lý gì: lấy
  // mã mới, đối chiếu lại danh tính miner, ký lại rồi gửi đúng yêu cầu đó. Gửi lại vì lỗi khác cũng ký mới (số cũ có thể đã bị dùng).
  const AUTH = new Map(), AUTH_WAIT = [0, 3000, 10000, 20000, 40000];
  globalThis[Symbol.for("flop.auth")] = (sign, renew) => {
    AUTH.set(sign("GET", "/session/info", "")["x-flop-channel"], { sign, renew, busy: null });
    return sign;
  };
  const resign = (auth, path, init) => {
    const headers = new Headers(init.headers);
    for (const [k, v] of Object.entries(auth.sign(init.method ?? "GET", path, init.body ?? ""))) headers.set(k, v);
    return { ...init, headers };
  };
  const send = async (input, init, what, path, auth) => {
    let res = await realFetch(input, init);
    for (let i = 0; res.status === 401 && i < AUTH_WAIT.length; i++) {
      if (AUTH_WAIT[i]) await new Promise((r) => setTimeout(r, AUTH_WAIT[i]));
      if (init.signal?.aborted || (what !== "close" && Date.now() + 60000 > until())) break;
      try {
        await (auth.busy ??= auth.renew().finally(() => { auth.busy = null; }));
      } catch (e) {
        const msg = String(e?.message ?? e);
        say("miner từ chối chữ ký ở /session/" + what + " (401), chưa xin lại được mã: " + msg.replace(/https?:\\/\\/[^/ ]+/g, "").slice(0, 120));
        if (/no longer matches/.test(msg)) break;
        continue;
      }
      const next = await realFetch(input, resign(auth, path, init));
      await res.body?.cancel().catch(() => {});
      res = next;
      if (res.status !== 401) say("miner đổi mã phiên (401 ở /session/" + what + ") — đã ký lại, phiên chạy tiếp");
    }
    return res;
  };
  globalThis.fetch = async (input, init) => {
    let path = "";
    try { path = new URL(typeof input === "string" ? input : input.url ?? String(input)).pathname; } catch { /* không phải URL miner */ }
    const what = PATHS.exec(path)?.[1];
    if (!what || (init?.body != null && typeof init.body !== "string")) return realFetch(input, init);
    const auth = init?.headers && AUTH.get(new Headers(init.headers).get("x-flop-channel"));
    const own = auth && !(what === "info");       // /session/info có chữ ký là chính bước xin lại mã
    const signed = what === "turn" ? "/session/turn" : path;
    if (what === "turn") return own ? send(input, init, what, signed, auth) : realFetch(input, init);
    // ack / checkpoint hỏng cũng làm mất cả kênh như lượt hỏi: thử lại như lỗi tạm của lượt hỏi.
    const long = own && (what === "ack" || what === "checkpoint"), most = long ? TRIES : FAST, began = Date.now();
    for (let i = 0; ; i++) {
      let res, err;
      const req = own && i > 0 ? resign(auth, signed, init) : init;
      try { res = own ? await send(input, req, what, signed, auth) : await realFetch(input, req); } catch (e) { err = e; }
      // close đứt giữa chừng: miner có thể ĐANG settle, SDK tự chờ kết quả trên chain — chỉ gửi lại khi chắc chắn chưa gửi.
      const again = err ? NOT_SENT.test(codeOf(err)) || (what !== "close" && DROPPED.test(codeOf(err)))
        : [502, 503, 504].includes(res.status);
      if (again && i < most && !init?.signal?.aborted && (!long || (Date.now() - began < WINDOW && Date.now() + 60000 < until()))) {
        say("miner lỗi ở /session/" + what + " (" + (err ? codeOf(err) : "HTTP " + res.status) + ") — kết nối lại " + (i + 1) + "/" + most);
        await (long ? new Promise((r) => setTimeout(r, TEMP_WAIT[Math.min(i, TEMP_WAIT.length - 1)])) : pause(i));
        if (!init?.signal?.aborted) { await res?.body?.cancel().catch(() => {}); continue; }
      }
      if (err) throw err;
      if (what === "close" && [502, 503, 504].includes(res.status)) {
        // 30/12: miner 5Ci8KZWN trả 502 ở /session/close 3 lần, SDK coi là từ chối và bỏ kênh ngay (13 lượt, cọc 4 FLOP).
        // 502/503/504 là cổng của miner trả, không phải miner từ chối: miner có thể đã nhận claim và đang settle (settle
        // chạy cả phút khi chain nghẽn). Báo SDK là "hết giờ" -> SDK chờ kênh đóng trên chain (tới 600 s) rồi mới bỏ kênh.
        await res.body?.cancel().catch(() => {});
        say("miner vẫn lỗi ở /session/close (HTTP " + res.status + ") — chờ miner quyết toán trên chain trước khi bỏ kênh");
        throw Object.assign(new Error("miner /session/close → HTTP " + res.status + " (gateway)"), { name: "TimeoutError" });
      }
      return res;
    }
  };
  // Lượt hỏi: SDK bỏ cả kênh sau MỘT lỗi, nên gửi lại ở đây, trước khi SDK thấy lỗi (chữ ký yêu cầu được ký mới mỗi lần).
  // Chỉ khi chưa nhận chunk nào. Không trả tiền hai lần: SDK chỉ ký cho biên nhận khớp đúng thứ tự lượt; miner đã chạy
  // xong lượt mà mất câu trả lời thì từ chối / biên nhận lệch -> kênh bị bỏ như trước đây.
  // 429 "GPU bận" (gpu_busy / turn_queue_timeout): miner chưa chạy lượt, số thứ tự lượt không đổi (24/12: gửi lại cùng lượt
  // là xong, 2/2 lần). Vẫn bận khi hết hạn thử: đã có lượt xong thì báo SDK "bị từ chối trước khi chạy" — SDK giữ kênh, agent
  // giả dừng, CLI đóng kênh và quyết toán các lượt đã xong (trước đây bỏ cả kênh: 7 lượt, cọc 1 FLOP).
  const BUSY = /\\/session\\/turn \\u2192 429 .*(gpu_busy|turn_queue_timeout)/;
  // Miner chính thức tự cắt lượt ở 240 s ("inference deadline exceeded") và chỉ ghi nhận lượt sau khi chạy xong: gửi lại cùng lượt được.
  // 30-31/12: hai lượt đầu hỏng kiểu này (4,97 và 3,9 FLOP) vì báo lỗi trễ hơn hạn gửi lại cũ. 524: Cloudflare cắt trước miner.
  const LATE = /\\/session\\/turn \\u2192 (500 .*deadline exceeded|524 )/;
  globalThis[Symbol.for("flop.minerRetry")] = (Transport, Rejected) => {
    const serve = Transport.prototype.serveTurn;
    Transport.prototype.serveTurn = async function (input) {
      const t0 = Date.now(), served = this.servedTurns, opts = this.options, onFrame = opts.onFrame, quiet = this.turnTimeoutMs;
      const n = { temp: 0, busy: 0, late: 0 }, since = {};
      let frames = 0, clean = true, lates = 0; // clean: mọi lần thử của lượt này đều là GPU bận hoặc quá giờ xử lý; lates: số lần quá giờ
      opts.onFrame = (f) => { frames += 1; return onFrame?.(f); };
      try {
        for (let i = 0; ; i++) {
          if (SILENT > quiet) this.turnTimeoutMs = Math.max(quiet, Math.min(SILENT, until() - Date.now()));
          try {
            const r = await serve.call(this, input);
            if (i > 0) say("miner đã trả lời lượt " + (served + 1) + " sau " + i + " lần kết nối lại");
            return r;
          } catch (e) {
            const msg = String(e?.message ?? e), code = codeOf(e), now = Date.now();
            const again = NOT_SENT.test(code) || DROPPED.test(code) || e?.name === "MinerTurnError"
              || /\\/session\\/turn \\u2192 (429|500|502|503|504|524) /.test(msg);
            const busy = BUSY.test(msg), kind = busy ? "busy" : LATE.test(msg) ? "late" : "temp";
            const max = busy ? BUSY_TRIES : kind === "late" ? 1 : TRIES;
            clean = clean && kind !== "temp";
            if (kind === "late") lates += 1;
            since[kind] ??= now;
            const spent = n[kind] >= max || (kind !== "late" && now - since[kind] > (busy ? BUSY_WINDOW : WINDOW))
              || now - t0 > TURN_MAX || now + 60000 > until();
            if (!again || frames > 0 || opts.signal?.aborted || spent) {
              // 31/12 (chủ ví chốt): quá giờ HAI lần mà đã có lượt xong thì cũng đóng kênh trả miner: mất cọc nhưng faucet tính là đã chi; trước đây
              // cọc khoá ~2 giờ, lấy lại tốn ~1,5 FLOP phí. Miner từ chối đóng thì SDK bỏ kênh như cũ. Quá giờ một lần rồi báo bận tới hết hạn,
              // hay phiên không còn giờ để gửi lại, cũng đóng: trước đây bỏ kênh, mất cả các lượt đã xong.
              if (!clean || served === 0 || frames > 0 || opts.signal?.aborted || !Rejected) throw e;
              this.servedTurns = served;
              say("miner " + (lates ? "quá giờ " + lates + " lần" : "bận GPU") + ", " + Math.round((now - t0) / 1000) + " s ở lượt " + (served + 1)
                + " — đóng kênh, quyết toán " + served + " lượt đã xong");
              throw new Rejected(429, "enough work for this session: " + (lates ? "miner timed out (TimeoutError: session inference deadline exceeded)" : "miner GPU busy")
                + ", " + served + " turns done");
            }
            this.servedTurns = served;
            const waits = busy ? BUSY_WAIT : TEMP_WAIT, ms = waits[Math.min(n[kind], waits.length - 1)];
            n[kind] += 1;
            say("lượt " + (served + 1) + " lỗi (" + msg.replace(/https?:\\/\\/[^/ ]+/g, "").slice(0, 140) + (code ? " " + code : "")
              + ") — kết nối lại " + n[kind] + "/" + max);
            await new Promise((ok) => setTimeout(ok, ms));
          }
        }
      } finally {
        opts.onFrame = onFrame;
        this.turnTimeoutMs = quiet;
      }
    };
  };
  // Kênh đã mở (cọc đã khoá) mà miner chưa cho vào: SDK bỏ kênh sau MỘT lỗi. Xin lại mỗi 15 giây, tối đa 8 phút; chỉ thôi ngay khi
  // miner trả lời bằng danh tính khác.
  globalThis[Symbol.for("flop.admit")] = async (connect, maxDuration) => {
    const t0 = Date.now(), blocks = Number(maxDuration);
    if (blocks > 0) channelUntil = t0 + blocks * 1400 - 600000;
    for (let i = 0; ; i++) {
      try {
        const r = await connect();
        if (i > 0) say("miner đã cho vào kênh sau " + i + " lần xin lại, " + Math.round((Date.now() - t0) / 1000) + " s");
        return r;
      } catch (e) {
        const msg = String(e?.message ?? e), now = Date.now();
        if (/no longer matches/.test(msg) || now - t0 + ADMIT_EVERY > ADMIT || now + 60000 > until()) throw e;
        if (i %% 4 === 0) say("miner chưa cho vào kênh (" + msg.replace(/https?:\\/\\/[^/ ]+/g, "").slice(0, 140) + ") — xin lại mỗi 15 giây");
        await new Promise((ok) => setTimeout(ok, ADMIT_EVERY));
      }
    }
  };
  // fetch của Node tự cắt khi chờ header quá 300 s: im lặng 10 phút thì phải nới, hạn thật vẫn là turnTimeoutMs của SDK.
  if (SILENT > 300000) {
    try {
      // Node 26 (image CLI): fetch dùng dispatcher .2, còn .1 chỉ là lớp bọc quanh nó cho bản undici cũ (31/12: bản đầu dựng nhầm lớp bọc nên lỗi).
      const [k1, k2] = [1, 2].map((n) => Symbol.for("undici.globalDispatcher." + n));
      if (!globalThis[k1] && !globalThis[k2]) await realFetch("data:,");
      const old = globalThis[k2] ?? globalThis[k1], Wrap = globalThis[k1]?.constructor;
      const next = new old.constructor({ headersTimeout: SILENT + 60000, bodyTimeout: SILENT + 60000 });
      const first = !Wrap || Wrap === old.constructor ? next : new Wrap(next);
      if (globalThis[k2]) globalThis[k2] = next;
      if (globalThis[k1]) globalThis[k1] = first;
      say("fetch chờ im lặng tới " + SILENT / 1000 + " s");
    } catch (e) { say("không nới được hạn chờ của fetch (" + (e?.message ?? e) + ")"); }
  }
}
try {
  const { register } = await import("node:module");
  register("./%s", import.meta.url);
} catch (e) {
  process.stderr.write("[fee-ceiling] không cài được hook: " + (e && e.message) + "\\n");
}
""" % FEE_HOOK_LOADER
_FEE_HOOK_LOADER = """const X = String(process.env.FLOP_MAX_FEE_MULTIPLIER || "").replace(/[^0-9]/g, "");
const T = String(process.env.FLOP_TURN_TIMEOUT_MS || "").replace(/[^0-9]/g, "");
const R = Number(String(process.env.FLOP_MINER_RETRIES || "").replace(/[^0-9]/g, "")) > 0;
const FH = Number(String(process.env.FLOP_FRESH_HEAD_WAIT_MS || "").replace(/[^0-9]/g, "")) > 0;
const HR = /const head = await api\\.rpc\\.chain\\.getFinalizedHead\\(\\);\\s*await assertFinalizedHeadFresh\\(api, head, Date\\.now\\(\\), eraPeriod\\);(?=\\s*const finalized\\b)/;
const HL = /const eraBirth = checkpoint\\?\\.height \\?\\? finalized;/;
// Hai chỗ SDK đối chiếu hạn giao dịch với 32/64 block: sổ phí (bằng chứng hết hạn) và đối soát block chốt. Thêm 16.
const HJ = /!\\["32", "64"\\]\\.includes\\(entry\\.eraPeriod\\)/;
const HK = /!\\[32n, 64n\\]\\.includes\\(period\\)/;
const HM = /export async function readMinerCapacity\\(/;
// Trước khi ký, SDK chờ miner có chỗ ở block chốt, mỗi giây đọc một lần tới turnTimeoutSeconds lần, không báo gì.
const CW = Number(String(process.env.FLOP_CAP_WAIT_MS || "").replace(/[^0-9]/g, "")) || 0;
const HQ = /(async waitCapacity\\(\\) \\{\\s*)(for \\(let attempt = 0;; attempt\\+\\+\\) \\{[\\s\\S]{0,500}?if \\()(attempt >= this\\.cfg\\.turnTimeoutSeconds)(?=\\))/;
const SB = Number(String(process.env.FLOP_STANDBY_MS || "").replace(/[^0-9]/g, "")) > 0;      // chờ chỗ ở bước ký (flop.freshHead)
const SU = Number(process.env.FLOP_SETTLE_UNTIL_MS) > 0;
const HS = /(async settleAllowed\\(live\\) \\{[\\s\\S]{0,160}?attempt <= )(this\\.cfg\\.turnTimeoutSeconds)(;[\\s\\S]{0,900}?)(if \\(gn <= cap \\* min\\(elapsed, channel\\.maxDuration\\)\\))/;
// Không offer nào vừa (vd. hạn mức miner x thời hạn offer < một lượt đề dài) thì LongSession tự mở kênh KHÔNG cần offer:
// miner thường không phục vụ, cọc khoá tới khi hết hạn. FLOP_DIRECT_VIA=offer thì dừng ở đó, trước khi ký.
const HP = /(?=if \\(live\\.session\\.aggregateGn\\(\\) \\+ worstGn > settleableAllowance\\()/;
const HN = /live\\.retire = next\\.reason;/;
const HG = /(?=const live = await this\\.servable\\(worstGn\\);)/;
const OO = process.env.FLOP_OFFER_ONLY === "1";
const HB = /(else \\{\\s*)(if \\(!this\\.rt\\.unconsented\\))/;
// Tip cho miner: mức cọc mở kênh tối thiểu của SDK (cfg.minChannelPlanck, CLI không có tham số đặt).
const OA = String(process.env.FLOP_OPEN_ATOMS || "").replace(/[^0-9]/g, "");
const HO = /(const openingMinimum = max\\(worst, )cfg\\.minChannelPlanck \\?\\? 0n(?=\\);)/;
// Phí ưu tiên cho chain ở giao dịch mở kênh. SDK ký với 0 và khi đối soát coi phí khác 0 là bằng chứng sai: vá CẢ HAI.
// Chỉ ký kèm phí khi phần đối soát đã vá (cờ flop.openTipOk), nếu không thì ký như SDK.
const OP = String(process.env.FLOP_OPEN_PRIORITY_ATOMS || "").replace(/[^0-9]/g, "").replace(/^0+/, "");
const HI = /(const options = \\{ nonce: accountNonce\\.toString\\(\\), blockHash: checkpoint \\? eraHash : head, era)( \\};)/;
const HE = /atoms\\(tx\\.tip\\) !== 0n/;
const HF = /atoms\\(tip\\) !== 0n/;
// Xin lại offer khi offer cũ hết hạn (flop.freshOffer).
const OW = Number(String(process.env.FLOP_OFFER_WAIT_MS || "").replace(/[^0-9]/g, "")) > 0;
const HW = /requested = await this\\.rt\\.requestOffer\\(\\);/;
const HT = /^(?:export\\s+)?class HttpSessionTransport\\s*\\{/m;
const HC = /await (this\\.rt\\.connect\\(channelId, key, info, \\(frame\\) => this\\.frame\\(frame\\)\\))/;
// Mã phiên của miner: cho phép xin lại khi miner trả 401 (flop.auth ở hook chính).
const HX = /const challenge = (?=probe\\.headers\\.get\\("x-flop-session-challenge"\\);)/;
const HY = /(channel info no longer matches the proven miner identity"\\);\\s*)return headers;/;
const RE = /(DEFAULT_SDK_MAX_FEE_MULTIPLIER_RAW\\s*=\\s*)50n(\\s*\\*\\s*FEE_MULTIPLIER_SCALE)/g;
const RT = /((?:DEFAULT_TURN_TIMEOUT_MS\\s*=|new HttpSessionTransport\\(\\s*endpoint\\s*,)\\s*)60_?000\\b/g;
export async function load(url, context, nextLoad) {
  const r = await nextLoad(url, context);
  if ((!X && !T && !R && !FH && !SU && !OO && !OA && !OW && !OP && !CW) || r.source == null) return r;
  let src = typeof r.source === "string" ? r.source : Buffer.from(r.source).toString("utf8");
  const where = url.split("/").slice(-2).join("/");
  let hit = false;
  if (X && RE.test(src)) {
    RE.lastIndex = 0;
    src = src.replace(RE, "$1" + X + "n$2");
    process.stderr.write("[fee-ceiling] trần hệ số phí " + X + "x (thay 50x) trong " + where + "\\n");
    hit = true;
  }
  RE.lastIndex = 0;
  if (T && RT.test(src)) {
    RT.lastIndex = 0;
    src = src.replace(RT, "$1" + T);
    process.stderr.write("[turn-timeout] chờ câu trả lời mỗi lượt " + T + " ms (thay 60000) trong " + where + "\\n");
    hit = true;
  }
  RT.lastIndex = 0;
  if (FH && HR.test(src)) {
    src = src.replace(HR, 'const head = await globalThis[Symbol.for("flop.freshHead")](api, (h) => assertFinalizedHeadFresh(api, h, Date.now(), eraPeriod), tx);');
    process.stderr.write("[fresh-head] bật trong " + where + "\\n");
    hit = true;
  }
  if (FH && HL.test(src)) {
    src = src.replace(HL, '$&\\n    if (!checkpoint) eraPeriod = globalThis[Symbol.for("flop.openEra")](tx, eraPeriod, eraBirth, typeof best === "bigint" ? best : undefined);');
    process.stderr.write("[open-era] bật trong " + where + "\\n");
    hit = true;
  }
  if (FH && HJ.test(src)) {
    src = src.replace(HJ, '!["16", "32", "64"].includes(entry.eraPeriod)') + "\\n;globalThis[Symbol.for('flop.eraJournalOk')] = true;\\n";
    process.stderr.write("[open-era] sổ phí bật trong " + where + "\\n");
    hit = true;
  }
  if (FH && HK.test(src)) {
    src = src.replace(HK, "![16n, 32n, 64n].includes(period)") + "\\n;globalThis[Symbol.for('flop.eraProofOk')] = true;\\n";
    process.stderr.write("[open-era] đối soát bật trong " + where + "\\n");
    hit = true;
  }
  if (FH && HM.test(src)) {
    src += "\\n;globalThis[Symbol.for('flop.minerCapacity')] = readMinerCapacity;\\n";
    process.stderr.write("[fresh-head] kiểm chỗ trống bật trong " + where + "\\n");
    hit = true;
  }
  if (CW && HQ.test(src)) {
    src = src.replace(HQ, "$1" + (SB ? "const full = await this.rt.capacity(this.cfg.miner);\\n"
      + '        if (full && !full.fits && full.reason !== "no_cap" && full.rate > 0n && full.cap > 0n) return { ...full, fits: true };\\n        ' : "")
      + "const capUntil = Date.now() + " + CW + ";\\n        $2$3 || Date.now() >= capUntil");
    process.stderr.write("[fresh-head] chờ miner có chỗ tối đa " + CW / 1000 + " s bật trong " + where + "\\n");
    hit = true;
  }
  if (SU && HS.test(src)) {
    const read = "await this.rt.channel(live.channelId)";
    const safe = (extra) => 'await globalThis[Symbol.for("flop.settleRead")](() => this.rt.channel(live.channelId), ' + extra + ")";
    const whole = src.match(HS)[3].includes(read);
    src = src.replace(HS, (_, a, limit, body, test) => a + 'globalThis[Symbol.for("flop.settleLimit")](' + limit + ")"
      + body.replace(read, () => 'await globalThis[Symbol.for("flop.settleView")](() => this.rt.channel(live.channelId), gn)') + 'await globalThis[Symbol.for("flop.settleNote")](gn, cap, elapsed, this.rt.blockMs);\\n            ' + test);
    // Sau khi miner nhận lệnh đóng: đọc chain lỗi thì đọc lại (tối đa 9 phút nữa) chứ không ghi "kết quả không rõ".
    src = src.replace(/(async closedAtFinality\\([\\s\\S]{0,200}?)await this\\.rt\\.channel\\(live\\.channelId\\)/, (_, a) => a + '(globalThis[Symbol.for("flop.closeLate")](attempt), ' + safe(540000) + ")");
    // Kênh không nhận thêm lượt được nữa: SDK đóng kênh ngay trong lượt hỏi rồi đòi mở kênh MỚI (vượt ngân sách một kênh).
    // Báo cho agent con dừng, để CLI đóng kênh này như bình thường.
    if (HP.test(src) && HN.test(src)) {
      src = src.replace(HP, 'if (await globalThis[Symbol.for("flop.tooLong")](live, this.rt))\\n            return { reason: "another turn could not settle before the session ends" };\\n        ')
        .replace(HN, () => 'throw new Error("enough work for this session: " + next.reason);');
      process.stderr.write("[settle-wait] giới hạn việc bật trong " + where + "\\n");
    }
    if (HG.test(src)) {
      src = src.replace(HG, 'globalThis[Symbol.for("flop.guardReads")](this);\\n        ');
      process.stderr.write("[settle-wait] đọc lại RPC trong lượt bật trong " + where + "\\n");
    }
    if (whole) process.stderr.write("[settle-wait] bật trong " + where + "\\n");
    hit = true;
  }
  if (OO && HB.test(src)) {
    src = src.replace(HB, '$1if (true) throw new Error("no miner-signed offer fits this session; bare open is off (" + globalThis[Symbol.for("flop.offerWhy")]?.(() => [listed, offers, block, rate, worstGn, cfg.maxChannelPlanck]) + ")");\\n            $2');
    process.stderr.write("[offer-only] bật trong " + where + "\\n");
    hit = true;
  }
  if (OW && HW.test(src)) {
    src = src.replace(HW, 'requested = await globalThis[Symbol.for("flop.freshOffer")](() => this.rt.requestOffer(), listed, block, () => this.rt.finalizedBlock());');
    process.stderr.write("[fresh-offer] bật trong " + where + "\\n");
    hit = true;
  }
  if (OA && HO.test(src)) {
    src = src.replace(HO, "$1" + OA + "n");
    process.stderr.write("[tip] bật trong " + where + "\\n");
    hit = true;
  }
  if (OP && HI.test(src)) {
    src = src.replace(HI, '$1, ...globalThis[Symbol.for("flop.openTip")]?.(tx, "' + OP + '")$2');
    process.stderr.write("[priority] bật trong " + where + "\\n");
    hit = true;
  }
  if (OP && HE.test(src) && HF.test(src)) {
    src = src.replace(HE, '(atoms(tx.tip) !== 0n && !(entry.kind === "open" && atoms(tx.tip) === ' + OP + 'n))')
      .replace(HF, "atoms(tip) !== atoms(tx.tip)") + "\\n;globalThis[Symbol.for('flop.openTipOk')] = true;\\n";
    process.stderr.write("[priority] đối soát bật trong " + where + "\\n");
    hit = true;
  }
  if (R && HC.test(src)) {
    src = src.replace(HC, 'await globalThis[Symbol.for("flop.admit")](() => $1, opened.maxDuration)');
    process.stderr.write("[miner-retry] xin vào kênh bật trong " + where + "\\n");
    hit = true;
  }
  if (R && HX.test(src) && HY.test(src)) {
    src = src.replace(HX, "let challenge = ").replace(HY, (_, a) => a + `if (typeof headers === "function") globalThis[Symbol.for("flop.auth")]?.(headers, async () => {
        const again = await fetchImpl(endpoint.replace(/\\\\/$/, "") + "/session/info", { signal: AbortSignal.timeout(20000), redirect: "error", credentials: "omit" });
        const fresh = again.headers.get("x-flop-session-challenge");
        await again.body?.cancel();
        if (again.status !== 401 || !/^[0-9a-f]{64}$/.test(fresh ?? "")) throw new Error("miner has no channel authentication challenge");
        challenge = fresh;
        const now = await fetchMinerSessionInfo(endpoint, headers("GET", "/session/info", ""), AbortSignal.timeout(20000), fetchImpl);
        if (now.minerAddress !== expected.minerAddress || !u8aEq(now.enclaveKey, expected.enclaveKey) || !now.modelIdentity
            || !u8aEq(modelIdentityHash(now.modelIdentity), modelIdentityHash(expected.modelIdentity)))
            throw new Error("channel info no longer matches the proven miner identity");
    });
    return headers;`);
    process.stderr.write("[miner-retry] xin lại mã phiên bật trong " + where + "\\n");
    hit = true;
  }
  if (R && HT.test(src)) {
    src += "\\n;globalThis[Symbol.for('flop.minerRetry')]?.(HttpSessionTransport, typeof MinerTurnRejectedError === 'function' ? MinerTurnRejectedError : null);\\n";
    process.stderr.write("[miner-retry] bật trong " + where + "\\n");
    hit = true;
  }
  return hit ? { ...r, source: src } : r;
}
"""


FEE_HIGH_BACKOFF_SEC = 300      # hệ số phí chain vượt trần: nghỉ chung chừng này rồi đọc lại (HTTPS)


def max_fee_multiplier() -> int:
    """FLOP_DIRECT_MAX_FEE_MULTIPLIER (mặc định 80): trần hệ số phí của chain mà CLI chấp nhận khi MỞ phiên. SDK mặc định
    50x (từ runtime 1014049) và CLI không có tham số đổi; 12/12 11:11Z testnet ở 51–54x nên mọi phiên bị từ chối
    ("chain fee multiplier 51.3x exceeds ceiling 50x"). 0 hoặc 50 = để nguyên mặc định của SDK. Kẹp 1..100 (runtime
    tự chặn ở 100x)."""
    v = _env("FLOP_DIRECT_MAX_FEE_MULTIPLIER") or "80"
    try:
        n = int(float(v))
    except ValueError:
        return 80
    return 0 if n in (0, 50) else max(1, min(100, n))


def fee_patch_always() -> bool:
    """FLOP_DIRECT_FEE_PATCH (mặc định 'always'): 'always' = mọi phiên chạy SDK đã vá trần phí ngay lần đầu;
    'fallback' = CLI trần 50x trước, chỉ khi CLI từ chối vì phí > 50x mới chạy lại với SDK vá."""
    return (_env("FLOP_DIRECT_FEE_PATCH") or "always").strip().lower() != "fallback"


def prompt_max_chars() -> int:
    """FLOP_DIRECT_PROMPT_MAX_CHARS (mặc định 24000, kẹp 1000..200000; 20/12: đề 120 KB): độ dài đề tối đa đưa CLI. Trước 16/12 cố định
    4000 ký tự; voucher giờ tính theo compute thật nên đề dài (~3 000 từ ≈ 20 000 ký tự) mới có ích."""
    try:
        return max(1000, min(200000, int(_env("FLOP_DIRECT_PROMPT_MAX_CHARS") or 24000)))
    except ValueError:
        return 24000


def fit_lifetime() -> bool:
    """FLOP_DIRECT_FIT_LIFETIME (mặc định on): phiên cọc cố định thu số token theo THỜI HẠN KÊNH của offer (SDK chỉ hoàn
    kênh khi việc vượt cap x thời hạn kênh), hệ số an toàn FIT_LIFETIME_SAFETY — thay vì mục tiêu settle 300 s x 0.5,
    vốn cắt đề dài + 8192 token xuống vài chục token. off = như cũ."""
    return _env("FLOP_DIRECT_FIT_LIFETIME").lower() not in ("off", "0", "false", "no")


FIT_LIFETIME_SAFETY = 0.7
LONG_MIN_TOKENS = 1024     # đề dài mà miner chỉ kịp ít hơn chừng này token trả lời -> bỏ miner (chậm), không mở phiên vụn


def turn_timeout_ms() -> int:
    """FLOP_DIRECT_TURN_TIMEOUT_MS (mặc định 300000 từ 19/12 — 18/12: 102 lượt 1024 token, trung vị 57 s, p90 173 s, tối đa
    242 s; 600000 để miner treo giữ kênh 10 phút): thời gian CLI chờ miner trả lời mỗi lượt hỏi. SDK cố định 60 000 ms
    (DEFAULT_TURN_TIMEOUT_MS, CLI không có tham số) -> miner bận nhận cọc lớn hay hỏng 'turn 0 timed out after 60000ms'.
    Vá ở MỌI phiên qua hook NODE_OPTIONS. 0 hoặc 60000 = để nguyên SDK. Kẹp 60000..600000."""
    v = _env("FLOP_DIRECT_TURN_TIMEOUT_MS") or "300000"
    try:
        n = int(float(v))
    except ValueError:
        return 300000
    return 0 if n in (0, 60000) else max(60000, min(600000, n))


PRICE_WAIT_SEC = 180               # mọi miner còn lại đều vắng giá: chờ danh mục (đọc lại mỗi phút) tối đa chừng này
OFFER_WAIT_MS = 90_000             # offer cũ hết hạn lúc mở kênh: xin miner ký lại tối đa chừng này (30 block chót của offer cũ ~62 s)
MINER_BUSY_FIRST_MS = 150_000      # lượt ĐẦU mà miner báo GPU bận: chờ thêm chừng này (chưa có lượt nào để quyết toán, bỏ là mất cọc + phí)
MINER_BUSY_WINDOW_MS = 540_000     # miner báo GPU bận: hỏi lại tối đa 20 lần trong chừng này (31/12)
TURN_SILENT_MS = 600_000           # miner im lặng hoàn toàn: chờ chừng này rồi bỏ (hook thu lại khi phiên / kênh sắp hết giờ)
CAP_WAIT_MS = 25_000               # chưa ký mà chỗ vừa thấy đã mất: chờ chừng này (block chốt trễ tới ~16 s) rồi thôi. 02/01 11:50Z
                                   # và 12:49Z: SDK ngồi chờ 5EoCfs2L 504 s và 703 s, bot không canh miner nào khác
STANDBY_SEC = 300                  # chuẩn bị sẵn phiên: mỗi đợt chờ tối đa chừng này rồi kiểm lại miner (info-proof) và hỏi các miner khác
STANDBY_MIN_SEC = 60
STANDBY_MAX_LOSS = 2               # chủ ví chốt 02/01: ký mà không mở được (có thể mất phí) từng này lần trong ngày UTC thì thôi chuẩn bị sẵn
ADMIT_WAIT_MS = 480_000            # đã mở kênh mà miner chưa cho vào: xin lại mỗi 15 giây tối đa chừng này
TURN_RETRY_MAX_MS = 900_000        # một lượt không gửi lại nữa sau chừng này, dù gặp nhiều loại lỗi nối nhau (TURN_MAX của hook)
MINER_RETRY_WINDOW_MS = 240_000    # không gửi lại một lượt đã bắt đầu quá chừng này (SDK chỉ bắt đầu lượt khi kênh còn >= 600 s)


def miner_retries() -> int:
    """FLOP_DIRECT_MINER_RETRIES (mặc định 6, kẹp 0..6; 0 = tắt): số lần kết nối lại cùng một miner khi nó lỗi (502, đứt
    kết nối, backend lỗi) trước khi bỏ phiên. Áp dụng cho info-proof, mở phiên, từng lượt hỏi và đóng kênh."""
    return _int_env("FLOP_DIRECT_MINER_RETRIES", 6, 0, 6)


RPC_LAG_POLL_SEC = 5
RPC_LAG_WORTH_WAITING_SEC = 120     # cũ hơn chừng này = RPC kẹt / đang đồng bộ, chờ vô ích
_RPC_LAG_RE = re.compile(r"lệch (\d+)s")


def rpc_lag_wait_sec() -> int:
    """FLOP_DIRECT_RPC_LAG_WAIT_SEC (mặc định 90, kẹp 0..180; 0 = tắt): block chốt cũ quá 16 s thì chờ block mới tối đa
    chừng này rồi mới bỏ. Dùng ở kiểm RPC trước phiên và ngay trước khi SDK ký (chưa ký/gửi gì nên chờ không mất gì)."""
    return _int_env("FLOP_DIRECT_RPC_LAG_WAIT_SEC", 90, 0, 180)


def wait_rpc_fresh(ready_fn, max_sec: float, *, clock=time.time, log=print) -> str:
    """Gọi `ready_fn()` ('' = ổn | lý do); block chốt chỉ hơi cũ thì hỏi lại mỗi RPC_LAG_POLL_SEC giây, tối đa `max_sec`."""
    t0, first, tries = clock(), "", 0
    while True:
        why = ready_fn()
        lag = _RPC_LAG_RE.search(why or "")
        waited = max(clock() - t0, tries * RPC_LAG_POLL_SEC)
        if not lag or int(lag.group(1)) > RPC_LAG_WORTH_WAITING_SEC or waited + RPC_LAG_POLL_SEC > max_sec:
            if first:
                log(f"[direct] chờ block chốt mới: đầu tiên lệch {first}s, sau {waited:.0f}s "
                    + ("đủ mới — tiếp tục" if not why else "vẫn chưa dùng được"))
            return why
        first = first or lag.group(1)
        tries += 1
        _sleep(RPC_LAG_POLL_SEC)


def _write_sdk_hook(workdir: str) -> bool:
    try:
        slots = os.path.join(workdir, "sign-slots")      # các CLI song song xếp hàng ký qua thư mục này
        os.makedirs(slots, exist_ok=True)
        os.chmod(slots, 0o777)                           # container CLI có thể chạy bằng user khác
        for fname, body in ((FEE_HOOK_FILE, _FEE_HOOK_MAIN), (FEE_HOOK_LOADER, _FEE_HOOK_LOADER)):
            path = os.path.join(workdir, fname)
            if not os.path.exists(path):          # phiên song song đang đọc: không ghi lại
                with open(path, "w", encoding="utf-8") as f:
                    f.write(body)
    except OSError:
        return False
    return True


def turn_timeout_env(workdir: str, cli_dir: str) -> dict:
    """Biến môi trường để hook nâng thời gian chờ mỗi lượt của SDK ở mọi phiên. {} khi để nguyên 60 s."""
    n = turn_timeout_ms()
    if not n or not _write_sdk_hook(workdir):
        return {}
    return {"NODE_OPTIONS": f"--import={cli_dir.rstrip('/')}/{FEE_HOOK_FILE}", "FLOP_TURN_TIMEOUT_MS": str(n)}


def fee_ceiling_env(workdir: str, cli_dir: str) -> dict:
    """Ghi hook ESM vào workdir (CLI thấy nó ở cli_dir) và trả biến môi trường để `node` nạp hook trước CLI: hook đổi
    hằng 50x của SDK thành trần đã đặt khi nạp module. {} khi để nguyên mặc định."""
    n = max_fee_multiplier()
    if not n or not _write_sdk_hook(workdir):
        return {}
    return {"NODE_OPTIONS": f"--import={cli_dir.rstrip('/')}/{FEE_HOOK_FILE}", "FLOP_MAX_FEE_MULTIPLIER": str(n)}


def cli_rpc() -> str:
    """FLOP_DIRECT_CLI_RPC (wss://…): RPC mà CLI dùng thay RPC mặc định của --network (CLI `--rpc`). 12/12: RPC chính thức
    testnet.flop.network tụt ~1 600 s so với chain trong khi PublicNode chỉ ~3 s -> SDK từ chối ký mọi lệnh chi (lệch
    > 16 s). Trống / không phải wss -> '' (CLI dùng RPC mặc định của mạng)."""
    v = _env("FLOP_DIRECT_CLI_RPC")
    return v if v.startswith("wss://") else ""


def cli_rpc_args() -> list:
    v = cli_rpc()
    return ["--rpc", v] if v else []


def recover_rpc(network: str) -> str:
    v = _env("FLOP_DIRECT_RECOVER_RPC")
    if v.startswith("wss://"):
        return v
    return cli_rpc() or RECOVER_RPC.get(network, "")


class CatalogStore:
    """Danh mục gateway bot tự đọc lại đều trong lúc chạy, ghi ra tệp cho CLI dùng khi gateway hỏng lúc mở phiên (24/12:
    40/90 lần mở hỏng vì danh mục, trong khi bot tự đọc được ở mọi lượt). Giá của miner hết hạn sau ~2 phút nên hay vắng:
    giữ dòng giá thấy gần nhất tới KEEP_SEC kèm giờ thấy; hook SDK tự xét tuổi. Chỉ dữ liệu công khai, không ký gì."""
    FILE = "catalog.json"
    EVERY_SEC, KEEP_SEC = 60, 30 * 60
    PRICED_SEC = 8 * 60              # hook SDK nhận giá thấy trong 10 phút (SNAP_PRICE_MS); trừ thời gian khởi động CLI

    def __init__(self, fetch, clock=time.time):
        self.fetch, self.clock = fetch, clock
        self._merged, self._old, self._path, self._models = None, {}, None, None
        self._read = None                                    # lần đọc được gần nhất
        self._lock, self._stop, self._thread = threading.Lock(), threading.Event(), None
        self.tries, self.good = 0, 0

    def note(self, rows) -> None:
        """Nhận một bản danh mục vừa đọc được."""
        if not isinstance(rows, list) or not rows:
            return
        at = self.clock()
        with self._lock:
            for r in rows:
                for x in self._sources(r):
                    self._old.setdefault(str(r.get("id")), {})[str(x["miner_address"])] = (at, x, r)
            self._old = {mid: keep for mid, seen in self._old.items()
                         if (keep := {a: v for a, v in seen.items() if at - v[0] <= self.KEEP_SEC})}
            self._merged = self._merge(rows)
            self._read = at
        self._write()

    @staticmethod
    def _sources(row) -> list:
        xf = row.get("x-flop") if isinstance(row, dict) and isinstance(row.get("x-flop"), dict) else {}
        srcs = xf.get("price_sources")
        return [x for x in srcs if isinstance(x, dict) and x.get("miner_address")] if isinstance(srcs, list) else []

    def rows(self):
        """Bản mới nhất, bù dòng giá (và model) vừa vắng mặt; None khi chưa đọc được lần nào."""
        return self._merged

    def priced(self, model: str, miner: str):
        """CLI có tìm được giá của miner này không: True | False (chắc chắn vắng) | None (không biết: chưa đọc được, bản đọc
        đã cũ, hoặc danh mục đang không có model). False thì xin offer chỉ tổ giữ chỗ rồi để offer hết hạn."""
        with self._lock:
            read, seen, at = self._read, dict(self._old.get(model) or {}), self.clock()
        if read is None or at - read > self.PRICED_SEC or not seen:
            return None
        return any(at - v[0] <= self.PRICED_SEC and fg.same_account(a, miner) for a, v in seen.items())

    def _merge(self, rows) -> list:
        out, left = [], dict(self._old)
        for r in rows:
            gone = left.pop(str(r.get("id")), {}) if isinstance(r, dict) else {}
            have = {str(x["miner_address"]) for x in self._sources(r)}
            add = [v[1] for a, v in gone.items() if a not in have]
            if add:
                xf = r["x-flop"] if isinstance(r.get("x-flop"), dict) else {}
                r = {**r, "x-flop": {**xf, "price_sources": [*self._sources(r), *add]}}
            out.append(r)
        for seen in left.values():                           # cả model vắng: dùng dòng model thấy gần nhất
            r = max(seen.values(), key=lambda v: v[0])[2]
            out.append({**r, "x-flop": {**r["x-flop"], "price_sources": [v[1] for v in seen.values()]}})
        return out

    def _write(self) -> None:
        path, models = self._path, self._models
        if not path or not self.rows():
            return
        rows = [r for r in self.rows() if isinstance(r, dict) and (not models or r.get("id") in models)]
        with self._lock:
            seen = {str(r.get("id")): {a: int(v[0] * 1000) for a, v in self._old.get(str(r.get("id")), {}).items()} for r in rows}
        tmp = f"{path}.{secrets.token_hex(4)}"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"rows": rows, "seen": seen}, f)
            os.chmod(tmp, 0o644)
            os.replace(tmp, path)                            # CLI trong container không bao giờ đọc phải tệp dở
        except OSError:
            pass

    def attach(self, work: str, models=None) -> bool:
        """Bắt đầu ghi vào thư mục phiên. -> đã có danh mục để dùng chưa."""
        self._path, self._models = os.path.join(work, self.FILE), set(models or ())
        self._write()
        return os.path.exists(self._path)

    def detach(self) -> None:
        self._path = None

    def _loop(self) -> None:
        while not self._stop.wait(self.EVERY_SEC):
            self.tries += 1
            try:
                self.note(self.fetch())
                self.good += 1
            except Exception:
                pass                                         # giữ bản cũ, lần sau đọc lại

    def start(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()


def catalog_miners(rows, model: str):
    """Từ catalog gateway (/v1/models): địa chỉ miner có giá cho `model` (x-flop.price_sources[].miner_address).
    None = không biết (catalog lỗi / không có model này) -> không lọc."""
    if not isinstance(rows, list) or not model:
        return None
    want = str(model).strip().lower()
    for r in rows:
        if not isinstance(r, dict) or str(r.get("id") or "").strip().lower() != want:
            continue
        xf = r.get("x-flop") if isinstance(r.get("x-flop"), dict) else {}
        srcs = xf.get("price_sources")
        if not isinstance(srcs, list):
            return None
        return [str(x.get("miner_address")) for x in srcs if isinstance(x, dict) and x.get("miner_address")]
    return None


# Lỗi phía miner cho thấy cả NHÀ VẬN HÀNH đang quá tải (18/12: 9 kênh flopmesh m06/m09/m19/m20/m37/m40/m51/m61 hỏng
# lượt đầu "Pre-lock queue deadline"; 7 kênh quantnode m02/m03/m04/m07/m08 "TimeoutError: session …"). Bỏ từng nút
# một thì agent đi lần lượt hết các nút cùng cụm -> tạm bỏ cả cụm (cùng tên miền) OP_HOLD_SEC.
OP_HOLD_ERRORS = ("pre-lock queue deadline", "timeouterror: session")
OP_HOLD_SEC = 3 * 3600
# Lỗi 502 ở một nút có thể chỉ là nút đó khởi động lại -> chỉ nghỉ cả cụm khi OP_502_NODES nút KHÁC NHAU cùng cụm hỏng
# lượt vì 502 trong OP_502_WINDOW_SEC (23/12: thefmdev flop-mining-7/58/8 hỏng lần lượt trong ~35 phút, cọc kẹt cả ba).
# Nghỉ ngắn: cùng cụm vẫn có nút trả tốt (5H5ozpqX).
OP_502_RE = re.compile(r"/session/\S+\s*(?:→|->)\s*502\b")
OP_502_NODES = 2
OP_502_WINDOW_SEC = 30 * 60
OP_502_HOLD_SEC = 30 * 60


def prune_op_502(seen, now: int) -> dict:
    """{cụm: {miner: giờ hỏng 502 gần nhất}} — chỉ giữ các lần còn trong OP_502_WINDOW_SEC."""
    out = {}
    for op, nodes in (seen.items() if isinstance(seen, dict) else ()):
        keep = {k: t for k, t in (nodes.items() if isinstance(nodes, dict) else ())
                if isinstance(t, (int, float)) and now - t < OP_502_WINDOW_SEC}
        if keep:
            out[op] = keep
    return out


def note_op_502(g: dict, op: str, miner: str, at: int) -> int:
    """Ghi một lần hỏng 502 của nút `miner` lúc `at`; đủ OP_502_NODES nút khác nhau thì cho cả cụm nghỉ tới at +
    OP_502_HOLD_SEC (không rút ngắn lệnh nghỉ dài hơn đang có). -> số nút hỏng gần đây nếu vừa cho nghỉ, không thì 0."""
    seen = prune_op_502(g.get("op_502"), at)
    seen[op] = {**(seen.get(op) or {}), _mkey(miner)[:16]: int(at)}
    g["op_502"] = seen
    n = len(seen[op])
    if n < OP_502_NODES:
        return 0
    oh = dict(g.get("op_hold") or {})
    cur = oh.get(op) if isinstance(oh.get(op), dict) else {}
    if int(cur.get("until") or 0) >= at + OP_502_HOLD_SEC:
        return 0
    oh[op] = {"until": int(at) + OP_502_HOLD_SEC, "miner": miner, "why": f"{n} nút lỗi 502"}
    g["op_hold"] = oh
    return n


def operator_key(endpoint: str) -> str:
    """Nhà vận hành của endpoint miner = tên miền đăng ký (m51.flopmesh.com -> flopmesh.com). Tên miền dùng chung
    nhiều người (ts.net, ngrok, trycloudflare…) giữ thêm một nhãn để không gộp người lạ."""
    host = str(endpoint or "").split("://", 1)[-1].split("/", 1)[0].split(":", 1)[0].strip().lower().rstrip(".")
    if not host or re.fullmatch(r"[0-9.]+", host):
        return host
    parts = host.split(".")
    shared = ("flop.surf.computer", "surf.computer", "ts.net", "ngrok.io", "ngrok-free.app", "ngrok.app",
              "trycloudflare.com", "duckdns.org", "nip.io", "sslip.io", "loca.lt", "github.io")
    for suf in shared:
        if host.endswith("." + suf):
            head = host[:-len(suf) - 1].split(".")
            return f"{head[-1]}.{suf}"
    return ".".join(parts[-2:])


def recover_send_on() -> bool:
    """FLOP_DIRECT_RECOVER=1: gửi timeout/expireForceOpen lấy lại cọc kênh bỏ dở. Mặc định TẮT (18/12: hệ số phí
    chain 100x, phí giao dịch lấy lại cọc quá cao — chủ ví chọn để cọc nằm đó). Tắt thì vẫn ĐỌC trạng thái kênh
    trên chain (chế độ dry của flop_recover.mjs, không seed, không ký, không tốn phí)."""
    return _env("FLOP_DIRECT_RECOVER", "0").strip().lower() in ("1", "true", "yes", "on")


RECOVER_TIP_SCALE = Decimal("1.25")     # phí ưu tiên mỗi kênh hoàn cọc = chừng này lần mức của lệnh mở kênh
RECOVER_TIP_MAX = Decimal("0.125")      # ... nhưng không quá mức này: phí hoàn cọc ~1,40 + phí ưu tiên phải dưới trần 1,6 chủ ví duyệt
RECOVER_ONLY_REJECTS = 2    # kênh duyệt riêng: chain từ chối lệnh chừng này lần thì thôi (lệnh bị từ chối trong block vẫn tốn phí)
RECOVER_ONLY_TRIES = 12     # ... và tối đa chừng này lần gửi tính cả lệnh không vào được block (không tốn phí)
# Lỗi chắc chắn không tốn phí hoặc chỉ là chưa thấy kết quả (lần sau script đọc lại kênh trên chain trước khi gửi).
_RECOVER_FREE_RE = re.compile(r"outcome unconfirmed|no fee was paid|^not sent:|not connected|disconnected|ENOTFOUND|ECONN|finalized head", re.I)


def recover_only(pending) -> set:
    """FLOP_DIRECT_RECOVER_ONLY: id đầy đủ các kênh chủ ví duyệt cho lấy lại cọc dù FLOP_DIRECT_RECOVER tắt -> các kênh còn được gửi."""
    ok = {x.lower() for x in re.split(r"[\s,;]+", _env("FLOP_DIRECT_RECOVER_ONLY")) if _CHANNEL_RE.match(x)}
    return {str(p.get("channel")).lower() for p in pending or [] if str(p.get("channel")).lower() in ok
            and not p.get("rec_tx") and int(p.get("rec_tries") or 0) < RECOVER_ONLY_TRIES
            and int(p.get("rec_rejects") or 0) < RECOVER_ONLY_REJECTS}


def recover_channels(channels, *, wkey, addr: str, network: str, runner, log=print, only=()) -> dict:
    """Chạy flop_recover.mjs cho các kênh của ví -> {channel: dòng JSON của script} (state, action, ok, tx, error).
    Seed chỉ đi qua biến môi trường của container (như `keys import`), không nằm trên dòng lệnh.
    recover_send_on() tắt -> chỉ đọc (FLOP_RECOVER_DRY=1, không truyền seed), trừ các kênh trong `only`."""
    if not recover_send_on():
        send = [c for c in channels if str(c).lower() in only]
        rest = [c for c in channels if c not in send]
        res = _recover_run(rest, False, wkey=wkey, addr=addr, network=network, runner=runner, log=log) if rest else {}
        if send:
            log("[direct] lấy lại cọc các kênh chủ ví duyệt riêng: " + ", ".join(f"{c[:12]}…" for c in send))
            res.update(_recover_run(send, True, wkey=wkey, addr=addr, network=network, runner=runner, log=log))
        return res
    return _recover_run(channels, True, wkey=wkey, addr=addr, network=network, runner=runner, log=log)


def _recover_run(channels, send: bool, *, wkey, addr: str, network: str, runner, log) -> dict:
    res = {}
    rpc = recover_rpc(network)
    if not channels or not rpc:
        return res
    base = recover_command(RECOVER_ENV)
    if base is None:
        log("[direct] lấy lại escrow cần image Docker của CLI (FLOP_DIRECT_CLI đang đặt) — bỏ qua")
        return res
    try:
        with open(RECOVER_SCRIPT, encoding="utf-8") as f:
            script = f.read()
    except OSError as e:
        log(f"[direct] thiếu {os.path.basename(RECOVER_SCRIPT)} ({type(e).__name__}) — không lấy lại escrow được")
        return res
    rpc_ms = rpc_timeout_ms()
    env = {"FLOP_RECOVER_RPC": rpc, "FLOP_RECOVER_CHANNELS": ",".join(channels), "FLOP_RECOVER_ADDR": addr,
           "FLOP_RECOVER_RPC_TIMEOUT_MS": str(rpc_ms)}
    if send:
        env["FLOP_RECOVER_SECRET"] = "0x" + fg._raw_priv(wkey).hex()
        if open_priority_flop() > 0:
            # Phí ưu tiên MỖI kênh. 31/12, 338 block: lệnh hoàn một kênh vào block từ 0,07 FLOP, lô 4-24 kênh từ ~0,1 mỗi kênh (lô 2
            # kênh với 0,1 cho cả lô không vào được). Trần phí cả lô: batchTimeout ~1,40 FLOP cho 1 kênh, ~1,23 mỗi kênh thêm.
            env["FLOP_RECOVER_TIP_ATOMS"] = str(int(min(open_priority_flop() * RECOVER_TIP_SCALE, RECOVER_TIP_MAX) * 10 ** 18))
            env["FLOP_RECOVER_MAX_FEE_ATOMS"] = str(int((Decimal("1.3") * len(channels) + Decimal("0.3")) * 10 ** 18))
    else:
        env["FLOP_RECOVER_DRY"] = "1"
    rc, so, se = runner(base + ["--input-type=module", "-e", script], env, 120 + 90 * len(channels) + rpc_ms // 1000)
    want = {str(c).lower() for c in channels}
    for line in (so or "").splitlines():
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if isinstance(d, dict) and str(d.get("channel") or "").lower() in want:
            res[str(d["channel"]).lower()] = d
    if not res:
        msg = str((last_json(so) or {}).get("error") or (se or "").strip()[-160:] or f"exit {rc}")[:160]
        log(f"[direct] lấy lại escrow: không có kết quả ({msg})")
    return res


def settle_verified_mode() -> str:
    """FLOP_DIRECT_SETTLE_VERIFIED: off (mặc định từ 18/12 19:15Z) | on = gửi force_settle cho lượt đã xong của kênh bỏ
    dở | dry = chỉ đọc (không seed, không gửi). Tắt vì chain từ chối cả 3 lần thử đầu tiên (RequiredToplocEvidenceMissing:
    miner chưa nộp bằng chứng TOPLOC cho kênh) mà giao dịch hỏng vẫn tốn phí."""
    v = _env("FLOP_DIRECT_SETTLE_VERIFIED").lower()
    if v in ("on", "1", "true", "yes"):
        return "on"
    return "dry" if v == "dry" else "off"


def settle_min_turns() -> int:
    """FLOP_DIRECT_SETTLE_MIN_TURNS: chỉ chốt kênh bỏ dở có ít nhất chừng này lượt đã xác minh (mặc định 1)."""
    return _int_env("FLOP_DIRECT_SETTLE_MIN_TURNS", 1, 1, 100)


def settle_verified(work: str, name: str, channels, *, wkey, addr: str, network: str, runner, log=print) -> dict:
    """Chạy flop_settle.mjs (image CLI, thư mục tạm gắn ở /work) cho các kênh bỏ dở của lượt `name` -> {channel: dòng
    JSON} (action, ok, tx, challengeEnd, error). Biên nhận chốt chỉ đọc trong container; seed qua biến môi trường."""
    res = {}
    mode = settle_verified_mode()
    rpc = recover_rpc(network)
    if mode == "off" or not channels or not rpc or not re.match(r"^[A-Za-z0-9._-]+$", name or ""):
        return res
    base = recover_command(SETTLE_ENV)
    if base is None:
        return res
    try:
        with open(SETTLE_SCRIPT, encoding="utf-8") as f:
            script = f.read()
    except OSError as e:
        log(f"[direct] thiếu {os.path.basename(SETTLE_SCRIPT)} ({type(e).__name__}) — không chốt được lượt đã xong")
        return res
    base = base[:-1] + ["-v", f"{work}:/work", base[-1]]
    rpc_ms = rpc_timeout_ms()
    env = {"FLOP_SETTLE_RPC": rpc, "FLOP_SETTLE_CHANNELS": ",".join(channels), "FLOP_SETTLE_ADDR": addr,
           "FLOP_SETTLE_DIR": f"/work/home/{name}/.flop/agents/wallet/{name}",
           "FLOP_SETTLE_MIN_TURNS": str(settle_min_turns()), "FLOP_SETTLE_RPC_TIMEOUT_MS": str(rpc_ms)}
    if mode == "on":
        env["FLOP_SETTLE_SECRET"] = "0x" + fg._raw_priv(wkey).hex()
    else:
        env["FLOP_SETTLE_DRY"] = "1"
    rc, so, se = runner(base + ["--input-type=module", "-e", script], env, 120 + 90 * len(channels) + rpc_ms // 1000)
    want = {str(c).lower() for c in channels}
    for line in (so or "").splitlines():
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if isinstance(d, dict) and str(d.get("channel") or "").lower() in want:
            res[str(d["channel"]).lower()] = d
    if not res:
        msg = str((last_json(so) or {}).get("error") or (se or "").strip()[-160:] or f"exit {rc}")[:160]
        log(f"[direct] chốt lượt đã xong: không có kết quả ({msg})")
    return res


def chain_own_channels(addr: str, windows, *, network: str, runner=None) -> list:
    """Kênh ví `addr` mở trong các khung giờ `windows` ([(từ, tới)] giây), đọc THẲNG chain bằng flop_chainscan.mjs trong image CLI (không seed,
    không ký) -> các dòng cùng dạng explorer ?agent= mà bước tìm kênh mồ côi dùng: channelId, agent, miner, escrow (raw),
    openedAt (ms). Không chạy được / không có kết quả -> ném RuntimeError (caller coi như explorer lỗi)."""
    runner = runner or _run
    rpc = recover_rpc(network)
    base = recover_command(CHAIN_SCAN_ENV)
    if not rpc or base is None:
        raise RuntimeError("không có RPC / image để đọc chain")
    with open(CHAIN_SCAN_SCRIPT, encoding="utf-8") as f:
        script = f.read()
    rpc_ms = rpc_timeout_ms()
    wins = [[int(a), int(b)] for a, b in list(windows or [])[:20]]
    if not wins:
        return []
    env = {"FLOP_SCAN_RPC": rpc, "FLOP_SCAN_ADDR": addr, "FLOP_SCAN_WINDOWS": json.dumps(wins),
           "FLOP_SCAN_MAX_TX": str(CHAIN_SCAN_MAX_TX), "FLOP_SCAN_RPC_TIMEOUT_MS": str(rpc_ms)}
    rc, so, se = runner(base + ["--input-type=module", "-e", script], env, 300 + rpc_ms // 1000)
    rows, finished = [], False
    for line in (so or "").splitlines():
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if not isinstance(d, dict):
            continue
        if d.get("done") is True:
            finished = True
        elif _CHANNEL_RE.match(str(d.get("channelId") or "")) and fg.same_account(str(d.get("agent") or ""), addr):
            rows.append({k: d.get(k) for k in ("channelId", "agent", "miner", "escrow", "openedAt")})
    if not finished:
        msg = str((last_json(so) or {}).get("error") or (se or "").strip()[-160:] or f"exit {rc}")[:160]
        raise RuntimeError(f"đọc chain không xong ({msg})")
    return rows


def _hold_ok(h) -> bool:
    """Một khoản giữ hợp lệ: [ts, mạng, escrow] (dạng cũ) hoặc [ts, mạng, escrow, miner, mở_từ, mở_tới]."""
    return isinstance(h, list) and len(h) >= 3


def _hold_window(h) -> tuple:
    """(từ, tới) — giờ mở kênh (giây) mà khoản giữ `h` có thể ứng với."""
    if len(h) >= 6:
        try:
            return int(h[4]), int(h[5])
        except (TypeError, ValueError):
            pass
    ts = int(h[0] or 0)
    return ts - 300, ts + ORPHAN_LEGACY_SPAN_SEC


def _mark_orphan(g: dict, now: int, network: str, max_flop, miner: str = None, start: int = None,
                 span: int = None) -> None:
    """Phiên kết thúc KHÔNG RÕ có mở kênh hay không (CLI bị ngắt, thành công mà thiếu id, "outcome unknown", thoát lỗi
    không rõ, lượt bị giết giữa phiên): bật tìm kênh mồ côi và GIỮ escrow của phiên đó trong `unknown_escrow` =
    [[ts, mạng, escrow, miner, mở_từ, mở_tới]]. Kênh có thể đã settle trên chain mà chưa có trong danh sách chờ; không
    giữ thì cổng đứng tên của gateway đọc phần chain tăng đó thành "gateway đã đứng tên ví mình" và xác nhận nhầm (rồi
    sổ vượt chain -> đọc thấp -> có thể mở kỳ chain mới nhầm). `start` = giờ bắt đầu phiên, `span` = thời hạn phiên:
    chỉ kênh của miner đó mở trong khoảng này mới được nhận là kênh của phiên (xem ORPHAN_MATCH_SKEW_SEC)."""
    g["orphan_since"] = min(int(g.get("orphan_since") or now), now)
    g["orphan_last"] = max(int(g.get("orphan_last") or 0), int(now))     # cửa sổ tìm gia hạn theo lần ngắt mới nhất
    held = [h for h in (g.get("unknown_escrow") or []) if _hold_ok(h)]
    try:
        esc = _flop_str(Decimal(str(max_flop))) if max_flop is not None else _flop_str(DEFAULT_ESCROW_CAP)
    except (InvalidOperation, ValueError):
        esc = _flop_str(DEFAULT_ESCROW_CAP)
    start = int(start if start is not None else now)
    span = int(span or ORPHAN_LEGACY_SPAN_SEC)
    hold = [int(now), network, esc, str(miner or ""), start - ORPHAN_MATCH_SKEW_SEC, start + span]
    g["unknown_escrow"] = (held + [hold])[-20:]


def _never_started(cmd, rc) -> bool:
    """`docker run` không khởi động được container (125 lỗi daemon, 126/127 lệnh không chạy được): CLI CHƯA chạy, chắc
    chắn chưa mở kênh nào."""
    return bool(cmd) and os.path.basename(str(cmd[0])).startswith("docker") and rc in (125, 126, 127)


def _short(cid: str) -> str:
    return str(cid or "")[:18].lower()


def _mark_done(g: dict, cid: str) -> None:
    done = [d for d in (g.get("done") or []) if isinstance(d, str) and d != _short(cid)]
    g["done"] = (done + [_short(cid)])[-DONE_KEEP:]


def _mkey(miner: str) -> str:
    """Khoá trạng thái theo MINER (khoá công khai hex) — cùng ví khác prefix SS58 là một miner."""
    pk = fg.account_pubkey(miner)
    return pk.hex() if pk else str(miner)


def miner_health(rows, now: int) -> tuple:
    """(nhãn, số kênh PAID trong HEALTH_STALE_SEC, giờ PAID mới nhất | None) từ các kênh explorer của MỘT miner.
    "ok" = có kênh PAID mở trong cửa sổ; "stale" = có kênh nhưng PAID mới nhất (nếu có) cũ hơn cửa sổ, HOẶC
    HEALTH_DEGRADED_N kênh đã có kết cục gần nhất đều không PAID (đang hỏng); "new" = chưa có kênh nào (miner mới /
    explorer chưa có dữ liệu: không đủ bằng chứng để bỏ qua)."""
    paid, seen, decided = [], False, []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        try:
            t = int(r.get("openedAt")) // 1000
        except (TypeError, ValueError):
            continue
        seen = True
        pay = str(r.get("paymentStatus") or "").upper()
        if pay == "PAID":
            paid.append(t)
            decided.append((t, True))
        elif pay == "REFUNDED" or now - t > HEALTH_LOCKED_SEC:
            decided.append((t, False))                 # hoàn tiền, hoặc còn khoá quá lâu = miner không phục vụ xong
    if not seen:
        return "new", 0, None
    recent = [t for t in paid if now - t <= HEALTH_STALE_SEC]
    last_paid = max(paid) if paid else None
    decided.sort(key=lambda x: -x[0])
    tail = decided[:HEALTH_DEGRADED_N]
    if len(tail) >= HEALTH_DEGRADED_N and not any(ok for _, ok in tail):
        return "stale", len(recent), last_paid      # đang hỏng: chỉ thăm dò, dùng lại ngay khi PAID cho ai đó
    return ("ok" if recent else "stale"), len(recent), last_paid


RECENT_FAIL_SEC = 3600   # cửa sổ xét miner đang quá tải: kênh mở trong 1 giờ qua (mọi agent)
RECENT_FAIL_N = 2        # >= chừng này kênh bị hoàn tiền trong cửa sổ, nhiều hơn số PAID -> coi là đang quá tải


def miner_recent_fails(rows, now: int) -> tuple:
    """(số kênh bị hoàn tiền, số kênh PAID) của MỘT miner (mọi agent) mở trong RECENT_FAIL_SEC."""
    bad = ok = 0
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        try:
            t = int(r.get("openedAt")) // 1000
        except (TypeError, ValueError):
            continue
        if not 0 <= now - t <= RECENT_FAIL_SEC:
            continue
        pay = str(r.get("paymentStatus") or "").upper()
        if pay == "PAID":
            ok += 1
        elif pay == "REFUNDED":
            bad += 1
    return bad, ok


# --- Cổng chất lượng miner (16/12, theo yêu cầu): trước mỗi phiên, chỉ dùng miner mà trên TOÀN MẠNG (mọi agent, explorer)
# >= GATE_RATE trong GATE_WINDOW kênh HOÀN TẤT gần nhất đã PAID, GATE_NO_TIMEOUT_N kênh hoàn tất gần nhất không có lần
# hết giờ (timedout/expired), có kênh PAID trong GATE_PAID_SEC, và miner đang sẵn sàng (ready_fn + offer ký, như cũ).
# Miner qua cổng xếp theo tỉ lệ PAID giảm dần. Tắt: FLOP_DIRECT_QUALITY_GATE=off.
GATE_WINDOW = 50
GATE_RATE = 0.90
GATE_NO_TIMEOUT_N = 10
GATE_PAID_SEC = 3600
GATE_MIN_N = 20            # ít hơn chừng này kênh hoàn tất -> chưa đủ bằng chứng -> không dùng
GATE_CACHE_SEC = 600       # explorer lỗi: dùng kết quả cổng đã lưu nếu chưa cũ hơn chừng này, không thì không dùng miner
_GATE_TIMEOUT = {"timedout", "timed_out", "expired"}
_GATE_DONE = _GATE_TIMEOUT | {"refunded", "settled", "closed", "finalized"}
_GATE_TIME_KEYS = ("settledAt", "closedAt", "finalizedAt", "paidAt", "updatedAt")


def _ts_sec(v):
    try:
        x = int(float(v))
    except (TypeError, ValueError):
        return None
    return x // 1000 if x > 10 ** 11 else x


def miner_gate(rows, now: int) -> tuple:
    """(lý do không đạt | '', PAID, số kênh hoàn tất xét) của MỘT miner từ các kênh explorer (mọi agent).
    Hoàn tất = PAID, REFUNDED, hoặc status timedout/expired/refunded/settled/closed; còn mở/LOCKED -> chưa tính."""
    done = []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        t = _ts_sec(r.get("openedAt"))
        if t is None:
            continue
        pay = str(r.get("paymentStatus") or "").upper()
        status = str(r.get("status") or "").lower()
        if pay not in ("PAID", "REFUNDED") and status not in _GATE_DONE:
            continue
        paid = pay == "PAID"
        tp = next((x for x in (_ts_sec(r.get(k)) for k in _GATE_TIME_KEYS) if x), None) or t
        done.append((t, paid, status in _GATE_TIMEOUT, tp))
    done.sort(key=lambda x: -x[0])
    win = done[:GATE_WINDOW]
    n, p = len(win), sum(1 for x in win if x[1])
    if n < GATE_MIN_N:
        return f"mới {n} kênh hoàn tất (cần ≥ {GATE_MIN_N})", p, n
    if p < GATE_RATE * n:
        return f"PAID {p}/{n} kênh hoàn tất gần nhất ({100 * p / n:.0f}% < {GATE_RATE:.0%})", p, n
    to = sum(1 for x in done[:GATE_NO_TIMEOUT_N] if x[2])
    if to:
        return f"{to} lần hết giờ trong {GATE_NO_TIMEOUT_N} kênh hoàn tất gần nhất", p, n
    last_paid = max((x[3] for x in done if x[1]), default=None)
    if last_paid is None or now - last_paid > GATE_PAID_SEC:
        ago = "chưa có" if last_paid is None else f"{(now - last_paid) // 60} phút trước"
        return f"PAID gần nhất {ago} (cần trong {GATE_PAID_SEC // 60} phút)", p, n
    return "", p, n


def _on_default(name: str, default: bool) -> bool:
    v = _env(name).lower()
    if v in ("off", "0", "false", "no"):
        return False
    if v in ("on", "1", "true", "yes"):
        return True
    return default


def quality_gate_on() -> bool:
    # Chọn theo kết quả của chính ví (mặc định) -> cổng toàn mạng tắt trừ khi đặt FLOP_DIRECT_QUALITY_GATE=on.
    return _on_default("FLOP_DIRECT_QUALITY_GATE", not own_select_on())


def recent_fail_check() -> bool:
    return _on_default("FLOP_DIRECT_RECENT_FAIL_CHECK", not own_select_on())


def cached_health(saved, now: int) -> tuple:
    """Sức khoẻ đã lưu [nhãn, số PAID, giờ PAID mới nhất, kết cục gần nhất PAID, lúc đọc] -> bộ 4 như lúc đọc explorer,
    hoặc ("unknown", 0, None, None) khi không có / hỏng / cũ hơn HEALTH_CACHE_SEC. "ok" mà PAID mới nhất đã quá
    HEALTH_STALE_SEC tính tới `now` thì hạ thành "stale" (miner có thể đã ngừng trả trong lúc explorer sập)."""
    try:
        label, n, last_paid, latest_ok, at = saved
        at, n = int(at), int(n)
        last_paid = None if last_paid is None else int(last_paid)
    except (TypeError, ValueError):
        return "unknown", 0, None, None
    if label not in ("ok", "stale", "new") or not 0 <= now - at <= HEALTH_CACHE_SEC:
        return "unknown", 0, None, None
    if label == "ok" and (last_paid is None or now - last_paid > HEALTH_STALE_SEC):
        label = "stale"
    return label, n, last_paid, latest_ok if latest_ok in (True, False) else None


def own_history_rank(st: dict, now: int) -> int:
    """0 = phiên gần nhất của ví với miner này (trong OWN_HISTORY_SEC) xong; 2 = lỗi / không rõ kết quả, hoặc đang có
    chuỗi lỗi; 1 = không có lịch sử gần đây."""
    st = st if isinstance(st, dict) else {}
    ok, bad = int(st.get("own_ok") or 0), int(st.get("own_fail") or 0)
    ok = ok if now - ok <= OWN_HISTORY_SEC else 0
    bad = bad if now - bad <= OWN_HISTORY_SEC else 0
    if int(st.get("fail_streak") or 0) or (bad and bad >= ok):
        return 2
    return 0 if ok else 1


def miner_paid_rate(rows, now: int, max_escrow=None, min_escrow=None) -> tuple:
    """(số kênh PAID, số kênh đã có kết cục) của MỘT miner (mọi agent) mở trong HEALTH_RATE_SEC. Kết cục = PAID, hoàn
    tiền, hoặc còn khoá quá HEALTH_LOCKED_SEC. `max_escrow` (FLOP): chỉ đếm kênh escrow trong [x0.25, x1.05] của nó;
    `min_escrow` (FLOP, ưu tiên hơn): chỉ đếm kênh CỌC LỚN (escrow >= nó) — tỉ lệ PAID ở cỡ cọc agent sắp đặt. Chỉ lọc
    khi có đủ HEALTH_RATE_MIN kết cục cỡ đó; không thì đếm mọi kênh."""
    lim = None
    try:
        if min_escrow:
            lo = Decimal(str(min_escrow)) * 10 ** 18
            lim = (lo, Decimal(10) ** 40) if lo > 0 else None
        else:
            cap = Decimal(str(max_escrow)) * 10 ** 18 if max_escrow else None
            lim = (cap / 4, cap * Decimal("1.05")) if cap and cap > 0 else None
    except (InvalidOperation, ValueError):
        lim = None

    def count(band):
        paid = dec = 0
        for r in rows or []:
            if not isinstance(r, dict):
                continue
            try:
                t = int(r.get("openedAt")) // 1000
            except (TypeError, ValueError):
                continue
            if not 0 <= now - t <= HEALTH_RATE_SEC:
                continue
            if band:
                try:
                    if not lim[0] <= Decimal(str(r.get("escrow"))) <= lim[1]:
                        continue
                except (InvalidOperation, ValueError, TypeError):
                    continue
            pay = str(r.get("paymentStatus") or "").upper()
            if pay == "PAID":
                paid += 1
                dec += 1
            elif pay == "REFUNDED" or now - t > HEALTH_LOCKED_SEC:
                dec += 1
        return paid, dec

    if lim is not None:
        p, d = count(True)
        if d >= HEALTH_RATE_MIN:
            return p, d
    return count(False)


def own_note(ms: dict, miner, ok: bool, ts: int) -> None:
    """Ghi một kết cục kênh của CHÍNH VÍ với miner (True = PAID, False = hoàn tiền)."""
    if not miner or not isinstance(ms, dict):
        return
    st = ms.setdefault(_mkey(miner), {})
    if not isinstance(st, dict):
        return
    hist = [h for h in (st.get("own_hist") or []) if isinstance(h, list) and len(h) == 2]
    st["own_hist"] = (hist + [[int(ts), 1 if ok else 0]])[-OWN_HIST_KEEP:]


def own_unnote_fail(ms: dict, miner, ts) -> bool:
    """Bỏ MỘT lần hỏng đã ghi sớm lúc `ts` (kênh bỏ dở) khi chính kênh đó rốt cuộc được chốt PAID. 22/12: miner chốt muộn hơn
    SDK chờ (5HMgivFH: hơn một giờ sau) vẫn bị tính hỏng và nghỉ 6 giờ dù đã được trả."""
    st = (ms or {}).get(_mkey(miner)) if miner and isinstance(ms, dict) else None
    hist = list(st.get("own_hist") or []) if isinstance(st, dict) else []
    for i, h in enumerate(hist):
        if isinstance(h, list) and len(h) == 2 and not h[1] and int(h[0] or 0) == int(ts or -1):
            del hist[i]
            st["own_hist"] = hist
            return True
    return False


def own_rate(st: dict, now: int) -> tuple:
    """(PAID, kết cục) của chính ví với miner trong OWN_HISTORY_SEC."""
    hist = [h for h in ((st or {}).get("own_hist") or []) if isinstance(h, list) and len(h) == 2]
    recent = [h for h in hist if 0 <= now - int(h[0] or 0) <= OWN_HISTORY_SEC]
    return sum(1 for h in recent if h[1]), len(recent)


# CHỌN MINER THEO KẾT QUẢ CỦA CHÍNH VÍ (FLOP_DIRECT_SELECT, mặc định "own"; "network" = cách cũ theo số liệu toàn
# mạng). Mẫu của các agent được trả 70-93% (17/12, trung bình mạng ~50%): 20-35 kênh/ngày, 13-25 miner, không miner nào
# quá ~15-20% số kênh; kênh hỏng -> kênh sau gần như không dùng lại miner đó; kênh được trả -> 20-43% kênh sau quay
# lại đúng miner đó; cọc theo offer. Cụ thể:
#   - miner có lần HỎNG của ví (mở/lượt lỗi, kênh bị hoàn) trong OWN_COOLDOWN_SEC -> tạm bỏ;
#   - miner mà kết cục gần nhất của ví là PAID -> thử trước (tỉ lệ PAID của ví cao trước, PAID gần hơn trước);
#   - miner chưa có kết cục với ví -> sau đó, giữ thứ tự cấu hình (nhóm ưu tiên, vòng xoay);
#   - miner đã chiếm >= OWN_SHARE_MAX số kênh của ví trong 24 giờ (khi đã có >= OWN_SHARE_MIN_N kênh) -> xếp cuối;
#   - FLOP_DIRECT_MAX_CHANNELS_PER_DAY: trần số kênh trong 24 giờ (mặc định 0 = không giới hạn).
# Cổng chất lượng toàn mạng và luật "đang quá tải" (toàn mạng) mặc định TẮT ở chế độ này; đặt biến của chúng = on để bật.
OWN_COOLDOWN_SEC = 3 * 3600
OWN_SHARE_MAX = 0.20
OWN_SHARE_MIN_N = 5
OWN_OPENS_KEEP = 40
OWN_DAY_CHANNELS_DEFAULT = 0          # 0 = không giới hạn số kênh mỗi 24 giờ


def own_select_on() -> bool:
    return _env("FLOP_DIRECT_SELECT").lower() not in ("network", "off", "0", "false", "no")


# CHỌN THEO ĐỘ ỔN ĐỊNH (19/12, FLOP_DIRECT_SELECT=stable — mặc định): xếp miner theo miner_stability.score (PAID on-chain đã
# finalized ở 3 cửa sổ: 20 kênh gần nhất / 24h / 7 ngày, trừ timeout & unknown, trộn kết quả của chính ví, trừ quá hạn &
# chậm); miner bị loại tạm (timeout liên tục, PAID 24h thấp, ví hỏng nhiều lần) bị bỏ qua. Số liệu mạng mỗi miner làm
# mới tối đa mỗi STAB_REFRESH_SEC, STAB_REFRESH_MAX miner mỗi lượt (cũ nhất trước); quá STAB_MAX_AGE_SEC thì không dùng.
# SilkNodes/FLOP 24h không tham gia xếp hạng. "own" = cách cũ (nhóm ưu tiên + kết quả của ví).
STAB_REFRESH_SEC = 3600
STAB_REFRESH_MAX = 8
STAB_FRESH_SEC = 300           # ngay trước khi mở: số liệu mạng của miner cũ hơn chừng này thì đọc lại (không dùng cache cũ)
STAB_RESCAN_SEC = 90
STAB_MIN_FREE_SLOTS = 2        # kênh nhiều lượt giữ chỗ lâu: cần >= 2 chỗ trống (khi biết số chỗ của miner)           # không miner nào đạt nấc: chờ chừng này rồi quét lại MỘT lần, vẫn không có thì bỏ lượt
STAB_REFRESH_COLD = 24          # miner CHƯA có số liệu mạng (lượt đầu / sau 6h): làm mới nhiều hơn để xếp hạng đủ
STAB_REFRESH_PREFER = 90        # bậc đầu FLOP_DIRECT_PREFER_MINERS: làm mới TRƯỚC, tối đa chừng này mỗi lượt (~0.8 s/miner)
STAB_MAX_AGE_SEC = 6 * 3600
STAB_STALE_MAX_SEC = 12 * 3600     # explorer đang lỗi: dùng số liệu chụp tới chừng này, chấm "PAID gần đây" theo lúc chụp


def stable_select_on() -> bool:
    return own_select_on() and _env("FLOP_DIRECT_SELECT").lower() in ("", "stable")


def own_day_channels() -> int:
    v = _env("FLOP_DIRECT_MAX_CHANNELS_PER_DAY")
    try:
        return max(0, int(v)) if v else OWN_DAY_CHANNELS_DEFAULT
    except ValueError:
        return OWN_DAY_CHANNELS_DEFAULT


def own_last_fail(st: dict, now: int):
    """Giờ lần HỎNG gần nhất của ví với miner (lỗi mở/lượt, hoặc kênh bị hoàn), hoặc None."""
    st = st if isinstance(st, dict) else {}
    ts = [int(h[0] or 0) for h in (st.get("own_hist") or []) if isinstance(h, list) and len(h) == 2 and not h[1]]
    try:
        ts.append(int(st.get("own_fail") or 0))
    except (TypeError, ValueError):
        pass
    ts = [t for t in ts if t and t <= now]
    return max(ts) if ts else None


def own_cooldown(st: dict, now: int) -> bool:
    t = own_last_fail(st, now)
    return t is not None and now - t < OWN_COOLDOWN_SEC


def own_opens(st: dict, now: int) -> list:
    """Giờ mở các kênh của ví với miner trong 24 giờ qua."""
    out = []
    for t in ((st or {}).get("own_opens") or []):
        try:
            t = int(t)
        except (TypeError, ValueError):
            continue
        if 0 <= now - t <= 24 * 3600:
            out.append(t)
    return out


def own_note_open(st: dict, now: int) -> None:
    if isinstance(st, dict):
        st["own_opens"] = (own_opens(st, now) + [int(now)])[-OWN_OPENS_KEEP:]


def _prefixes(raw: str) -> list:
    return [x for x in re.split(r"[\s,;|]+", raw or "") if len(x) >= 4]


def focus_miners() -> list:
    """FLOP_DIRECT_FOCUS_MINERS: tiền tố địa chỉ miner (cách nhau khoảng trắng/dấu phẩy) được mở phiên trước nhất.
    'auto' = danh sách do agent_cron tính từ SilkNodes (truyền vào run_step qua `focus`); khi đó hàm này trả danh
    sách dự phòng FLOP_DIRECT_FOCUS_FALLBACK."""
    raw = _env("FLOP_DIRECT_FOCUS_MINERS") or ""
    if raw.strip().lower() == "auto":
        return focus_fallback()
    return _prefixes(raw)


OFFER_MIN_TTL_SEC = 24 * 3600
OVER_CAP_SEC = 6 * 3600            # miner vừa đòi cọc trên trần: chừng này sau mới hỏi lại (phòng miner hạ giá)
CATALOG_SEEN_SEC = 24 * 3600


def note_offer_min(st: dict, val, now: int):
    """Nhớ cọc tối thiểu miner vừa đòi (offer đã ký, hoặc 'minEscrowFlop' trong lời từ chối 503)."""
    try:
        v = float(val)
    except (TypeError, ValueError):
        return
    if v > 0 and isinstance(st, dict):
        st["offer_min"] = [round(v, 6), int(now)]


def offer_min_known(st: dict, now: int) -> float:
    """Cọc tối thiểu miner đòi gần đây (<= 24 giờ), 0 nếu chưa biết."""
    om = (st or {}).get("offer_min") if isinstance(st, dict) else None
    if isinstance(om, list) and len(om) == 2 and now - int(om[1] or 0) <= OFFER_MIN_TTL_SEC:
        return float(om[0] or 0)
    return 0.0


# MỞ THẲNG (01/01, chủ ví: làm như các ví chạy nhiều phiên nhất): kênh mở bằng openChannel, không dùng offer miner ký. Chain chỉ đòi cọc
# sàn = phần chia (Gn/block) x số block x giá giữ chỗ, nên miner ký offer đòi 10 FLOP vẫn mở được với ~3. Đo 01/01: 43/45 miner được
# chọn đều có kênh mở thẳng <= 5 FLOP của ví lạ đã được trả. SDK tự làm vậy khi không offer nào vừa --max-channel-flop.
BARE_BLOCKS = 3600                                  # cửa sổ mặc định của CLI (--window-hours 1, chain tính 1 giây/block)
BARE_TARIFF = Decimal("0.000000041335978835")       # computeChannel.unconsentedReservationTariff (FLOP/Gn), đọc 01/01
BARE_MARGIN = Decimal("1.02")                       # phần chia nhích lên giữa lúc đọc và lúc ký; thiếu thì SDK từ chối trước khi ký
BARE_MAX_TURNS = 1024


def bare_open_max() -> int:
    """FLOP_DIRECT_BARE_OPEN: số phiên mở thẳng tối đa trong một lượt chạy (0 = tắt, chỉ mở bằng offer miner ký)."""
    return _int_env("FLOP_DIRECT_BARE_OPEN", 0, 0, 20) if multiturn_on() and escrow_by_offer() else 0


def bare_deposit(st: dict, now: int, limit):
    """Cọc (FLOP) để mở thẳng với miner này, None = đang tắt / chưa biết phần chia / trên `limit`."""
    share = channel_share(st, now)
    if not share or not limit or not bare_open_max():
        return None
    d = (share * BARE_BLOCKS * BARE_TARIFF * BARE_MARGIN).quantize(Decimal("0.01"), rounding=ROUND_UP)
    return d if d <= Decimal(str(limit)) else None


def bare_rows(rows, deposit: Decimal) -> list:
    """Bản sao các offer với cọc / thời hạn / số lượt của kênh mở thẳng: chỉ để LẬP KẾ HOẠCH, không đưa cho SDK (chữ ký hết khớp)."""
    return [{**r, "offer": {**r["offer"], "minEscrow": str(int(deposit * 10 ** 18)), "maxDuration": str(BARE_BLOCKS),
                            "maxTurns": BARE_MAX_TURNS}} for r in rows or [] if isinstance(r, dict) and isinstance(r.get("offer"), dict)]


def note_ask(st: dict, val, now: int, limit):
    """note_offer_min, nhưng miner đòi trên trần mà mở thẳng được thì nhớ mức cọc mở thẳng."""
    try:
        d = bare_deposit(st, now, limit) if limit and Decimal(str(val)) > Decimal(str(limit)) else None
    except InvalidOperation:
        d = None
    note_offer_min(st, val if d is None else d, now)
    if d is not None:
        st["offer_bare"] = 1
    elif isinstance(st, dict):
        st.pop("offer_bare", None)


def over_cap(st: dict, now: int, limit) -> bool:
    """Lần ký gần nhất (<= OVER_CAP_SEC) miner đòi cọc trên trần một phiên. 22/12: 30/52 offer đòi 10 FLOP với trần 1,25 —
    xin / canh chỗ các miner đó chỉ tốn giờ của lượt và chiếm chỗ của miner."""
    om = (st or {}).get("offer_min") if isinstance(st, dict) else None
    return bool(limit and isinstance(om, list) and len(om) == 2 and now - int(om[1] or 0) <= OVER_CAP_SEC
                and Decimal(str(om[0] or 0)) > Decimal(str(limit)) and bare_deposit(st, now, limit) is None)


def focus_high_escrow() -> bool:
    """FLOP_DIRECT_FOCUS_HIGH_ESCROW (mặc định TẮT từ 20/12): bật thì trong nhóm ưu tiên, miner đòi cọc cao hơn được
    thử trước. Voucher tính theo compute thật, không theo cọc -> cọc cao chỉ tốn thêm FLOP."""
    return (_env("FLOP_DIRECT_FOCUS_HIGH_ESCROW") or "off").strip().lower() in ("1", "on", "true", "yes")


def focus_auto() -> bool:
    return (_env("FLOP_DIRECT_FOCUS_MINERS") or "").strip().lower() == "auto"


def focus_fallback() -> list:
    return _prefixes(_env("FLOP_DIRECT_FOCUS_FALLBACK") or "")


# MINER CHẬM (19/12): lỗi "session inference deadline exceeded" / "Pre-lock queue deadline" là miner quá tải, thường ngay
# lượt 1 (không có gì để chốt). Ghi thời gian mỗi lượt của chính ví theo miner; miner trung bình >= SLOW_TURN_SEC giây/lượt
# (19/12: lượt đủ 1024 token mất 26-65 s ở miner nhanh, 140-220 s ở miner chậm) hoặc >= SLOW_FAIL_MAX lần quá hạn trong
# SLOW_FAIL_WINDOW_SEC bị xếp SAU các miner khác cùng nhóm (vẫn dùng khi không còn miner nào khác).
SLOW_FAIL_ERRORS = ("deadline exceeded", "pre-lock queue")
SLOW_FAIL_WINDOW_SEC = 24 * 3600
SLOW_FAIL_MAX = 2
SLOW_SPEED_TTL_SEC = 3 * 86400
SPEED_EMA = 0.5


def slow_turn_sec() -> float:
    """FLOP_DIRECT_SLOW_TURN_SEC: giây/lượt trung bình từ đó miner bị coi là chậm (mặc định 120; 0 = tắt)."""
    try:
        return max(0.0, float(_env("FLOP_DIRECT_SLOW_TURN_SEC") or 120))
    except ValueError:
        return 120.0


def note_turn_speed(st: dict, secs, now: int, failed: bool = False) -> None:
    """Ghi thời gian các lượt vừa xong (trung bình trượt) và lần quá hạn phía miner."""
    secs = [float(x) for x in (secs or []) if isinstance(x, (int, float)) and x > 0]
    if secs:
        avg = sum(secs) / len(secs)
        old = st.get("turn_s") if now - int(st.get("turn_at") or 0) <= SLOW_SPEED_TTL_SEC else None
        st["turn_s"] = round(avg if not isinstance(old, (int, float)) else old * (1 - SPEED_EMA) + avg * SPEED_EMA, 1)
        st["turn_max"] = round(max(secs), 1)
        st["turn_at"] = int(now)
    if failed:
        st["slow_fails"] = [int(t) for t in (st.get("slow_fails") or []) if now - int(t) < SLOW_FAIL_WINDOW_SEC][-5:] + [int(now)]


def slow_why(st: dict, now: int) -> str:
    """'' nếu miner không bị coi là chậm, ngược lại lý do ngắn."""
    st = st if isinstance(st, dict) else {}
    fails = [t for t in (st.get("slow_fails") or []) if now - int(t) < SLOW_FAIL_WINDOW_SEC]
    if len(fails) >= SLOW_FAIL_MAX:
        return f"{len(fails)} lần quá hạn/24h"
    lim = slow_turn_sec()
    ts = st.get("turn_s")
    if lim and isinstance(ts, (int, float)) and ts >= lim and now - int(st.get("turn_at") or 0) <= SLOW_SPEED_TTL_SEC:
        return f"{ts:.0f}s/lượt"
    return ""


# ---- Công suất on-chain (20/12): hwCalibration.benchmarkBurstCaps + computeChannel.minerCapacityReservations, đọc
# bằng tools/miner_caps.mjs trong image CLI trước mỗi lượt. Không cần explorer.
CHAIN_CAPS_EVERY_SEC = 600          # đọc lại tối đa mỗi chừng này giây
CHAIN_CAPS_FRESH_SEC = 900          # số liệu "kín chỗ" chỉ dùng khi còn mới chừng này
CHAIN_CAPS_KEEP_SEC = 6 * 3600      # "không hiệu chuẩn" còn dùng chừng này (hiệu chuẩn đổi chậm)


def chain_caps_on() -> bool:
    """FLOP_DIRECT_CHAIN_CAPS (mặc định on): đọc công suất/chỗ trống của miner trên chain trước mỗi lượt."""
    return _env("FLOP_DIRECT_CHAIN_CAPS").lower() not in ("off", "0", "false", "no")


def parse_chain_caps(text: str) -> tuple:
    """(meta, {miner: dict}) từ đầu ra tools/miner_caps.mjs."""
    meta, rows = {}, {}
    for line in str(text or "").splitlines():
        line = line.strip()
        for tag in ("[cap-meta] ", "[cap] "):
            if line.startswith(tag):
                try:
                    d = json.loads(line[len(tag):])
                except ValueError:
                    d = None
                if isinstance(d, dict):
                    if tag == "[cap] " and d.get("miner") and "error" not in d:
                        rows[str(d["miner"])] = d
                    elif tag == "[cap-meta] ":
                        meta = d
    return meta, rows


CHAIN_CAPS_JS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools", "miner_caps.mjs")
CHAIN_CAPS_PUBLIC_RPCS = ("wss://flop-testnet-rpc.publicnode.com", "wss://testnet.flop.network")


def chain_caps_rpcs() -> list:
    """RPC WSS để đọc: RPC của CLI (có thể chứa khoá — chỉ truyền qua biến môi trường, không in) rồi RPC công khai."""
    out = []
    for v in [cli_rpc(), *CHAIN_CAPS_PUBLIC_RPCS]:
        if v and v not in out:
            out.append(v)
    return out


def caps_models() -> set:
    """model hash của các miner trong danh sách, để đọc giá trên chain."""
    return {str(m["model_hash"]).lower() for m in miners_config([]) if re.fullmatch(r"0x[0-9a-fA-F]{64}", str(m.get("model_hash") or ""))}


def note_gn_prices(g: dict, meta: dict) -> None:
    """Lưu giá FLOP/Gn của từng model đọc từ chain (tools/miner_caps.mjs: `prices` = {hash: planck mỗi Gn})."""
    got = {}
    for k, v in ((meta or {}).get("prices") or {}).items():
        try:
            if int(v) > 0:
                got[str(k).lower()] = format(Decimal(int(v)) / Decimal(10) ** 18, "f")
        except (TypeError, ValueError):
            continue
    if got:
        g["gn_price"] = got


def read_chain_caps(miners, *, run=None, timeout: int = 150) -> str:
    """Chạy tools/miner_caps.mjs trong image CLI (chỉ đọc chain) cho các địa chỉ `miners`; -> stdout ('' nếu lỗi)."""
    import subprocess
    image = _env("FLOP_DIRECT_IMAGE") or DEFAULT_IMAGE
    if image_problem(image):
        image = DEFAULT_IMAGE
    with open(CHAIN_CAPS_JS, encoding="utf-8") as f:
        script = f.read()
    env = {k: v for k, v in os.environ.items() if k in _CHILD_ENV_KEEP or k.startswith(_CHILD_ENV_PREFIXES)}
    env.update(CAPS_RPCS=",".join(chain_caps_rpcs()), CAPS_MINERS=" ".join(sorted(set(miners))),
               CAPS_MODELS=" ".join(sorted(caps_models())),
               CAPS_KEYS=" ".join(sorted(x for x in set(miners) if _is_preferred(x, long_miners()))) if bare_open_max() else "")
    cmd = ["docker", "run", "--rm", "--network", "bridge", "-w", "/app", "--entrypoint", "node",
           "-e", "CAPS_RPCS", "-e", "CAPS_MINERS", "-e", "CAPS_MODELS", "-e", "CAPS_KEYS", image, "--input-type=module", "-e", script]
    if run is not None:
        return run(cmd, env, timeout)
    r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
    return r.stdout or ""


def apply_chain_caps(g: dict, rows: dict, now: int) -> dict:
    """Ghi vào trạng thái từng miner: cap (GFLOP/s, còn hạn) và ccap = [lúc đọc, còn hạn, vừa thêm kênh, tỉ lệ trống,
    số kênh đang giữ, phần công suất mỗi kênh (Gn/block)]. -> thống kê."""
    ms = g.setdefault("miners", {})
    stats = {"read": 0, "uncal": 0, "full": 0}
    for addr, d in (rows or {}).items():
        try:
            cap, free, rate = int(d.get("cap") or 0), int(d.get("free") or 0), int(d.get("rate") or 0)
        except (TypeError, ValueError):
            continue
        live = bool(d.get("live")) and cap > 0
        st = ms.setdefault(_mkey(addr), {})
        if live:
            st["cap"] = float(cap)
        st["ccap"] = [int(now), 1 if live else 0, 1 if d.get("fits") else 0,
                      round(free / cap, 3) if cap > 0 else 0.0, int(d.get("n") or 0), rate if live else 0]
        key, model = str(d.get("key") or "").lower(), str(d.get("model") or "").lower()
        if re.fullmatch(r"0x[0-9a-f]{64}", key) and _HASH_RE.match(model):
            st["ekey"] = [key, model]
        stats["read"] += 1
        stats["uncal"] += 0 if live else 1
        stats["full"] += 1 if live and not d.get("fits") else 0
    g["ccap_at"] = int(now)
    return stats


def chain_cap_block(st: dict, now: int) -> str:
    """Lý do bỏ qua miner theo số liệu on-chain, hoặc ''."""
    c = (st or {}).get("ccap")
    if not isinstance(c, list) or len(c) < 5:
        return ""
    age = now - int(c[0] or 0)
    if not c[1] and age <= CHAIN_CAPS_KEEP_SEC:
        return "uncalibrated"
    if c[1] and not c[2] and age <= CHAIN_CAPS_FRESH_SEC:
        return "chain_full"
    return ""


def chain_load_rank(st: dict, now: int) -> int:
    """0 = còn nhiều chỗ (>= 50% công suất trống), 1 = chưa biết / vừa, 2 = gần kín (< 15%)."""
    c = (st or {}).get("ccap")
    if not isinstance(c, list) or len(c) < 5 or not c[1] or now - int(c[0] or 0) > CHAIN_CAPS_FRESH_SEC:
        return 1
    return 0 if c[3] >= 0.5 else (1 if c[3] >= 0.15 else 2)


TURN_PER_CHANNEL_SEC = 0.18         # giây/lượt ~ 0.18 x giây mở -> chốt của kênh (trung vị 51 miner, 22/12)


def turn_sec_est(st: dict, net, now: int):
    """(giây/lượt, "đo" | "ước") — ví mình đo trong SLOW_SPEED_TTL_SEC, không thì ước từ explorer; (None, "") khi chưa biết."""
    st = st if isinstance(st, dict) else {}
    ts = st.get("turn_s")
    if isinstance(ts, (int, float)) and ts > 0 and now - int(st.get("turn_at") or 0) <= SLOW_SPEED_TTL_SEC:
        return float(ts), "đo"
    s = (net or {}).get("secs")
    if isinstance(s, (int, float)) and s > 0:
        return round(s * TURN_PER_CHANNEL_SEC, 1), "ước"
    return None, ""


def deposit_est(st: dict, net):
    """(mức cọc FLOP, "offer" | "ước") — offer miner ký gần nhất, không thì ước từ kênh PAID trên explorer; (None, "") khi chưa biết."""
    om = st.get("offer_min") if isinstance(st, dict) else None
    if isinstance(om, list) and len(om) == 2 and om[0]:
        return float(om[0]), "offer"
    d = (net or {}).get("dep")
    return (float(d), "ước") if isinstance(d, (int, float)) and d > 0 else (None, "")


def cheap_fast_cost(st: dict, net, now: int, limit) -> float:
    """Thấp = nên thử trước: cọc miner đòi / trần cọc một phiên + giây mỗi lượt / 120, hai phần ngang nhau.
    Chưa biết cọc hoặc tốc độ -> tính như đúng bằng mức trần (1.0), để miner có số liệu tốt đi trước."""
    om = (st or {}).get("offer_min") if isinstance(st, dict) else None
    dep = 1.0                                       # cọc lần ký gần nhất, không giới hạn tuổi: chỉ để xếp thứ tự
    if isinstance(om, list) and len(om) == 2 and limit and float(limit) > 0:
        dep = float(om[0] or 0) / float(limit)
    elif limit and float(limit) > 0 and deposit_est(st, net)[0] is not None:      # chưa từng ký offer cho mình: chỉ kéo lên trước
        dep = min(1.0, deposit_est(st, net)[0] / float(limit))
    t, _ = turn_sec_est(st, net, now)
    return round(dep + (1.0 if t is None else t / 120.0), 3)


GN_PER_PROMPT_BYTE = 12.1           # Gn chain tính cho mỗi byte đề (22/12: ~1,45 triệu Gn cho lượt 120 KB)
# Model nhỏ tốn ít việc hơn mỗi lượt. Tính bằng measuredGn của SDK 0.20.0 (đề 120 KB ~ 33 400 token): 14B 1,46 triệu Gn (đo thật
# 1,45), 4B 0,61 triệu. Trước 31/12 mọi miner đều tính như 14B nên miner 4B bị ước thiếu hơn một nửa số lượt.
MODEL_GN_PER_BYTE = {"qwen/qwen3-4b": 5.1}
HASH_GN_PER_BYTE = {"0xf2a08aee12ffc0695999ece482a09fc85dd3d6abed479ea7445533f42cc4da21": 5.1}      # qwen3-4b trên chain
BLOCK_SEC_EST = 1.7                 # giây/block đo thật 22/12 (chain ghi 1 giây)
CLOSE_UNKNOWN_SEC = 2400            # chưa biết phần chia: coi như phải chờ hết mức một phiên chờ được
CLOSE_BUCKET_SEC = 120              # chênh dưới chừng này coi như bằng nhau -> giữ thứ tự nhanh / nấc ổn định


def gn_per_byte(st: dict) -> float:
    """Gn chain tính cho mỗi byte đề ở miner này (`gnb`, đặt đầu lượt theo model); mặc định như 14B."""
    v = (st or {}).get("gnb")
    return float(v) if isinstance(v, (int, float)) and v > 0 else GN_PER_PROMPT_BYTE


def channel_share(st: dict, now: int) -> int:
    """Phần công suất miner dành cho MỖI kênh (Gn/block) đọc từ chain; 0 = chưa biết / quá cũ."""
    c = (st or {}).get("ccap")
    if not isinstance(c, list) or len(c) < 6 or now - int(c[0] or 0) > CHAIN_CAPS_KEEP_SEC:
        return 0
    return max(0, int(c[5] or 0))


def close_sec_est(st: dict, net, now: int) -> float:
    """Ước giây từ lúc mở tới lúc kênh đủ điều kiện đóng khi chạy đủ lượt: phần lâu hơn giữa miner trả lời xong và chain cho
    quyết toán (tổng Gn / phần chia mỗi kênh)."""
    n, share = mt_turns(), channel_share(st, now)
    size = _int_env("FLOP_DIRECT_LONG_PROMPT_BYTES", 0, 0, 200000) or 20000
    settle = n * size * gn_per_byte(st) / share * BLOCK_SEC_EST if share else CLOSE_UNKNOWN_SEC
    t, _ = turn_sec_est(st, net, now)
    return max(settle, n * (120.0 if t is None else t))


FEW_TURNS_BLOCK_SEC = 1.6           # giây/block để ước số lượt: hơi nhanh hơn mức đo 1,7-1,75 để không loại nhầm miner sát mức
CLOSE_SPARE_BLOCKS = 300            # block chừa cuối hạn kênh để miner chốt lên chain (cùng mức `spare` của flop.tooLong)
TURN_GN_PRICE = Decimal("0.00000002")   # FLOP mỗi Gn (giá qwen3-14b trên chain từ 21/12): dùng khi chưa đọc được giá trên chain
FUND_MARGIN = Decimal("1.1")        # dư cho lượt cuối (SDK đòi đủ tiền cho lượt LỚN NHẤT có thể) và đề dài ngắn khác nhau
FEW_TURNS_START_SEC = 90            # khởi động CLI + mở kênh, và 30 s SDK vá chừa trước mốc chờ


def mt_min_turns() -> int:
    """FLOP_DIRECT_MT_MIN_TURNS (0 = tắt): không mở kênh với miner mà phần công suất chia cho kênh không đủ quyết toán chừng
    này lượt (23/12: miner 3.628 Gn/block chỉ chạy được 3/10 lượt, vẫn tốn cọc 1,15 + phí mở như phiên đủ lượt)."""
    return min(_int_env("FLOP_DIRECT_MT_MIN_TURNS", 0, 0, 100), mt_turns()) if multiturn_on() else 0


def turns_fit(st: dict, now: int, session_sec: int = 0, block_sec: float = FEW_TURNS_BLOCK_SEC):
    """Số lượt miner quyết toán kịp trong một phiên (dài `session_sec` giây; 0 = phiên thường), cùng cách tính với flop.tooLong
    của SDK vá; None = chưa biết phần chia.
    Hạn kênh lấy theo offer gần nhất của miner (offer_dur); chưa biết thì chỉ tính theo thời hạn phiên."""
    share = channel_share(st, now)
    if not share:
        return None
    blocks = ((session_sec or mt_session_timeout(rpc_timeout_ms() // 1000)) - MT_CLOSE_MARGIN_SEC - FEW_TURNS_START_SEC) / block_sec
    od = st.get("offer_dur")
    if isinstance(od, list) and len(od) == 2 and int(od[0] or 0) > 0 and now - int(od[1] or 0) <= CHAIN_CAPS_KEEP_SEC:
        blocks = min(blocks, int(od[0]) - min(CLOSE_SPARE_BLOCKS, int(od[0]) * 3 // 10))
    size = _int_env("FLOP_DIRECT_LONG_PROMPT_BYTES", 0, 0, 200000) or 20000
    return max(0, int(share * blocks / (size * gn_per_byte(st)) - 0.05))


def min_deposit_flop() -> Decimal:
    """FLOP_DIRECT_MIN_DEPOSIT_FLOP (0 = tắt): cọc ít nhất chừng này cho mỗi phiên dù miner đòi ít hơn. Faucet chỉ cấp tiếp khi đã trả miner
    >= 0.425 FLOP từ lần cấp trước, miner nhận 85% cọc -> 0.5. 31/12: hai phiên cọc 0.25 mất hai lần phí mở mới đủ một lần xin."""
    try:
        v = Decimal(_env("FLOP_DIRECT_MIN_DEPOSIT_FLOP") or 0)
    except (InvalidOperation, ValueError):
        return Decimal(0)
    return v if v.is_finite() and v > 0 else Decimal(0)


def turns_deposit(g: dict, model_hash=None, turns: int = 0) -> Decimal:
    """Cọc tối thiểu (FLOP) để trả đủ `turns` lượt (0 = mt_turns()); 0 = không áp (FLOP_DIRECT_MT_MIN_TURNS tắt). SDK ngừng nhận lượt khi cọc còn
    lại không đủ một lượt nữa: 24/12 5EUSknVn đòi cọc 0,1 nên chỉ chạy 3/10 lượt mà vẫn tốn phí mở như phiên đủ lượt."""
    if not mt_min_turns():
        return Decimal(0)
    saved = g.get("gn_price") if isinstance(g.get("gn_price"), dict) else {}
    vals = [saved.get(str(model_hash).lower())] if model_hash and str(model_hash).lower() in saved else list(saved.values())
    try:
        price = max((Decimal(str(v)) for v in vals), default=Decimal(0))
    except ArithmeticError:
        price = Decimal(0)
    if not (price.is_finite() and price > 0):
        price = TURN_GN_PRICE
    size = _int_env("FLOP_DIRECT_LONG_PROMPT_BYTES", 0, 0, 200000) or 20000
    gnb = HASH_GN_PER_BYTE.get(str(model_hash or "").lower(), GN_PER_PROMPT_BYTE)
    need = (turns or mt_turns()) * size * Decimal(str(gnb)) * price * FUND_MARGIN
    return max(need.quantize(Decimal("0.01"), rounding=ROUND_UP), min_deposit_flop())


# PHIÊN DÀI (25/12): miner chia nhiều công suất cho mỗi kênh quyết toán kịp tới 36 lượt trong 25-40 phút (explorer 25/12: 36 kênh
# trên 45 triệu Gn với cọc <= 1,25). Phí mở kênh trả một lần nên phiên dài rẻ hơn nhiều trên mỗi Gn. Miner khác giữ mt_turns() lượt.
LONG_MIN_TURNS = 20                 # ước không tới chừng này lượt thì chạy phiên thường
LONG_SESSION_SEC = 3400             # phiên dài chờ lâu hơn phiên thường (3000) khi lượt chạy của bot còn đủ giờ
LONG_TURN_SEC = 55                  # giây/lượt giả định khi ví chưa từng chạy với miner này (25/12: 10 lượt đo 33-121 s)
# 30/12 (chủ ví): cọc tới 5 FLOP, tìm miner chạy hơn 120 lượt. Kênh thật 24 giờ qua: 121-163 lượt với cọc 3,6-4,8 FLOP trong 62-81 phút.
LONG_GATE_TURNS = 36                # chain kịp quyết toán chừng này lượt là được chạy phiên dài; số lượt thật tính riêng cho từng miner
MANY_TURNS = 120                    # "rất nhiều lượt": đi trước trong nhóm khi trần lượt cho phép
LONG_BLOCK_SEC = 2.3                # giây/block để ước số lượt vượt LONG_GATE_TURNS: đo 30/12 là 2,07, SDK vá tính chậm hơn 1,12 lần
LONG_FAST_TURN_SEC = 30             # giây/lượt giả định cho miner rất nhiều lượt mà ví chưa đo (nhanh nhất trên chain: 25)
LONG_LAST_TURN_SEC = 600            # chừa cho lượt cuối: chờ miner 300 s + gửi lại trong 240 s đầu + 30 s + chút dư


def long_group_sec() -> int:
    """FLOP_DIRECT_LONG_GROUP_SEC: thời hạn phiên của miner trong FLOP_DIRECT_LONG_MINERS (0 = tắt, dùng LONG_SESSION_SEC như miner khác).
    Nửa sau của nhóm được chia ~20-25 nghìn Gn/block nên chain cần 65-75 phút mới cho quyết toán ~30 lượt."""
    n = _int_env("FLOP_DIRECT_LONG_GROUP_SEC", 0, 0, 5200)
    return max(LONG_SESSION_SEC, n) if n else 0


def mt_turns_max() -> int:
    """FLOP_DIRECT_MT_TURNS_MAX (0 = tắt): số lượt tối đa của phiên dài trên miner đủ nhanh."""
    return _int_env("FLOP_DIRECT_MT_TURNS_MAX", 0, 0, 200)          # 200 = trần của tools/mt_agent.mjs


def long_fit(st: dict, now: int, session_sec: int) -> int:
    """Số lượt chain kịp quyết toán trong phiên dài `session_sec` giây. Tới LONG_GATE_TURNS thì ước như turns_fit; nhiều hơn thì tính theo
    tốc độ block thật, để không cọc cho những lượt SDK sẽ không nhận. 0 = chưa biết phần chia."""
    n = turns_fit(st, now, session_sec) or 0
    return n if n <= LONG_GATE_TURNS else max(LONG_GATE_TURNS, turns_fit(st, now, session_sec, LONG_BLOCK_SEC) or 0)


def many_turns(st: dict, now: int, session_sec: int) -> bool:
    """Miner chạy được từ MANY_TURNS lượt trong một phiên, khi FLOP_DIRECT_MT_TURNS_MAX cho phép nhiều như vậy."""
    return mt_turns_max() >= MANY_TURNS and long_fit(st, now, session_sec) >= MANY_TURNS and not slow_why(st, now)


def long_stop_sec(session_sec: int) -> int:
    """Phiên dài không bắt đầu lượt mới sau chừng này giây: lượt cuối phải xong trước mốc đóng kênh (MT_CLOSE_MARGIN_SEC)."""
    return session_sec - MT_CLOSE_MARGIN_SEC - FEW_TURNS_START_SEC - LONG_LAST_TURN_SEC


def offers_max_turns(offers) -> int:
    """maxTurns nhỏ nhất trong các offer SDK có thể chọn (đủ số đó là SDK đòi mở kênh MỚI); 0 = không đọc được."""
    try:
        return max(0, min(int(row["offer"]["maxTurns"]) for row in offers))
    except (KeyError, TypeError, ValueError):
        return 0


def long_plan(st: dict, now: int, offers, ask: Decimal, room: Decimal, session_sec: int, g: dict, model_hash=None,
              gate_sec: int = 0):
    """(số lượt, mức cọc) của phiên dài, hoặc None = chạy phiên thường. `ask` = cọc miner đòi, `room` = mức cọc cao nhất được
    đặt (trần phiên, số dư, trần ngày). Chưa biết phần chia hay maxTurns thì chạy phiên thường."""
    top = min(mt_turns_max(), offers_max_turns(offers))
    if not mt_min_turns() or top < max(LONG_MIN_TURNS, mt_turns() + 1):
        return None
    # "Đủ nhanh" = chain kịp quyết toán LONG_GATE_TURNS lượt (hay trần lượt, nếu thấp hơn) trong một phiên dài. Miner vừa sức hơn cũng chạy được 20-24 lượt nhưng phải
    # giữ kênh mở ~45 phút để chờ hạn mức: để chúng chạy phiên thường.
    # `gate_sec`: miner của nhóm nhiều lượt được xét theo thời hạn dài hơn của nhóm.
    if (turns_fit(st, now, gate_sec or LONG_SESSION_SEC) or 0) < min(mt_turns_max(), LONG_GATE_TURNS) or slow_why(st, now):
        return None
    top = min(top, long_fit(st, now, session_sec))
    # Chỉ tin tốc độ ví mình đo: số ước từ explorer (thời gian mở -> chốt) chấm oan đúng những miner hay chạy phiên dài.
    sec, src = turn_sec_est(st, None, now)
    sec = sec if src == "đo" else LONG_FAST_TURN_SEC if many_turns(st, now, gate_sec or LONG_SESSION_SEC) else LONG_TURN_SEC
    # Chỉ cọc thêm cho số lượt kịp chạy theo tốc độ đã biết; cọc miner đòi vốn đã trả được nhiều hơn thì cho chạy tới mức đó.
    n = min(top, int(mt_stop_sec(offers, long_stop_sec(session_sec)) / sec))
    while n >= LONG_MIN_TURNS and turns_deposit(g, model_hash, n) > room:
        n -= 1
    if n < LONG_MIN_TURNS:
        return None
    dep = max(ask, turns_deposit(g, model_hash, n))
    while n < top and turns_deposit(g, model_hash, n + 1) <= dep:
        n += 1
    return n, dep


def fill_plan(st: dict, now: int, offers, deposit: Decimal, session_sec: int, g: dict, model_hash=None) -> int:
    """Số lượt của phiên THƯỜNG khi mức cọc sẵn có trả được nhiều hơn mt_turns() lượt (0 = giữ mt_turns()). Đóng hợp tác là miner nhận cả
    cọc, nên cọc 1,25 mà chạy 10 lượt thì phần lớn bỏ không: chạy thêm tới mức chain kịp quyết toán trong phiên, KHÔNG cọc thêm."""
    top = min(mt_turns_max(), offers_max_turns(offers), turns_fit(st, now, session_sec) or 0)
    n = mt_turns()
    if not mt_min_turns() or top <= n or slow_why(st, now):
        return 0
    while n < top and turns_deposit(g, model_hash, n + 1) <= deposit:
        n += 1
    return n if n > mt_turns() else 0


MIN_SESSION_RECHECK_SEC = 180        # miner bị bỏ vì quá ít lượt: hỏi lại sau chừng này (phần chia đổi khi kênh khác đóng)


def min_session_turns() -> int:
    """FLOP_DIRECT_MIN_SESSION_TURNS (31/12, theo yêu cầu chủ ví; 0 = tắt): chỉ mở kênh khi phiên chạy được ít nhất chừng
    này lượt, tính theo kế hoạch đã gồm cọc miner đòi và phần công suất chain chia cho kênh. 30/12: miner 5Ci8KZWN đòi cọc
    4 FLOP nhưng chỉ quyết toán kịp 13 lượt."""
    return _int_env("FLOP_DIRECT_MIN_SESSION_TURNS", 0, 0, 156) if multiturn_on() else 0


def few_turns_block(st: dict, now: int) -> str:
    """Lý do bỏ qua miner vì không chạy đủ số lượt tối thiểu, hoặc ''. Chưa biết phần chia -> không chặn."""
    need = mt_min_turns()
    n = turns_fit(st, now) if need else None
    if n is None or n >= need:
        return ""
    return f"chỉ quyết toán kịp khoảng {n} lượt, cần ít nhất {need} (phần chia {channel_share(st, now)} Gn/block mỗi kênh)"


def share_reorder(items: list, dep, close) -> list:
    """Chỉ đổi chỗ các miner CỌC BẰNG NHAU với nhau, kênh đóng được sớm hơn đi trước: chỗ của từng mức cọc trong hàng giữ
    nguyên nên miner cọc cao không vượt thêm miner cọc thấp nào. Chưa biết cọc (None) thì đứng yên."""
    out, slots = list(items), {}
    for i, m in enumerate(items):
        if dep(m) is not None:
            slots.setdefault(dep(m), []).append(i)
    for idx in slots.values():
        for i, m in zip(idx, sorted((items[i] for i in idx), key=lambda m: int(close(m) // CLOSE_BUCKET_SEC))):
            out[i] = m
    return out


def slow_exclude_sec() -> int:
    """FLOP_DIRECT_SLOW_EXCLUDE_SEC (20/12, mặc định 86400; 0 = tắt): miner chậm theo số đo của CHÍNH ví bị loại hẳn
    chừng này giây (trước đây chỉ bị xếp sau)."""
    return _int_env("FLOP_DIRECT_SLOW_EXCLUDE_SEC", 86400, 0, 7 * 86400)


def min_cap_gfs() -> float:
    """FLOP_DIRECT_MIN_CAP_GFS (mặc định 0 = tắt): miner đã biết công suất hiệu chuẩn thấp hơn mức này thì loại."""
    try:
        return max(0.0, float(_env("FLOP_DIRECT_MIN_CAP_GFS") or 0))
    except ValueError:
        return 0.0


def slow_block(st: dict, now: int) -> str:
    """Lý do LOẠI miner vì chậm (đề dài 120 KB: miner yếu quá hạn gần như chắc chắn), hoặc ''."""
    st = st if isinstance(st, dict) else {}
    hold = slow_exclude_sec()
    if hold:
        fails = [t for t in (st.get("slow_fails") or []) if now - int(t) < min(hold, SLOW_FAIL_WINDOW_SEC)]
        if len(fails) >= SLOW_FAIL_MAX:
            return f"{len(fails)} lần quá hạn trong {min(hold, SLOW_FAIL_WINDOW_SEC) // 3600}h"
        lim = slow_turn_sec()
        ts = st.get("turn_s")
        if lim and isinstance(ts, (int, float)) and ts >= lim and now - int(st.get("turn_at") or 0) <= hold:
            return f"trung bình {ts:.0f}s/lượt >= {lim:g}s (đo {(now - int(st.get('turn_at') or 0)) // 60} phút trước)"
    mc = min_cap_gfs()
    cap = st.get("cap")
    if mc and isinstance(cap, (int, float)) and 0 < cap < mc:
        return f"công suất {cap:g} GFLOP/s < {mc:g}"
    return ""


def own_select_key(st: dict, now: int, total_opens: int) -> tuple:
    """Khoá xếp (nhỏ = thử trước) theo kết quả của chính ví. Sort ổn định: cùng khoá thì giữ thứ tự cũ."""
    st = st if isinstance(st, dict) else {}
    n = len(own_opens(st, now))
    if total_opens >= OWN_SHARE_MIN_N and n >= max(2, OWN_SHARE_MAX * total_opens):
        return (3, n, 0)                                    # đã chiếm quá phần: để miner khác trước
    hist = sorted(([int(h[0] or 0), h[1]] for h in (st.get("own_hist") or []) if isinstance(h, list) and len(h) == 2
                   and 0 <= now - int(h[0] or 0) <= OWN_HISTORY_SEC), key=lambda h: h[0])
    p, d = own_rate(st, now)
    if hist and hist[-1][1]:
        return (0, -rate_tier((p, d)), -hist[-1][0])        # vừa được trả với ví: dùng lại
    if not d:
        return (1, 0, 0)                                    # chưa có kết cục với ví
    return (2, -rate_tier((p, d)), 0)                       # có kết cục, gần nhất hỏng (đã qua thời gian tạm bỏ)


def miner_status_bad(info) -> str:
    """Lý do miner HỎNG RÕ RÀNG theo explorer (/api/miners/<addr>), hoặc ''. Không có dữ liệu -> ''."""
    if not isinstance(info, dict):
        return ""
    if info.get("blacklisted") is True:
        return "blacklisted"
    if info.get("isActive") is False:
        return "không active"
    av = info.get("availability")
    if isinstance(av, str) and av and av.lower() not in _MINER_OK_AVAIL:
        return f"availability={av[:20]}"
    return ""


def rate_tier(rate) -> int:
    """Bậc 0..10 từ (PAID, kết cục) đã làm trơn; không có dữ liệu -> 5 (trung tính)."""
    try:
        p, d = int(rate[0]), int(rate[1])
    except (TypeError, ValueError, IndexError):
        return 5
    if d <= 0 or not 0 <= p <= d:
        return 5
    return int(10 * (p + 1) / (d + 2))


def latest_outcome_paid(rows, now: int):
    """Kết cục của kênh GẦN NHẤT đã có kết cục của một miner (mọi agent): True = PAID, False = hoàn tiền hoặc còn khoá
    quá HEALTH_LOCKED_SEC, None = chưa có kênh nào có kết cục."""
    best = None
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        try:
            t = int(r.get("openedAt")) // 1000
        except (TypeError, ValueError):
            continue
        pay = str(r.get("paymentStatus") or "").upper()
        if pay == "PAID":
            ok = True
        elif pay == "REFUNDED" or now - t > HEALTH_LOCKED_SEC:
            ok = False
        else:
            continue
        if best is None or t > best[0]:
            best = (t, ok)
    return None if best is None else best[1]


def _health_on() -> bool:
    return _env("FLOP_DIRECT_HEALTH").lower() not in ("off", "0", "false", "no")


def _note_unknown(st: dict, since: int, nonce, escrow, day: str) -> None:
    """Ghi kèm khoản giữ "không rõ kết quả" của một miner: nonce ví TRƯỚC phiên (None = không đọc được -> không gỡ
    sớm), giờ giữ (= ts của khoản giữ escrow trong `unknown_escrow`), escrow và ngày UTC đã cộng vào trần ngày."""
    old = st.get("unknown_nonce")
    if (isinstance(old, int) and isinstance(nonce, int) and not isinstance(nonce, bool)
            and abs(int(since) - int(st.get("unknown_since") or 0)) <= UNKNOWN_HOLD_SEC):
        # Hai phiên cùng lúc trên một miner đều không rõ kết quả: giữ nonce THẤP hơn, kẻo phiên sau "chưa gửi gì" gỡ luôn khoản
        # giữ của phiên trước (phiên đó có thể đã mở kênh).
        nonce = min(old, nonce)
    st["unknown_since"] = int(since)
    if isinstance(nonce, int) and not isinstance(nonce, bool) and nonce >= 0:
        st["unknown_nonce"] = nonce
    else:
        st.pop("unknown_nonce", None)
    st["unknown_escrow"] = str(escrow) if escrow is not None else None
    st["unknown_day"] = day


_FORGET_RE = re.compile(r"^0x[0-9a-fA-F]{12,64}$")
# Giao dịch của CHÍNH ví đóng kênh và hoàn escrow về ví: force-open miner không xác nhận thì CLI gọi expireForceOpen.
# Explorer xoá luôn kênh đó (404) -> trước đây kênh LỖI nằm chờ MISSING_DROP_SEC (48 giờ) và chặn miner suốt thời gian đó.
_REFUND_CALLS = {"expireforceopen", "timeout"}


def refunded_channel_ids(txs) -> set:
    """Id kênh (chữ thường) mà ví đã đóng-hoàn-tiền THÀNH CÔNG (computeChannel.expireForceOpen / timeout) trong các
    giao dịch explorer `txs` (/api/accounts/<ví>/transactions: method, section, params, success)."""
    out = set()
    for t in txs or []:
        if not isinstance(t, dict) or t.get("success") is not True:
            continue
        if str(t.get("section") or "").lower() != "computechannel":
            continue
        if str(t.get("method") or "").lower() not in _REFUND_CALLS:
            continue
        params = t.get("params")
        cid = str(params[0]) if isinstance(params, list) and params else ""
        if _CHANNEL_RE.match(cid):
            out.add(cid.lower())
    return out


def forget_channels(g: dict, ms: dict, *, now: int, fetch_channel, log=print) -> list:
    """Operator xác nhận (FLOP_DIRECT_FORGET = các id/tiền tố id kênh, >= 12 hex, ngăn bởi dấu phẩy/khoảng trắng) rằng
    những kênh LỖI đang chờ chưa từng được mở — vd. "open submission outcome unknown" trước khi có gỡ-theo-nonce: kênh
    lỗi chặn miner tới MISSING_DROP_SEC (48 giờ). Chỉ bỏ kênh vừa (a) có cờ lỗi, vừa (b) explorer KHÔNG có (404): kênh
    thật thì giữ nguyên dù operator ghi nhầm. Bỏ kênh = hết chặn miner đó (cả khoản giữ 6 giờ của cùng phiên), bỏ khoản
    giữ escrow mồ côi của phiên, trả lại phần trần ngày nếu cùng ngày UTC. Trả danh sách id đã bỏ."""
    raw = _env("FLOP_DIRECT_FORGET")
    if not raw:
        return []
    prefixes = [x.lower() for x in re.split(r"[\s,;]+", raw) if _FORGET_RE.match(x)]
    if not prefixes:
        return []
    day = time.strftime("%Y-%m-%d", time.gmtime(now))
    keep, gone = [], []
    for p in g.get("pending") or []:
        cid = str(p.get("channel") or "").lower() if isinstance(p, dict) else ""
        if not (cid and p.get("error") and any(cid.startswith(x) for x in prefixes)):
            keep.append(p)
            continue
        try:
            info = fetch_channel(cid)
        except Exception:
            keep.append(p)                              # không đọc được explorer: không bỏ
            continue
        if info is not None:
            keep.append(p)                              # kênh CÓ trên explorer: không phải kênh ma
            continue
        gone.append(cid)
        ts = int(p.get("ts") or 0)
        k = _mkey(p.get("miner") or "") if p.get("miner") else None
        st = ms.get(k) if k else None
        if isinstance(st, dict) and int(st.get("unknown_until") or 0) <= ts + UNKNOWN_HOLD_SEC + 120:
            for f in ("unknown_until", "unknown_nonce", "unknown_since", "unknown_escrow", "unknown_day"):
                st.pop(f, None)
        g["unknown_escrow"] = [h for h in (g.get("unknown_escrow") or [])
                               if not (_hold_ok(h) and abs(int(h[0] or 0) - ts) <= 5 and len(h) >= 4
                                       and h[3] and k and _mkey(h[3]) == k)]
        ds = g.get("day") if isinstance(g.get("day"), dict) else None
        try:
            esc = float(p.get("max_flop") or 0)
        except (TypeError, ValueError):
            esc = 0.0
        if ds and ds.get("day") == day == time.strftime("%Y-%m-%d", time.gmtime(ts)) and esc > 0:
            g["day"] = {"day": day, "escrow": round(max(0.0, float(ds.get("escrow") or 0) - esc), 9)}
        _mark_done(g, cid)
        log(f"[direct] bỏ kênh lỗi {cid[:14]}… (FLOP_DIRECT_FORGET, explorer không có) — gỡ chặn miner "
            f"{str(p.get('miner') or '')[:8]}…")
    if gone:
        g["pending"] = keep
        if not g.get("unknown_escrow"):
            g.pop("orphan_since", None)
            g.pop("orphan_last", None)
    return gone


def release_unknown_holds(g: dict, ms: dict, *, now: int, addr: str, nonce_fn, log=print) -> int:
    """Gỡ khoản giữ "không rõ kết quả" của các miner khi chain CHỨNG MINH phiên đó không gửi được gì: đã qua
    NONCE_RELEASE_SEC và nonce ví hiện tại == nonce lúc bắt đầu phiên. Gỡ: hết chặn miner, bỏ khoản giữ escrow mồ côi
    và kênh LỖI của đúng phiên đó, trả lại phần trần ngày (nếu còn cùng ngày UTC). Nonce đã tăng (có thể đã mở kênh)
    hoặc không đọc được -> giữ nguyên như cũ. Trả số miner được gỡ."""
    if nonce_fn is None:
        return 0
    due = [(k, st) for k, st in ms.items() if isinstance(st, dict) and int(st.get("unknown_until") or 0) > now
           and isinstance(st.get("unknown_nonce"), int)
           and now - int(st.get("unknown_since") or now) >= NONCE_RELEASE_SEC]
    if not due:
        return 0
    try:
        cur = nonce_fn(addr)
    except Exception:
        cur = None
    if not isinstance(cur, int) or isinstance(cur, bool):
        return 0
    freed = 0
    day = time.strftime("%Y-%m-%d", time.gmtime(now))
    for k, st in due:
        if cur != st["unknown_nonce"]:
            continue                                   # ví đã gửi giao dịch từ lúc đó: để đối soát kênh mồ côi xử lý
        since = int(st.get("unknown_since") or 0)
        g["unknown_escrow"] = [h for h in (g.get("unknown_escrow") or [])
                               if not (_hold_ok(h) and int(h[0] or 0) == since and len(h) >= 4
                                       and h[3] and _mkey(h[3]) == k)]
        g["pending"] = [p for p in (g.get("pending") or [])
                        if not (isinstance(p, dict) and p.get("error") and int(p.get("ts") or 0) == since
                                and p.get("miner") and _mkey(p["miner"]) == k)]
        ds = g.get("day") if isinstance(g.get("day"), dict) else None
        try:
            esc = float(st.get("unknown_escrow") or 0)
        except (TypeError, ValueError):
            esc = 0.0
        if ds and ds.get("day") == day == st.get("unknown_day") and esc > 0:
            g["day"] = {"day": day, "escrow": round(max(0.0, float(ds.get("escrow") or 0) - esc), 9)}
        for f in ("unknown_until", "unknown_nonce", "unknown_since", "unknown_escrow", "unknown_day"):
            st.pop(f, None)
        freed += 1
        log(f"[direct] gỡ khoản giữ miner {k[:8]}…: nonce ví vẫn {cur} — phiên trước không gửi được giao dịch nào")
    if freed and not g.get("unknown_escrow"):
        g.pop("orphan_since", None)
        g.pop("orphan_last", None)
    return freed


def _release_session_hold(ms: dict, p: dict) -> bool:
    """Kênh LỖI `p` (CLI báo id kênh kèm lỗi) đã có kết cục trên chain -> bỏ khoản giữ 6 giờ của ĐÚNG phiên đó
    (`hold` của kênh == unknown_since của miner). Kênh mồ côi tìm lại qua explorer không có `hold`: giữ như cũ."""
    if not (isinstance(p, dict) and p.get("error") and p.get("miner")):
        return False
    # Bản ghi cũ (trước khi có `hold`): kênh do CLI báo id có `model`, kênh mồ côi thì không; ts == giờ phiên.
    mark = p.get("hold") or (p.get("ts") if p.get("model") else None)
    if not mark:
        return False
    st = ms.get(_mkey(p["miner"]))
    if not isinstance(st, dict) or int(st.get("unknown_until") or 0) <= 0:
        return False
    if int(st.get("unknown_since") or -1) != int(mark):
        return False
    for f in ("unknown_until", "unknown_nonce", "unknown_since", "unknown_escrow", "unknown_day"):
        st.pop(f, None)
    return True


def _close_refunded(g: dict, ms: dict, p: dict, now: int, escrow=None) -> None:
    """Kênh `p` đã đóng và escrow về ví: thống kê, gỡ khoản giữ của phiên, đánh dấu xong, và trả phần giữ trong trần
    NGÀY (nếu kênh mở hôm nay) — kẻo miner hay hoàn kênh làm cạn trần ngày mà không chi được gì (~20 lần hoàn 100 FLOP
    = hết 2000). Kênh mở hôm trước: trần ngày đó đã qua. `escrow` (Decimal) dùng khi bản ghi không có max_flop."""
    st = dict(g.get("stats") or {})
    st["refunded"] = int(st.get("refunded") or 0) + 1
    g["stats"] = st
    _release_session_hold(ms, p)
    if not p.get("no_blame") and not p.get("own_noted"):
        own_note(ms, p.get("miner"), False, now)
    if not p.get("error") and not p.get("no_blame"):
        # Kênh phiên đã báo "xong" mà rốt cuộc bị hoàn. Kênh LỖI / mồ côi đã được đếm lúc phiên thất bại — không đếm lại.
        breaker_fail(g, p.get("miner"), f"kênh {str(p.get('channel') or '')[:12]}… bị hoàn (không PAID)", now)
    _mark_done(g, p["channel"])
    today = time.strftime("%Y-%m-%d", time.gmtime(now))
    dd = g.get("day") if isinstance(g.get("day"), dict) else {}
    if dd.get("day") == today and time.strftime("%Y-%m-%d", time.gmtime(int(p.get("ts") or 0))) == today:
        try:
            esc = Decimal(str(p["max_flop"])) if p.get("max_flop") else escrow
        except (InvalidOperation, ValueError):
            esc = None
        if esc:
            g["day"] = {"day": today, "escrow": round(max(0.0, float(dd.get("escrow") or 0) - float(esc)), 9)}


# Offer KÝ SẴN do miner tự cấp: POST <endpoint>/session/offer (đường SDK LongSession.requestOffer). Testnet không còn
# indexer công khai cho /api/session-offers (FLOPScan trả 404 từ 03/12), nên `session run --via offer` không tìm được
# offer nào và kênh force thì miner không xác nhận (offer 04/12 đòi minEscrow từ 0.5 tới hàng chục FLOP; force 0.5 FLOP
# dưới mức đó chỉ hết hạn rồi hoàn). Agent tự xin offer, rồi phục vụ lại cho CLI qua một "indexer" tạm trên máy chạy
# (OfferRelay) — CLI vẫn tự kiểm chữ ký miner, hạn và nonce trên chain như với indexer thật.
OFFER_RESPONSE_MAX = 64 * 1024


OFFER_STATUS = {}   # endpoint -> lý do miner không cấp offer lần gần nhất (HTTP mã / dữ liệu sai), để ghi log


OFFER_BUSY_RETRIES = 2          # miner hết chỗ nhưng hẹn thử lại sau vài giây: thử lại tối đa 2 lần trong lượt
OFFER_BUSY_RETRY_MAX_SEC = 10


def _offer_busy_retry_after(r):
    """Giây miner hẹn thử lại khi 503 vì HẾT CHỖ (no free capacity / headroom / standby); None = không thử lại."""
    if getattr(r, "status_code", 0) != 503:
        return None
    try:
        body = r.json()
    except Exception:
        return None
    if not isinstance(body, dict):
        return None
    err = (str(body.get("error") or "") + " " + str(body.get("code") or "")).lower()
    if not any(k in err for k in ("no free capacity", "headroom", "capacity_full", "standby")):
        return None
    try:
        ra = float(body.get("retry_after_seconds"))
    except (TypeError, ValueError):
        ra = 3.0 if "no free capacity" in err else None
    return ra if ra is not None and 0 <= ra <= OFFER_BUSY_RETRY_MAX_SEC else None


def request_offer(endpoint: str, post=None, timeout: int = 15, sleep=None, retries: int = OFFER_BUSY_RETRIES) -> list:
    """[dòng offer] miner vừa ký ({"offer": {...}, "minerSignature": ...}), [] khi miner không cấp (404/401/402/503…).
    Miner hết chỗ mà hẹn lại vài giây -> chờ đúng hẹn rồi xin lại (tối đa OFFER_BUSY_RETRIES lần).
    Không ký gì, không mở kênh, không tốn FLOP."""
    if post is None:
        import requests
        post = requests.post
    if sleep is None:
        sleep = time.sleep
    for _i in range(retries + 1):
        r = post(str(endpoint).rstrip("/") + "/session/offer", data=b"", timeout=timeout, allow_redirects=False,
                 headers={"User-Agent": "agent-flop-direct/1"})
        ra = _offer_busy_retry_after(r) if _i < retries else None
        if ra is None:
            break
        sleep(max(1.0, ra))
    ep = str(endpoint).rstrip("/")
    if getattr(r, "status_code", 0) != 200:
        txt = ""
        try:
            txt = str((getattr(r, "text", "") or "")[:80]).replace("\n", " ")
        except Exception:
            pass
        OFFER_STATUS[ep] = f"HTTP {getattr(r, 'status_code', '?')}" + (f" {txt}" if txt else "")
        return []
    body = getattr(r, "content", b"") or b""
    if len(body) > OFFER_RESPONSE_MAX:
        OFFER_STATUS[ep] = "offer quá lớn"
        return []
    row = r.json()
    o = row.get("offer") if isinstance(row, dict) else None
    if not isinstance(o, dict) or not isinstance(row.get("minerSignature"), str):
        OFFER_STATUS[ep] = "offer thiếu chữ ký"
        return []
    OFFER_STATUS.pop(ep, None)
    return [row]


def offer_asks() -> int:
    """Số lần xin offer ở một miner mỗi lượt (21/12): miner cấp offer KHÁC nonce mỗi lần xin thì agent có nhiều offer cùng
    giá để xáo. Mặc định 1 (21/12): miner giới hạn số offer chưa dùng ("no free capacity for another offer"), xin thừa
    làm cạn offer của agent khác và gọi miner vô ích."""
    try:
        return max(1, min(5, int(_env("FLOP_DIRECT_OFFER_ASKS") or 1)))
    except ValueError:
        return 1


def _offer_nonce(row) -> str:
    o = row.get("offer") if isinstance(row, dict) else None
    return str(o.get("nonce")) if isinstance(o, dict) and o.get("nonce") is not None else ""


def watch_offer(endpoint: str) -> list:
    """request_offer cho lúc canh chỗ: một lần, chờ ngắn — vòng canh sau sẽ hỏi lại."""
    return request_offer(endpoint, timeout=SLOT_WATCH_TIMEOUT, retries=0)


def offer_rows_min(rows) -> Decimal | None:
    """minEscrow (FLOP) thấp nhất trong các offer, None nếu không đọc được."""
    v = [_flop((r.get("offer") or {}).get("minEscrow")) for r in rows or [] if isinstance(r, dict)]
    return min((x for x in v if x is not None), default=None)


def poll_offers(ask, endpoints, need: int = 1, limit=None, bare_ok=None) -> dict:
    """{endpoint: [offer]} — hỏi song song từng nhóm SLOT_WATCH_BATCH endpoint, dừng khi đã có `need` miner ký với cọc
    không quá `limit` (hoặc `bare_ok(endpoint)`: mở thẳng được nên
    không theo giá trong offer). Endpoint chưa hỏi tới thì không có trong kết quả; lý do không ký nằm ở OFFER_STATUS."""
    def usable(ep, rows):
        low = offer_rows_min(rows)
        return bool(rows) and (not (limit and low is not None and low > Decimal(str(limit))) or bool(bare_ok and bare_ok(ep)))
    from concurrent.futures import ThreadPoolExecutor

    def one(ep):
        OFFER_STATUS.pop(ep, None)
        try:
            return list(ask(ep) or [])
        except Exception as e:
            OFFER_STATUS[ep] = f"lỗi kết nối {type(e).__name__}"
            return []
    out = {}
    with ThreadPoolExecutor(max_workers=SLOT_WATCH_BATCH) as ex:
        for i in range(0, len(endpoints), SLOT_WATCH_BATCH):
            part = endpoints[i:i + SLOT_WATCH_BATCH]
            out.update(zip(part, ex.map(one, part)))
            if sum(1 for k, v in out.items() if usable(k, v)) >= need:
                break
    return out


def ask_offers(request_offer_fn, endpoint, *, n=None, log=print, miner="") -> list:
    """Xin offer tới `n` lần, gộp các offer KHÁC nonce. Dừng ngay khi miner trả lại nonce đã có (miner chỉ có một offer
    đang mở) hoặc không cấp nữa — không xin dồn vô ích. Không ký gì, không tốn FLOP."""
    n = offer_asks() if n is None else n
    rows, seen = [], set()
    for i in range(n):
        try:
            got = list(request_offer_fn(endpoint) or [])
        except Exception:
            if i == 0:
                raise
            break
        new = [r for r in got if _offer_nonce(r) not in seen]
        if not new:
            break
        for r in new:
            seen.add(_offer_nonce(r))
        rows += new
        if not _offer_nonce(new[0]):
            break                                    # offer không có nonce -> không phân biệt được, thôi xin thêm
    if len(rows) > 1:
        log(f"[direct] miner {str(miner)[:8]}… cấp {len(rows)} offer khác nonce — xáo thứ tự trước khi đưa SDK")
    return rows


def shuffle_offers(rows) -> list:
    """Xáo NGẪU NHIÊN thứ tự offer (21/12). SDK chọn offer cọc thấp nhất, bằng nhau thì maxTurns cao nhất, vẫn bằng
    thì offer ĐẦU danh sách (sort ổn định) — mọi agent dùng SDK đọc cùng mailbox nên cùng nhắm một offer; ai gửi giao
    dịch trước thắng, người chậm gặp "no live signed offer" (không phí) hoặc OfferNonceUsed (mất phí mở). Xáo cả danh
    sách: SDK vẫn chọn offer rẻ nhất (sort lại theo giá), chỉ trong nhóm cùng giá là lấy một offer ngẫu nhiên. Offer
    vẫn là offer thật miner ký; SDK tự kiểm chữ ký và nonce đã dùng trên chain."""
    import random
    out = list(rows or [])
    random.SystemRandom().shuffle(out)
    return out


class OfferRelay:
    """Indexer tạm (GET /api/session-offers) cho CLI, chỉ phục vụ offer miner vừa ký cho agent này. Offer là điều khoản
    CÔNG KHAI có chữ ký miner (không bí mật). Lắng nghe trên mọi giao diện vì container CLI (mạng bridge) gọi vào qua
    host.docker.internal; runner GitHub không nhận kết nối từ ngoài."""

    def __init__(self):
        import http.server
        import threading
        import urllib.parse
        rows = self.rows = {}

        class H(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                u = urllib.parse.urlparse(self.path)
                if u.path.rstrip("/") != "/api/session-offers":
                    self.send_response(404)
                    self.end_headers()
                    return
                q = urllib.parse.parse_qs(u.query)
                miner = (q.get("miner") or [""])[0]
                model = (q.get("model") or [""])[0].lower()
                data = [r for r in rows.get(_mkey(miner), [])
                        if not model or str((r.get("offer") or {}).get("modelHash") or "").lower() == model]
                body = json.dumps({"data": data}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        self.server = http.server.ThreadingHTTPServer(("0.0.0.0", 0), H)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def put(self, miner: str, rows: list) -> None:
        self.rows[_mkey(miner)] = shuffle_offers(rows)

    def url(self) -> str:
        docker = not _env("FLOP_DIRECT_CLI") and docker_network() != "host"
        return f"http://{'host.docker.internal' if docker else '127.0.0.1'}:{self.port}"

    def close(self) -> None:
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass


PARALLEL_STAGGER_SEC = 45          # chờ giữa hai lần mở song song (tx mở kênh sau dùng nonce mới của ví)
_sleep = time.sleep


def parallel_sessions() -> int:
    """FLOP_DIRECT_PARALLEL: số phiên chạy CÙNG LÚC trong một lượt. 1 = tuần tự như cũ; kẹp 1..5."""
    try:
        return max(1, min(5, int(_env("FLOP_DIRECT_PARALLEL") or 1)))
    except ValueError:
        return 1


DOUBLE_MIN_TURNS = 30               # miner quyết toán kịp chừng này lượt mỗi kênh thì mới được nhận phiên thứ hai cùng lúc


def sessions_per_miner() -> int:
    """FLOP_DIRECT_SESSIONS_PER_MINER: số phiên cùng lúc trên MỘT miner; kẹp 1..2, mặc định 1. Phiên thứ hai chỉ mở với miner
    nhanh (DOUBLE_MIN_TURNS), khi không còn miner nhanh nào khác nhận được phiên; tổng vẫn theo FLOP_DIRECT_PARALLEL."""
    return _int_env("FLOP_DIRECT_SESSIONS_PER_MINER", 1, 1, 2)


def _fee_refused(rc, so, se) -> bool:
    """CLI từ chối mở phiên vì hệ số phí chain vượt trần (trước khi gửi giao dịch nào -> không tốn phí)."""
    txt = f"{so or ''}\n{se or ''}"
    return rc not in (0, None) and "fee multiplier" in txt and "exceeds ceiling" in txt


# ---- Kênh nhiều lượt (17/12): voucher tính theo tính toán thật, nên MỘT kênh cọc nhỏ chạy nhiều lượt nối tiếp ngữ
# cảnh. `session run` chỉ chạy 1 lượt rồi đóng; `flop launch claude --pay wallet` mở kênh bằng LongSession của SDK
# (offer miner ký, không force), dựng proxy cục bộ rồi chạy lệnh `claude` — ở đây là tools/mt_agent.mjs (gửi N lượt
# /v1/chat/completions), xong thì CLI đóng kênh hợp tác. Id kênh đọc từ journal của SDK trong thư mục tạm.
MT_AGENT_JS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools", "mt_agent.mjs")
MT_CLOSE_MARGIN_SEC = 600            # đóng kênh + settle sau lượt cuối
# Danh mục của gateway hỏng (đọc không được, sai dạng, HTTP lỗi): không miner nào có lỗi, và chưa có kênh nào.
_CATALOG_DOWN = ("could not read the live model catalog", "the live model catalog is malformed",
                 "the live model catalog at ")
CATALOG_BACKOFF_SEC = 120
_MODEL_NOT_LISTED = "/v1/models right now"        # chỉ model này vắng mặt: miner chạy model khác vẫn mở được
_MT_CATALOG_FLAKY = ("no unique price for miner", _MODEL_NOT_LISTED, *_CATALOG_DOWN)


def multiturn_on() -> bool:
    """FLOP_DIRECT_MULTITURN: on (mặc định) = một kênh nhiều lượt; off = `session run` một lượt như cũ."""
    return _env("FLOP_DIRECT_MULTITURN").lower() not in ("off", "0", "false", "no")


def _int_env(name: str, default: int, lo: int, hi: int) -> int:
    try:
        return max(lo, min(hi, int(_env(name) or default)))
    except ValueError:
        return default


def mt_turns() -> int:
    """FLOP_DIRECT_MT_TURNS: số lượt tối đa trong một kênh (mặc định 5). Một lượt hỏng là SDK bỏ dở cả kênh (miner
    không được trả); 18/12 hai kênh 10 lượt hỏng ở lượt 9 và 10, m02 hỏng ở lượt 6 -> kênh ngắn hơn, đóng hợp tác chắc hơn."""
    return _int_env("FLOP_DIRECT_MT_TURNS", 3, 1, 100)


def mt_keep_turns() -> int:
    """FLOP_DIRECT_MT_KEEP_TURNS: số câu trả lời trước giữ trong đề mỗi lượt (mặc định 2). Đề ngắn -> miner xử lý nhanh,
    ít quá hạn ở lượt cuối; số token ra mỗi lượt không đổi."""
    return _int_env("FLOP_DIRECT_MT_KEEP_TURNS", 2, 1, 50)


def mt_max_sec() -> int:
    """FLOP_DIRECT_MT_MAX_SEC: không bắt đầu lượt mới sau chừng này giây (mặc định 600 = 10 phút, đủ cho 5 lượt ~1–2 phút). Kênh càng dài càng dễ
    gặp WS RPC đứt (17/12: đứt sau ~11 và ~38 phút) — CLI chết thì kênh không đóng hợp tác, miner không được trả."""
    return _int_env("FLOP_DIRECT_MT_MAX_SEC", 600, 120, 3000)


MT_SDK_TURN_WINDOW_SEC = 600       # TURN_TIMEOUT_SECONDS của CLI: kênh còn ít hơn chừng này thì SDK không nhận lượt mới


MT_MIN_BLOCK_SEC = 1.4             # giây/block thấp nhất dùng để đổi hạn kênh (block) ra giây


def mt_stop_sec(offers, limit: int = 0) -> int:
    """Không bắt đầu lượt mới sau chừng này giây: mt_max_sec, nhưng ngắn hơn khi offer ngắn (22/12, 8 lượt): quá mốc
    maxDuration - 600 s thì SDK đóng kênh và đòi mở kênh MỚI cho lượt kế. `offers` = các offer SDK có thể chọn.
    `limit` thay cho mt_max_sec (phiên dài)."""
    # maxDuration tính bằng BLOCK, thực tế 1,45-2,0 giây/block (22/12): tính 1 giây thì offer 1200 block chỉ được nhận lượt 570 s.
    # Lấy mức nhanh nhất từng đo, bớt chút; nếu chain chạy nhanh hơn thì SDK tự thôi nhận lượt và đóng kênh như thường.
    durs = []
    for row in offers or []:
        try:
            durs.append(int(str((row.get("offer") or {}).get("maxDuration"))))
        except (AttributeError, TypeError, ValueError):
            continue
    if not durs or min(durs) <= 0:
        return limit or mt_max_sec()
    return max(60, min(limit or mt_max_sec(), int((min(durs) - MT_SDK_TURN_WINDOW_SEC) * MT_MIN_BLOCK_SEC) - 30))


def mt_min_sec(stop_sec: int = 0) -> int:
    """FLOP_DIRECT_MT_MIN_SEC (0 = tắt): phiên kéo dài ít nhất chừng này giây rồi mới đóng kênh, các lượt giãn đều trong
    khoảng đó. Chain chỉ cho quyết toán theo thời gian kênh đã mở: miner nhanh xong 8 lượt trong 2 phút thì cũng phải chờ.
    Không quá mốc dừng của phiên (offer ngắn: kênh phải còn hạn để đóng)."""
    return min(_int_env("FLOP_DIRECT_MT_MIN_SEC", 0, 0, 1800), stop_sec or mt_max_sec())


SLOW_STOP_REST_SEC = 6 * 3600       # miner vừa làm phiên phải đóng sớm vì chậm: nghỉ chừng này rồi mới mở lại
MT_SLOW_MAX_SEC = 200              # một lượt lâu hơn chừng này: đóng kênh ngay (miner tự cắt lượt ở ~240 s)


def mt_slow_sec() -> int:
    """FLOP_DIRECT_MT_SLOW_SEC (mặc định 150; 0 = tắt): lượt thứ hai lâu hơn chừng này giây, hoặc một lượt quá MT_SLOW_MAX_SEC, thì
    thôi nhận lượt và đóng kênh để được trả phần đã chạy. Log của ví tới 25/12: phiên duy nhất hỏng giữa chừng (7 lượt, miner
    báo gpu_busy) có hai lượt 184 và 218 giây trước đó."""
    return _int_env("FLOP_DIRECT_MT_SLOW_SEC", 150, 0, 900)


MT_WARMUP_CHARS = (4000, 40000)    # cỡ đề của lượt 1, lượt 2; từ lượt 3 gửi cả đề
MT_WARMUP_MIN_TURNS = 8            # phiên ngắn hơn chừng này thì không khởi động dần (mất quá nhiều việc)


def mt_warmup(prompt: str, turns: int) -> list:
    """FLOP_DIRECT_MT_WARMUP ("4000,40000" mặc định; off = tắt): cỡ đề (ký tự) của các lượt đầu. 30/12: đề 120 KB ngay lượt 1 làm
    miner đang đông quá giờ -> 0 lượt, không có gì để quyết toán, kẹt 4,97 FLOP. [] = gửi cả đề từ lượt 1."""
    v = _env("FLOP_DIRECT_MT_WARMUP").lower()
    if v in ("off", "0", "false", "no") or turns < MT_WARMUP_MIN_TURNS:
        return []
    try:
        sizes = [int(x) for x in v.split(",")] if v else list(MT_WARMUP_CHARS)
    except ValueError:
        sizes = list(MT_WARMUP_CHARS)
    return [n for n in sorted(sizes) if 1000 <= n < len(prompt)][:4]


def mt_turn_ms() -> int:
    """Agent giả chờ một lượt tối đa chừng này: SDK chờ miner + 30 s + kết nối lại miner + chờ block chốt trước khi ký
    + xin lại offer hết hạn (tổng <= 900 s, trần của agent giả). Bỏ lượt đầu sớm hơn SDK là bỏ kênh vừa cọc."""
    return ((turn_timeout_ms() or 60000) + 30000 + (MINER_RETRY_WINDOW_MS + MINER_BUSY_FIRST_MS if miner_retries() else 0)
            + rpc_lag_wait_sec() * 1000 + OFFER_WAIT_MS)


def mt_wait_ms() -> int:
    """Agent giả chờ một lượt tối đa chừng này. Rộng hơn mọi cách SDK vá có thể chờ (lượt đầu gồm cả mở kênh, xin vào kênh, gửi lại),
    vì bỏ lượt trước SDK là bỏ kênh đã cọc. Giờ thật do hook chặn theo giờ đóng kênh của phiên và hạn kênh."""
    if not miner_retries():
        return mt_turn_ms()
    return (rpc_lag_wait_sec() * 1000 + OFFER_WAIT_MS + ADMIT_WAIT_MS + 90_000 + TURN_RETRY_MAX_MS + 90_000
            + max(TURN_SILENT_MS, turn_timeout_ms()) + 30_000)


def mt_session_timeout(rpc_s: int) -> int:
    """FLOP_DIRECT_MT_SESSION_SEC (mặc định 3000, trần 3000 — vừa direct_deadline): tổng thời gian tối đa của một phiên
    nhiều lượt. Không thấp hơn mức cần để CLI tự đóng kênh: các lượt + lượt cuối + đóng kênh + kết nối RPC."""
    need = mt_max_sec() + max(600, mt_turn_ms() // 1000) + MT_CLOSE_MARGIN_SEC + rpc_s
    return max(need, _int_env("FLOP_DIRECT_MT_SESSION_SEC", 3000, 600, 3000))


# computeChannel.minerCapacityReservations (Blake2_128Concat): Vec<{channelId 32 byte, rateGnPerSec u64, lapsesAt u32}>
_CAP_RES_PREFIX = "0x130ba67ef498736437f36679a246a754b9293717e522de6a6ee9f47d28822524"
_CAP_RES_SIZE = 44


def chain_reserved(call, miner: str) -> int:
    """Công suất (Gn/block) các kênh đang giữ ở miner, đọc ở block MỚI NHẤT bằng RPC HTTP. `call(method, params)`. Lỗi / sai dạng -> ném."""
    pk = fg.account_pubkey(miner)
    if pk is None:
        raise ValueError("địa chỉ miner sai")
    raw = call("state_getStorage", [_CAP_RES_PREFIX + hashlib.blake2b(pk, digest_size=16).hexdigest() + pk.hex()])
    if raw is None:
        return 0
    b = bytes.fromhex(str(raw).removeprefix("0x"))
    mode = b[0] & 3 if b else 3
    if mode == 3:
        raise ValueError("danh sách giữ chỗ sai dạng")
    w = 1 << mode
    n = int.from_bytes(b[:w], "little") >> 2
    if len(b) != w + n * _CAP_RES_SIZE:
        raise ValueError("danh sách giữ chỗ sai dạng")
    rows = [b[w + i * _CAP_RES_SIZE:w + (i + 1) * _CAP_RES_SIZE] for i in range(n)]
    block = int(str(call("chain_getHeader", [])["number"]), 16) if rows else 0
    return sum(int.from_bytes(r[32:40], "little") for r in rows if int.from_bytes(r[40:44], "little") > block)


def chain_offer(m: dict, st: dict, now: int, limit) -> dict | None:
    """Dòng thay cho offer của miner KHÔNG có đường xin offer, chỉ để lập kế hoạch mở thẳng (không có chữ ký, không đưa cho SDK).
    None = không mở thẳng được: chưa biết khoá / phần công suất, khác model, hay cọc trên `limit`."""
    k, dep = (st or {}).get("ekey"), bare_deposit(st, now, limit)
    if dep is None or not isinstance(k, list) or len(k) != 2 or not st.get("cap") \
            or (m.get("model_hash") and str(m["model_hash"]).lower() != k[1]):
        return None
    return {"chain": True, "offer": {"miner": m["miner"], "modelHash": k[1], "enclaveKey": k[0], "minEscrow": str(int(dep * 10 ** 18)),
                                     "maxDuration": str(BARE_BLOCKS), "maxTurns": BARE_MAX_TURNS}}


def signed_offers(rows) -> list:
    """Bỏ các dòng chain_offer: SDK chỉ được nhận offer miner ký."""
    return [r for r in rows or [] if not (isinstance(r, dict) and r.get("chain"))]


def offer_enclave_key(rows, miner: str) -> str:
    """Khoá enclave (0x + 64 hex) trong offer còn hạn lâu nhất mà chính miner này ký; '' = không có. Mở thẳng cần khoá này: offer hết hạn lúc
    mở thì SDK không còn lấy được khoá ("no miner-signed offer or pinned enclave key", 01/01 10:49Z). SDK vẫn bắt miner chứng minh giữ khoá."""
    best = (-1, "")
    for r in rows or []:
        o = r.get("offer") if isinstance(r, dict) else None
        if not isinstance(o, dict) or not fg.same_account(str(o.get("miner") or ""), miner):
            continue
        k = str(o.get("enclaveKey") or "").lower().removeprefix("0x")
        try:
            exp = int(str(o.get("expiry") or 0))
        except ValueError:
            exp = 0
        if re.fullmatch(r"[0-9a-f]{64}", k) and exp > best[0]:
            best = (exp, "0x" + k)
    return best[1]


def mt_command(base, ks: str, network: str, m: dict, max_flop: str, tokens: int, indexer: str, name: str, key: str = "") -> list:
    # Thiếu --rpc-timeout thì SDK chỉ chờ kết nối RPC 10 s (22/12).
    return base + ["--network", network, *cli_rpc_args(), "--rpc-timeout", str(rpc_timeout_ms()), "--keystore", ks,
                   "--password-env", PASSWORD_ENV, "launch", "claude", "--pay", "wallet", "--agent-name", name, "--miner", m["miner"],
                   "--endpoint", m["endpoint"], "--model", m["model"], "--budget-flop", max_flop,
                   "--max-channel-flop", max_flop, "--top-up-flop", max_flop, "--max-tokens", str(tokens),
                   "--indexer", indexer, *(["--enclave-key", key] if key else [])]


MT_SINCE_TS = 1797534000            # 17/12 19:00Z: bật kênh nhiều lượt; kênh "force" mở từ đó là kênh nhiều lượt ghi nhầm
MT_UNTIL_TS = 1797595200            # 18/12 12:00Z: từ đây kênh nhiều lượt mang cờ "mt"
MT_ORPHAN_ERR = "kênh nhiều lượt bị bỏ dở — chờ hết hạn để lấy lại cọc"
OPEN_UNCONFIRMED_ERR = "giao dịch mở kênh chưa được xác nhận"   # journal SDK dừng ở "opening": có thể chưa từng vào block
STUCK_OPEN_SEC = 2 * 3600          # kênh còn khoá (LOCKED) quá chừng này: coi như bỏ dở, lấy lại cọc, không chiếm chỗ chờ
STUCK_RETRY_SEC = 30 * 60
STUCK_MAX_TRIES = 48
_AGENT_REQ_REFUSED = ("unsupported_capability", "invalid_request_error", "allows at most")
# 20/12: miner/catalog từ chối TRƯỚC khi có kênh (không mất cọc, không phải miner hỏng giữa kênh): không tính chuỗi lỗi,
# không vào cầu dao, không ghi lần hỏng của ví — chỉ tạm bỏ miner đó rồi thử ngay miner kế tiếp trong lượt.
CATALOG_REJECT_WHY, CATALOG_REJECT_SEC = "not admitted for this model", 6 * 3600
CATALOG_RELEASE_SEC = 600            # bị catalog từ chối: nghỉ ít nhất chừng này rồi mới xét mở lại sớm
TX_EXPIRED = "transaction outcome unconfirmed"
PRE_OPEN_SOFT = ((CATALOG_REJECT_WHY, CATALOG_REJECT_SEC, "catalog chưa nhận miner cho model này"),
                 (_MODEL_NOT_LISTED, 15 * 60, "catalog gateway đang không có model này"),
                 ("no miner-signed offer", 15 * 60, "miner không ký offer lúc mở"),
                 ("info proof refused", 15 * 60, "miner từ chối info-proof"),
                 ("offernonceused", 15 * 60, "offer của miner đã có người dùng trước"),
                 ("computechannel.offerexpired", 180, "offer hết hạn trước khi giao dịch vào block"),
                 # SDK đã đối chiếu block chốt ("never opened"): giao dịch hết hiệu lực mà không vào block. Lỗi của chain nghẽn,
                 # không phải của miner — trước 24/12 bị tính là miner hỏng (nghỉ 1 giờ, gấp đôi mỗi lần) và cộng vào cầu dao.
                 (TX_EXPIRED, 180, "giao dịch mở kênh không kịp vào block, chain đã bỏ, không mất phí"),
                 ("offer was already taken; not signing", 60, "offer đã / đang bị ví khác dùng, chưa ký, không mất phí"),
                 ("exceeds maxchannelplanck", 15 * 60, "cọc sàn chain đòi cao hơn mức đã tính, chưa ký, không mất phí"),
                 ("offer is about to expire; not signing", 60, "offer sắp hết hạn, chưa ký, không mất phí"))
# Miner kín chỗ TRÊN CHAIN: hook không ký ("at the best block"), SDK từ chối ở block chốt, hoặc giao dịch mở hỏng trên chain.
CHAIN_FULL_ERRORS = ("at the best block; not signing", "fully_reserved", "too_many_reservations", "minercapacityfullyreserved")
AGENT_REQ_BACKOFF_SEC = 30 * 60
MT_CFG_RESET_TAG = "mt-cfg-2026-12-18"     # gỡ một lần lỗi "session failed" do agent con thiếu cấu hình (18/12)


def mt_prompts(plist: list, start: int, turns: int = 0) -> list:
    """[đề chính, câu phụ lượt 2, 3, ...] của một kênh nhiều lượt. Câu phụ hỏi về hồ sơ trong chính đề đó nên các phiên song
    song không trùng nhau; đề ngắn không có hồ sơ -> dùng các đề kế tiếp làm câu phụ như cũ."""
    import long_prompts
    rows = [plist[(start + j) % len(plist)][:prompt_max_chars()] for j in range(len(plist))]
    more = long_prompts.followups(rows[0], (turns or mt_turns()) - 1)
    return [rows[0], *more] if more else rows


def mt_prepare(work: str, cli_dir: str, name: str, prompts: list, tokens: int, stop_sec: int = 0, turns: int = 0,
               standby_sec: int = 0) -> dict:
    """Đặt agent giả (bin/claude) + đề bài vào thư mục tạm; -> biến môi trường cho container CLI."""
    os.makedirs(os.path.join(work, "bin"), exist_ok=True)
    # HOME RIÊNG mỗi phiên: SDK giữ khoá "một tiến trình chi tiêu cho mỗi ví" trong $HOME/.flop/payers — các phiên chạy
    # song song (FLOP_DIRECT_PARALLEL) dùng chung HOME sẽ bị từ chối "another process holds the spend journal lock".
    os.makedirs(os.path.join(work, "home", name), exist_ok=True)
    dst = os.path.join(work, "bin", "claude")
    if not os.path.exists(dst):
        shutil.copy(MT_AGENT_JS, dst)
    os.chmod(dst, 0o755)
    pf = f"prompts-{name}.json"
    with open(os.path.join(work, pf), "w") as f:
        json.dump([str(x) for x in prompts], f)
    # `flop launch` chỉ chuyển cho tiến trình con các biến trong danh sách cho phép (PATH, HOME, LANG...): FLOP_MT_* bị
    # bỏ, agent con chạy với mặc định (15 lượt, 2048 token, ngữ cảnh 40 000) -> 18/12 mọi kênh qwen3-14b hỏng ngay lượt 1
    # "allows at most 1024 output tokens". Ghi cấu hình vào $HOME/mt.json (HOME được chuyển, riêng mỗi phiên).
    mt_cfg = {"turns": turns or mt_turns(), "max_tokens": int(tokens), "max_sec": stop_sec or mt_max_sec(),
              "min_sec": mt_min_sec(stop_sec),
              "ctx_chars": int(_env("FLOP_DIRECT_MT_CTX_CHARS") or 16000), "prompts": f"{cli_dir}/{pf}",
              "keep_turns": mt_keep_turns(), "slow_sec": mt_slow_sec(),
              "warmup": mt_warmup(str(prompts[0]) if prompts else "", turns or mt_turns()),
              "slow_max_sec": max(MT_SLOW_MAX_SEC, mt_slow_sec()) if mt_slow_sec() else 0,
              # Agent giả chờ proxy lâu hơn SDK chờ miner một chút: lượt quá hạn thì lỗi đến từ SDK (rõ lý do).
              # Có kết nối lại: lần gửi lại cuối có thể bắt đầu MINER_RETRY_WINDOW_MS sau đầu lượt.
              # Mở kênh / nạp thêm nằm TRONG lượt hỏi nên cộng cả thời gian chờ block chốt.
              "turn_ms": mt_wait_ms() + standby_sec * 1000}
    with open(os.path.join(work, "home", name, "mt.json"), "w") as f:
        json.dump(mt_cfg, f)
    for root, dirs, files in os.walk(work):           # container CLI có thể chạy bằng user khác root
        for d in dirs:
            try:
                os.chmod(os.path.join(root, d), 0o777)
            except OSError:
                pass
        for fn in files:
            if fn == "keystore.json":
                continue
            try:
                os.chmod(os.path.join(root, fn), 0o755 if fn == "claude" else 0o644)
            except OSError:
                pass
    try:
        os.chmod(work, 0o777)
    except OSError:
        pass
    _write_sdk_hook(work)
    return {"FLOP_MT_GUARD": "1", "FLOP_MINER_RETRIES": str(miner_retries()),
            "FLOP_FRESH_HEAD_WAIT_MS": str(rpc_lag_wait_sec() * 1000), "FLOP_OFFER_WAIT_MS": str(OFFER_WAIT_MS),
            "FLOP_MINER_RETRY_WINDOW_MS": str(MINER_RETRY_WINDOW_MS), "FLOP_MINER_BUSY_WINDOW_MS": str(MINER_BUSY_WINDOW_MS),
            "FLOP_TURN_SILENT_MS": str(TURN_SILENT_MS), "FLOP_ADMIT_WAIT_MS": str(ADMIT_WAIT_MS), "FLOP_CAP_WAIT_MS": str(CAP_WAIT_MS), "MT_NODE_IMPORT": f"--import={cli_dir.rstrip('/')}/{FEE_HOOK_FILE}",
            "HOME": f"{cli_dir}/home/{name}",
            "PATH": f"{cli_dir}/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
            "FLOP_MT_TURNS": str(turns or mt_turns()), "FLOP_MT_MAX_TOKENS": str(tokens),
            "FLOP_MT_MAX_SEC": str(stop_sec if turns and stop_sec else mt_max_sec()), "FLOP_MT_PROMPTS": f"{cli_dir}/{pf}",
            "FLOP_MT_CTX_CHARS": _env("FLOP_DIRECT_MT_CTX_CHARS") or "16000",
            "FLOP_MT_KEEP_TURNS": str(mt_keep_turns())}  # ~3 500 token vào: miner hết hạn ở ~8 000


def mt_journal_channels(work: str, name: str) -> list:
    """Kênh trong journal SDK của lượt `name`: [{channel, state, escrow, turns, miner}] (KHÔNG lấy sessionSeed/claim)."""
    import glob
    out = []
    for path in glob.glob(os.path.join(work, "home", name, ".flop", "agents", "wallet", name, "spend-*.json")):
        try:
            with open(path) as f:
                st = json.load(f)
        except (OSError, ValueError):
            continue
        for c in st.get("channels") or []:
            if isinstance(c, dict) and _CHANNEL_RE.match(str(c.get("channel") or "")):
                out.append({**{k: c.get(k) for k in ("channel", "state", "escrow", "turns", "miner")}, **_journal_note(c)})
    return out


def _journal_note(c: dict) -> dict:
    """Ghi chú SDK của kênh (vd. lý do "orphaned": đóng hợp tác chưa finalize, không có lượt xác minh...). Chỉ là chuỗi
    lỗi, không phải sessionSeed/claim; vẫn che khoá RPC và URL rồi cắt ngắn trước khi ra log."""
    n = c.get("note")
    if not isinstance(n, str) or not n.strip():
        return {}
    n = re.sub(r"(wss?|https?)://\S+", "<rpc>", n)
    key = os.environ.get("FLOP_DWELLIR_KEY", "").strip()
    if key:
        n = n.replace(key, "***")
    return {"note": n[:300]}


def _mt_lines(text: str) -> list:
    """Các dòng JSON mà tools/mt_agent.mjs in ra ({"mt": 1, "ev": ...})."""
    out = []
    for line in (text or "").splitlines():
        line = line.strip()
        if not line.startswith("{") or '"mt"' not in line:
            continue
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if isinstance(d, dict) and d.get("mt") == 1:
            out.append(d)
    return out


OWN_ORPHAN_WAIT_SEC = 5400         # kênh bỏ dở do phía mình: miner không bị tính lỗi, chỉ nghỉ chừng này (tính từ đầu lượt)
_OWN_ORPHAN_RPC = ("websocket is not connected", "rpc không trả lời", "no response received from rpc", "disconnected from")


def own_side_orphan(note: str, se: str = "") -> str:
    """Lý do kênh bỏ dở thuộc về PHÍA MÌNH ('' = của miner / không rõ): hết giờ chờ quyết toán dù miner làm xong việc, hoặc
    RPC của mình đứt. Hạn mức của miner bị trống (chứng nhận hết hạn, hoặc miner tự bỏ chỗ của kênh) thì vẫn là của miner."""
    low = str(note or "").lower()
    if "calibrated allowance cannot cover" in low:
        return "" if any(x in str(se or "") for x in ("chờ miner gia hạn", "miner đã bỏ chỗ")) else "hết giờ chờ quyết toán"
    return "RPC đứt" if any(x in low for x in _OWN_ORPHAN_RPC) else ""


NEVER_OPENED = "never opened"          # ghi chú của SDK (reconcileSpendJournal)


def mt_result(rc, so: str, se: str, chans: list, settled=None) -> tuple:
    """Quy kết quả `launch` + journal về dạng `session run` mà step() đã biết xử lý:
    - có kênh -> rc 0, JSON {channel (kênh đầu), extra_channels, completion_tokens, turns, cooperative};
    - không kênh -> rc 1, JSON ok:false (từ chối rõ ràng: journal ghi kênh TRƯỚC khi gửi giao dịch mở)."""
    # SDK ghi kênh vào journal TRƯỚC khi ký; bị từ chối ký, hoặc giao dịch mở hỏng trên chain, thì SDK đối chiếu block chốt
    # rồi ghi "closed / never opened": không có kênh nào -> là từ chối, không phải phiên đã mở.
    chans = [c for c in chans or [] if not (str(c.get("state")) == "closed" and c.get("note") == NEVER_OPENED)]
    turns, tok, err, secs, slow, late = 0, 0, None, [], "", ""
    for d in _mt_lines(f"{so or ''}\n{se or ''}"):
        if d.get("ev") == "turn":
            tok += int(d.get("completion_tokens") or 0)
            try:
                secs.append(round(float(d.get("secs")), 1))
            except (TypeError, ValueError):
                pass
        elif d.get("ev") == "stop" and str(d.get("reason") or "").startswith("slow miner"):
            slow = str(d["reason"])[:120]
        elif d.get("ev") == "stop" and "miner timed out" in str(d.get("reason") or ""):
            late = str(d["reason"])[:160]
        elif d.get("ev") == "done":
            turns, err = int(d.get("turns") or 0), d.get("error")
    if chans:
        closed = all(str(c.get("state")) == "closed" for c in chans)
        res = {"ok": True, "channel": chans[0]["channel"], "extra_channels": [c["channel"] for c in chans[1:]],
               "completion_tokens": tok, "turns": turns, "cooperative": closed, "multiturn": True,
               "states": [str(c.get("state")) for c in chans]}
        own = own_side_orphan(chans[0].get("note"), se) if str(chans[0].get("state")) == "orphaned" else ""
        if own:
            res["own_side"] = own
        if turns:
            res["reply"] = f"{turns} turns"
        if secs:
            res["turn_secs"] = secs
        if slow:
            res["slow_stop"] = slow
        if late:
            res["late_stop"] = late
        fs = {str(k).lower(): str(v.get("tx") or "") for k, v in (settled or {}).items()
              if isinstance(v, dict) and v.get("ok") and v.get("tx")}
        if fs:
            res["force_settled"] = fs
        if err:
            res["turn_error"] = str(err)[:800]
        return 0, json.dumps(res), se
    tail = [x.strip() for x in (se or "").splitlines() + (so or "").splitlines()
            if x.strip() and not (x.strip().startswith("{") and '"mt"' in x) and not x.strip().startswith(_HOOK_LINES)]
    msg = str(err or "") or (tail[-1] if tail else f"launch exit {rc}")
    cli_err = next((x for x in reversed(tail) if x.startswith("Error:")), "")
    if cli_err:
        msg = cli_err[6:].strip()
    return (rc if rc not in (0, None) else 1), so, json.dumps({"ok": False, "message": msg[:400]})


def _mt_read_journal(runner, work: str, name: str) -> list:
    """Journal SDK do container tạo (root, thư mục 0700 — SDK đòi đúng như vậy, đổi quyền là CLI từ chối chạy tiếp):
    đọc bằng `cat` trong container rồi lấy id/trạng thái kênh (không giữ sessionSeed/claim)."""
    chans = mt_journal_channels(work, name)
    if chans or _env("FLOP_DIRECT_CLI") or not re.match(r"^[A-Za-z0-9._-]+$", name or ""):
        return chans
    try:
        base, _ks = cli_command(work, [], name=f"flop-direct-{secrets.token_hex(6)}")
        rc, so, _se = runner(base[:-1] + ["--entrypoint", "sh", base[-1], "-c",
                                          f"cat /work/home/{name}/.flop/agents/wallet/{name}/spend-*.json"], {}, 60)
    except Exception:
        return []
    return _journal_channels_from_text(so if rc == 0 else "")


def _journal_channels_from_text(text: str) -> list:
    out, dec, i = [], json.JSONDecoder(), 0
    text = text or ""
    while True:
        i = text.find("{", i)
        if i < 0:
            break
        try:
            st, end = dec.raw_decode(text, i)
        except ValueError:
            i += 1
            continue
        i = end
        for c in (st.get("channels") or []) if isinstance(st, dict) else []:
            if isinstance(c, dict) and _CHANNEL_RE.match(str(c.get("channel") or "")):
                out.append({**{k: c.get(k) for k in ("channel", "state", "escrow", "turns", "miner")}, **_journal_note(c)})
    return out


def _settle_orphans(settle, chans: list, log) -> dict:
    """Kênh bỏ dở có lượt đã xác minh -> gọi `settle` (force_settle phần đã xong), ghi log từng kênh."""
    if settle is None:
        return {}
    cand = [c["channel"] for c in chans if str(c.get("state")) == "orphaned"
            and int(c.get("turns") or 0) >= settle_min_turns()]
    if not cand:
        return {}
    try:
        got = settle(cand) or {}
    except Exception as e:
        log(f"[direct] chốt lượt đã xong lỗi: {type(e).__name__}: {str(e)[:160]}")
        return {}
    for cid, d in got.items():
        n = d.get("verified") or d.get("turns")
        if d.get("ok"):
            log(f"[direct] đã chốt {n} lượt đã xong của kênh bỏ dở {cid[:12]}… (force_settle tx {str(d.get('tx'))[:14]}…, "
                f"tranh chấp tới block {d.get('challengeEnd')}) — miner được trả, phần cọc còn lại về ví sau finalize")
        elif d.get("action") == "settle" and "error" not in d:
            log(f"[direct] chốt lượt đã xong (chỉ đọc): kênh {cid[:12]}… {n} lượt, trả {d.get('payable')} — đủ điều kiện")
        else:
            log(f"[direct] không chốt được kênh bỏ dở {cid[:12]}… ({d.get('action') or ''} {d.get('state') or ''}"
                + (f", lỗi: {d.get('error')}" if d.get("error") else "") + (f", trường kênh: {d.get('keys')}"
                                                                            if d.get("keys") and d.get("error") else "") + ")")
    return got


_HOOK_LINES = ("[miner-retry]", "[fresh-head]", "[catalog]", "[settle-wait]", "[offer-only]", "[tip]", "[fresh-offer]", "[priority]", "[open-era]")     # dòng hook SDK in ra stderr


def _multiturn_runner(runner, work: str, name: str, log, settle=None, note=None):
    """Chạy `launch`; catalog gateway chập chờn (thiếu model/giá miner) mà chưa mở kênh -> thử lại tối đa 3 lần.
    `settle(channels)`: chốt phần lượt đã xong của kênh bị bỏ dở (xem settle_verified). `note["signed"]` = CLI đã ký lệnh mở kênh."""
    def run(cmd, env, timeout):
        t0 = time.monotonic()
        for i in range(4):
            left = int(timeout - (time.monotonic() - t0))
            rc, so, se = runner(cmd, env, max(60, left))
            chans = _mt_read_journal(runner, work, name)
            txt = f"{so}\n{se}"
            # "not admitted for this model": catalog không nhận miner — thử lại 1 lần (catalog có thể đang làm mới),
            # không 3 lần như lỗi đọc catalog.
            last_try = 1 if "not admitted for this model" in txt else 3
            if chans or rc is None or not any(x in txt for x in _MT_CATALOG_FLAKY) or i >= last_try or left < 600:
                break
            log("[direct] catalog gateway chập chờn (hỏng, thiếu model hoặc giá miner) — thử lại sau 10 s")
            _sleep(10)
        for line in f"{so or ''}\n{se or ''}".splitlines():
            x = line.strip()
            if (x.startswith("{") and '"mt"' in x) or x.startswith("FLOP session closed") or x.startswith("FLOP testnet:"):
                log(f"[direct] kênh nhiều lượt: {x[:800]}")
        retry = [x.strip() for x in (se or "").splitlines() if x.strip().startswith(_HOOK_LINES)]
        if note is not None:
            note["signed"] = any(x.startswith(("[priority] ký mở kênh", "[open-era] giao dịch mở kênh")) for x in retry)
        shown = [x for x in retry if " bật trong " not in x]
        for x in shown if len(shown) <= 16 else shown[:6] + shown[-10:]:
            log(f"[direct] {x[:300]}")
        if env.get("FLOP_MINER_RETRIES", "0") != "0" and chans and not any(
                x.startswith("[miner-retry] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá kết nối lại miner không khớp mã SDK trong image CLI — lượt lỗi vẫn bỏ kênh ngay")
        if env.get("FLOP_FRESH_HEAD_WAIT_MS", "0") != "0" and "finalized head is" in txt and not any(
                x.startswith("[fresh-head] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá chờ block chốt không khớp mã SDK trong image CLI — SDK vẫn từ chối ký ngay")
        if env.get("FLOP_FRESH_HEAD_WAIT_MS", "0") != "0" and chans and not any(x.startswith("[open-era] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá hạn giao dịch mở kênh không khớp mã SDK trong image CLI — giao dịch vào block trễ vẫn có thể hỏng và tốn phí")
        if env.get("FLOP_OFFER_ONLY") and chans and not any(x.startswith("[offer-only] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá chặn mở kênh không cần offer không khớp mã SDK trong image CLI")
        if env.get("FLOP_OFFER_WAIT_MS") and "no miner-signed offer fits" in txt and not any(
                x.startswith("[fresh-offer] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá xin lại offer không khớp mã SDK trong image CLI — SDK chỉ xin offer mới một lần")
        if env.get("FLOP_OPEN_ATOMS") and chans and not any(x.startswith("[tip] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá tip không khớp mã SDK trong image CLI — kênh mở ở mức miner đòi, KHÔNG có phần cọc thêm")
        if env.get("FLOP_OPEN_PRIORITY_ATOMS") and chans and not all(
                any(x.startswith(k) for x in retry) for k in ("[priority] bật trong ", "[priority] đối soát bật trong ")):
            log("[direct] ⚠️ bản vá phí ưu tiên không khớp mã SDK trong image CLI — mở kênh với phí ưu tiên 0, dễ không vào block")
        if env.get("FLOP_SETTLE_UNTIL_MS") and any("calibrated allowance cannot cover" in str(c.get("note")) for c in chans or []) \
                and not any(x.startswith("[settle-wait] bật trong ") for x in retry):
            log("[direct] ⚠️ bản vá chờ hạn mức quyết toán không khớp mã SDK trong image CLI — SDK vẫn bỏ kênh sau 600 s")
        for c in chans or []:
            if str(c.get("state")) == "orphaned" and c.get("note"):
                log(f"[direct] kênh {str(c.get('channel'))[:12]}… bỏ dở ({c.get('turns')} lượt) — SDK ghi: {c['note']}")
        settled = _settle_orphans(settle, chans, log) if chans else {}
        if rc is None:
            if chans:
                log(f"[direct] kênh nhiều lượt bị ngắt khi quá giờ; journal: "
                    + ", ".join(f"{c['channel'][:12]}… {c.get('state')} {c.get('turns')} lượt" for c in chans))
                return mt_result(0, so, se, chans, settled)
            return rc, so, se
        return mt_result(rc, so, se, chans, settled)
    return run


def _turn_check_runner(runner, turn_env: dict, log):
    """Ghi vào log bản vá chờ lượt có thật sự khớp mã SDK trong image CLI không (hook in '[turn-timeout]' ra stderr)."""
    if not turn_env:
        return runner

    def run(cmd, env, timeout):
        rc, so, se = runner(cmd, env, timeout)
        if env.get("FLOP_TURN_TIMEOUT_MS") and ("session" in cmd or "launch" in cmd):
            if "[turn-timeout]" in f"{se or ''}":
                log(f"[direct] SDK vá: chờ miner trả lời mỗi lượt {int(turn_env['FLOP_TURN_TIMEOUT_MS']) // 1000} s")
            elif last_json(se) is None:              # phiên thất bại: stderr đã thay bằng JSON lỗi, không kết luận được
                log("[direct] ⚠️ bản vá chờ lượt không khớp mã SDK trong image CLI — phiên vẫn chờ 60 s")
        return rc, so, se
    return run


def _fee_fallback_runner(runner, hook_env: dict, log, keep: dict = None):
    """Chạy CLI như thường (trần phí 50x của SDK). Chỉ khi CLI từ chối vì hệ số phí > 50x mới chạy lại NGAY với SDK đã
    vá trần (FLOP_DIRECT_MAX_FEE_MULTIPLIER, hook NODE_OPTIONS). Không có hook (tắt / =50) -> runner nguyên bản."""
    if not hook_env:
        return runner

    def run(cmd, env, timeout):
        plain = {k: v for k, v in env.items() if k not in hook_env or k in (keep or {})}
        t0 = time.monotonic()
        rc, so, se = runner(cmd, plain, timeout)
        if not _fee_refused(rc, so, se):
            return rc, so, se
        log(f"[direct] CLI từ chối vì hệ số phí chain > 50x — chạy lại với SDK nâng trần "
            f"{hook_env.get('FLOP_MAX_FEE_MULTIPLIER')}x")
        left = int(timeout - (time.monotonic() - t0))
        return runner(cmd, {**plain, **hook_env}, max(60, left))
    return run


class _Flight(threading.Thread):
    """Một phiên CLI chạy nền (song song). `res` = (mã thoát | None, stdout, stderr) như runner tuần tự."""

    def __init__(self, runner, cmd, env, timeout, ctx, att):
        super().__init__(daemon=True)
        self.runner, self.cmd, self.env, self.timeout, self.ctx, self.att = runner, cmd, env, timeout, ctx, att
        self.res, self.error = (None, "", ""), None

    def run(self):
        try:
            self.res = self.runner(self.cmd, self.env, self.timeout)
        except BaseException as e:            # ném lại ở luồng chính (drain), như lỗi của runner tuần tự
            self.error = e


def _stagger(nonce_fn, addr, pre_nonce, clock):
    """Giữa hai lần mở song song: chờ nonce ví tăng (tx mở kênh trước đã vào chain) hoặc tối đa PARALLEL_STAGGER_SEC."""
    for _ in range(max(1, PARALLEL_STAGGER_SEC // 5)):
        _sleep(5)
        if nonce_fn is not None and isinstance(pre_nonce, int):
            try:
                n = nonce_fn(addr)
            except Exception:
                n = None
            if isinstance(n, int) and n > pre_nonce:
                return


def _recover_attempt(g, ms, att, now, network, addr, alert):
    """Lượt TRƯỚC bị giết giữa một phiên (mốc `attempt` còn): không biết kênh đã mở chưa -> giữ miner, tìm kênh mồ côi."""
    if not (isinstance(att, dict) and att.get("ts")):
        return
    try:
        a_ts = int(att["ts"])
    except (TypeError, ValueError):
        a_ts = now
    a_miner = str(att.get("miner") or "")
    if a_miner:
        mk = _mkey(a_miner)
        # setdefault TRƯỚC: `ms.setdefault(mk, {})[...] = max(ms[mk]...)` tính vế phải trước nên KeyError khi miner
        # chưa có trạng thái -> lượt nào cũng ném lỗi ở đây, mốc `attempt` không bao giờ được xử lý.
        ms_mk = ms.setdefault(mk, {})
        ms_mk["unknown_until"] = max(int(ms_mk.get("unknown_until") or 0), a_ts + UNKNOWN_HOLD_SEC)
        _note_unknown(ms[mk], a_ts, att.get("nonce"), att.get("escrow"),
                      time.strftime("%Y-%m-%d", time.gmtime(a_ts)))
    _mark_orphan(g, a_ts, str(att.get("network") or network), att.get("escrow"), miner=a_miner, start=a_ts,
                 span=att.get("span"))
    alert(f"⚠️ FLOP direct: lượt trước bị NGẮT giữa phiên với miner {a_miner[:8]}… (escrow {att.get('escrow')} "
          f"FLOP) — không biết kênh đã mở chưa. Ngừng miner này {UNKNOWN_HOLD_SEC // 3600}h, tìm kênh của ví "
          f"{addr[:8]}… trên explorer trong {ORPHAN_WINDOW_SEC // 3600}h.")


def _apply_pending_recover(g: dict, ms: dict, results: dict, now: int, log, alert) -> set:
    """Ghi kết quả flop_recover.mjs vào các kênh đang theo dõi (g["pending"]); gỡ kênh đã hoàn/không có trên chain.
    Dùng ở đầu lượt và giữa lượt (khi đang chờ phiên song song). Trả tập kênh đã gỡ."""
    closed = set()
    for p in g["pending"]:
        r = results.get(str(p.get("channel") or "").lower())
        if not r:
            continue
        p["rec_at"] = now
        act = r.get("action")
        if r.get("ok") is True and r.get("tx"):
            p["rec_tx"] = str(r["tx"])[:80]
            p["rec_tries"] = int(p.get("rec_tries") or 0) + 1
            try:
                back = int(str(r.get("refunded") or "0"))
            except ValueError:
                back = 0
            if back > 0 and act == "expire":
                # expireForceOpen: miner CHƯA TỪNG xác nhận kênh -> không ai được trả, chain hoàn ĐỦ escrow (SDK trả
                # số hoàn từ sự kiện). Xong ngay — gỡ chặn miner, trả phần trần ngày — không chờ explorer (explorer
                # sập thì chờ mãi, ví cạn dần). `timeout` (kênh Open: miner có thể đã làm một phần) vẫn chờ explorer.
                _close_refunded(g, ms, p, now, _flop(back))
                closed.add(p["channel"])
                log(f"[direct] đã gửi {'timeout' if act == 'timeout' else 'expireForceOpen'} cho kênh "
                    f"{p['channel'][:12]}… (tx {p['rec_tx'][:12]}…) — chain hoàn {float(_flop(back)):.6g} FLOP "
                    "về ví")
                continue
            log(f"[direct] đã gửi {'timeout' if act == 'timeout' else 'expireForceOpen'} cho kênh "
                f"{p['channel'][:12]}… (tx {p['rec_tx'][:12]}…) — escrow về ví, chờ explorer ghi nhận")
        elif r.get("ok") is False:
            if "no fee was paid" not in str(r.get("error") or ""):      # hết giờ mà chưa vào block: lượt sau thử tiếp, không tính lần
                p["rec_tries"] = int(p.get("rec_tries") or 0) + 1
            if not _RECOVER_FREE_RE.search(str(r.get("error") or "")):
                p["rec_rejects"] = int(p.get("rec_rejects") or 0) + 1
            log(f"[direct] lấy lại escrow kênh {p['channel'][:12]}… lỗi ({act}): {str(r.get('error'))[:400]}")
            if int(p.get("rec_tries") or 0) >= RECOVER_MAX_TRIES:
                alert(f"⚠️ FLOP direct: lấy lại escrow kênh {p['channel'][:18]}… thất bại {p['rec_tries']} lần "
                      f"({str(r.get('error'))[:100]}) — FLOP còn khoá; kiểm tay.")
        elif act == "none" and p.get("error") and now - int(p.get("ts") or now) >= RECOVER_AFTER_SEC:
            # Chain (block đã chốt) KHÔNG có kênh này sau ≥ RECOVER_AFTER_SEC: giao dịch mở chưa từng vào chain
            # ("open submission outcome unknown"). Không khoá đồng nào -> bỏ theo dõi, gỡ chặn miner, trả phần
            # trần ngày. Trước đây nằm chờ MISSING_DROP_SEC (48 giờ) và chặn miner suốt thời gian đó (30/11
            # 5FhWcieM, kênh 0x940f3e1f…).
            _release_session_hold(ms, p)
            _mark_done(g, p["channel"])
            closed.add(p["channel"])
            st_s = dict(g.get("stats") or {})
            st_s["never_opened"] = int(st_s.get("never_opened") or 0) + 1
            g["stats"] = st_s
            today = time.strftime("%Y-%m-%d", time.gmtime(now))
            dd = g.get("day") if isinstance(g.get("day"), dict) else {}
            if (p.get("max_flop") and dd.get("day") == today
                    and time.strftime("%Y-%m-%d", time.gmtime(int(p.get("ts") or 0))) == today):
                g["day"] = {"day": today, "escrow": round(max(0.0, float(dd.get("escrow") or 0)
                                                              - float(p["max_flop"])), 9)}
            log(f"[direct] kênh {p['channel'][:12]}… không có trên chain — giao dịch mở chưa vào chain, bỏ theo "
                f"dõi, gỡ chặn miner {str(p.get('miner') or '')[:8]}…")
        else:
            if act in ("closed", "none"):
                p["chain_final"] = now     # đã đóng (trả hay hoàn: explorer phân xử) — khỏi đọc chain lại
            if act in ("timeout", "expire") and not recover_send_on():
                log(f"[direct] kênh {p['channel'][:12]}… đã đủ hạn lấy lại cọc — KHÔNG gửi (FLOP_DIRECT_RECOVER=0, "
                    "phí cao); cọc vẫn nằm trong kênh")
            else:
                log(f"[direct] kênh {p['channel'][:12]}… trên chain: {r.get('state')} ({act})")
    if closed:
        g["pending"] = [p for p in g["pending"] if p.get("channel") not in closed]
    return closed


def run_step(state: dict, *, agent_key, now: int, network: str, fetch_channel, prompt: str = None,
             prompts=None, book_fn=None, deny=(), deadline=None, runner=None, alert=None, log=print,
             clock=time.time, offers_fn=None, price_fn=None, miner_cap_fn=None, balance_fn=None,
             indexer_url=None, own_channels_fn=None, checkpoint=None, checkpoint_disk=None, spend_room=None, booked_fn=None,
             nonce_fn=None, rpc_ready_fn=None, rpc_pick_fn=None, own_txs_fn=None, miner_channels_fn=None,
             chain_channels_fn=None, ready_fn=None, miner_info_fn=None, request_offer_fn=None, watch_offer_fn=None, fee_mult_fn=None,
             tick_fn=None, catalog_fn=None, catalog_store=None, focus=None, miner_history_fn=None,
             chain_reserved_fn=None) -> dict:
    """Một nhịp mua trực tiếp: tối đa FLOP_DIRECT_MAX_PER_RUN phiên, xoay vòng các miner. Trả {"outcome", ...};
    KHÔNG ném lỗi. `book_fn(amount, channel_id, model, escrow=)` ghi sổ (None = chạy tập devnet, không ghi).
    `fetch_channel(channel_id)` -> dict explorer | None. `offers_fn(miner, model_hash)` -> các dòng
    /api/session-offers của miner. `prompts` = danh sách đề (mỗi phiên một đề, xoay theo prompt_idx).
    `price_fn(model_hash)` -> FLOP/GFLOP | None; `miner_cap_fn(miner)` -> GFLOP/s đã hiệu chuẩn | None (để định cỡ
    phiên khi chưa học được từ kênh của chính mình).
    `balance_fn(address)` -> số dư khả dụng FLOP | None: escrow được thu cho vừa (trừ FLOP_DIRECT_FEE_RESERVE),
    thiếu tiền thì dừng lượt (`low_balance`) thay vì gọi CLI để nhận lỗi rồi nghỉ 1 giờ.
    `indexer_url`: explorer của mạng, đưa vào CLI qua FLOP_INDEXER_URL — CLI chỉ tự đặt cho devnet; mạng khác SDK
    tìm offer ở http://127.0.0.1:4000 và `--via offer` thất bại. `own_channels_fn(address)` -> các kênh gần đây của
    ví (explorer ?agent=): sau một lần "không rõ kết quả" để tìm kênh mồ côi (CLI bị ngắt nên không biết id).
    `alert(text)` gửi cảnh báo (Telegram). Trạng thái bền trong state[KEY].

    `checkpoint()` (caller lưu state[KEY] xuống đĩa/KV) được gọi NGAY TRƯỚC mỗi lần chạy CLI mở phiên, với mốc
    `attempt` = phiên đang chạy, trần ngày đã giữ và các kênh đã mở trước đó trong lượt; và sau mỗi phiên. Lượt bị giết
    giữa phiên (timeout job, runner mất) thì lượt sau thấy `attempt` còn đó và xử lý như "không rõ kết quả" (giữ escrow,
    tìm kênh mồ côi, chặn miner 6 giờ) thay vì quên hẳn kênh và trần ngày.

    `spend_room()` -> FLOP còn được cam kết hôm nay dưới trần CHUNG của mọi đường mua (None = không có trần chung).

    `rpc_pick_fn(avoid)` -> chọn lại RPC, trả host mới nếu đổi: gọi ngay trước mỗi lần mở phiên, và với avoid=True khi CLI
    vừa không kết nối được RPC.
    `rpc_ready_fn()` -> '' khi RPC đủ mới để SDK ký | lý do. Gọi MỘT lần mỗi lượt ngay trước phiên đầu tiên; chưa sẵn
    sàng -> nghỉ chung RPC_BACKOFF_SEC, không chặn miner, không giữ trần ngày, không báo động.

    `own_txs_fn(address)` -> giao dịch gần đây của ví (explorer). Kênh LỖI mà explorer 404: nếu ví đã gọi
    expireForceOpen/timeout thành công cho kênh đó (miner không xác nhận force-open, CLI tự hoàn) thì coi là ĐÃ HOÀN
    ngay — gỡ chặn miner, trả phần trần ngày — thay vì chờ MISSING_DROP_SEC.

    `miner_channels_fn(miner)` -> kênh gần đây của miner trên explorer (mọi agent). Dùng chấm SỨC KHOẺ miner
    (FLOP_DIRECT_HEALTH): miner đang trả tiền thử trước, miner ngừng trả chỉ thăm dò mỗi STALE_PROBE_SEC. Lỗi đọc ->
    không đánh giá (giữ xoay vòng như cũ).

    `chain_channels_fn(address, windows)` -> kênh ví mở trong các khung giờ [(từ, tới)], đọc THẲNG chain
    (chain_own_channels). Chỉ dùng
    khi EXPLORER LỖI: (a) tìm kênh mồ côi thay explorer (tối đa mỗi CHAIN_SCAN_SEC); (b) kênh LỖI đã biết id mà explorer
    không đọc được vẫn được đưa đi lấy lại escrow (flop_recover.mjs tự đọc kênh ở block đã chốt, chain tự kiểm hạn).
    Giao dịch hoàn tiền thành công (có tx + số hoàn) -> coi là ĐÃ HOÀN ngay, không chờ explorer.

    `ready_fn(miner)` -> '' khi endpoint miner trả lời info-proof sẵn sàng (miner_ready) | lý do: gọi ngay trước mỗi
    phiên; không sẵn sàng thì bỏ qua miner đó NOT_READY_BACKOFF_SEC (không tính là lỗi phiên), thử miner kế.

    `nonce_fn(address)` -> nonce ví trên chain | None. Đọc lúc bắt đầu mỗi phiên; khoản giữ "không rõ kết quả" được gỡ
    sớm (NONCE_RELEASE_SEC) khi nonce vẫn y nguyên = chain chứng minh không giao dịch nào của ví đã được ghi.

    Chốt chặn theo TỪNG MINER (một miner hỏng không làm dừng miner khác): nghỉ sau lỗi / không có offer, giữ
    6 giờ khi không rõ kết quả, và không mở kênh mới với miner còn kênh LỖI chưa xong (có thể đang khoá FLOP).
    Chốt chung: trần ngày, ngân sách thời gian của lượt, số kênh chờ explorer ghi nhận (FLOP_DIRECT_MAX_PENDING),
    tuỳ chọn CLI không được hỗ trợ (dừng 24 giờ), keystore không ra đúng địa chỉ ví."""
    runner = runner or _run
    alert = alert or (lambda text: None)
    t0 = clock()                                  # giờ bắt đầu một phiên = now + (clock() - t0)
    plist = [p for p in (prompts if prompts is not None else [prompt]) if p]
    g = dict(state.get(KEY) or {})
    out = {"outcome": "?", "opened": 0, "booked": 0, "booked_flop": 0.0, "settled": 0, "sessions": []}
    # Gỡ cầu dao MỘT LẦN sau khi sửa lỗi phía agent (FLOP_DIRECT_BREAKER_RESET_AT = giờ epoch của bản sửa): chuỗi lỗi
    # bắt đầu TRƯỚC mốc đó do lỗi đã sửa, không phải do mạng. Mỗi mốc chỉ dùng một lần.
    try:
        reset_at = int(_env("FLOP_DIRECT_BREAKER_RESET_AT") or 0)
    except ValueError:
        reset_at = 0
    fr0 = g.get("fail_run") if isinstance(g.get("fail_run"), dict) else {}
    if reset_at and reset_at <= now and int(g.get("breaker_reset_seen") or 0) < reset_at \
            and int(fr0.get("since") or now) < reset_at:
        g["breaker_reset_seen"] = reset_at
        g.pop("fail_run", None)
        if g.get("wait_why") == "fail breaker":
            g.pop("wait_until", None)
            g.pop("wait_why", None)
        for st0 in (g.get("miners") or {}).values():
            if isinstance(st0, dict) and int(st0.get("wait_until") or 0) > now:
                st0.pop("wait_until", None)
                st0.pop("wait_why", None)
                st0.pop("fail_streak", None)
        log("[direct] gỡ cầu dao + nghỉ của miner (FLOP_DIRECT_BREAKER_RESET_AT): chuỗi lỗi trước bản sửa")

    if not fail_breaker_n() and g.get("wait_why") == "fail breaker":
        # Cầu dao đã tắt (FLOP_DIRECT_FAIL_BREAKER=0): gỡ khoản nghỉ toàn ví còn sót từ lúc nó còn bật.
        g.pop("wait_until", None)
        g.pop("wait_why", None)
        log("[direct] cầu dao toàn ví đã tắt (FLOP_DIRECT_FAIL_BREAKER=0): gỡ khoản nghỉ còn sót")

    if not g.get(FEE_RESET_TAG):
        # Một lần: gỡ nghỉ của các miner bị phạt oan vì "fee multiplier exceeds ceiling" (12/12 11:10–11:35Z).
        g[FEE_RESET_TAG] = 1
        for _k, _st in (g.get("miners") or {}).items():
            if isinstance(_st, dict) and _st.get("wait_why") == "SESSION_FAILED" and _st.get("wait_until"):
                _st.pop("wait_until", None)
                _st.pop("wait_why", None)
                _st["fail_streak"] = 0

    def done(outcome, **kw):
        out.update(outcome=outcome, **kw)
        g["last_outcome"], g["last_run"] = outcome, now
        state[KEY] = g
        return out

    # Đối soát kênh còn chờ chạy CẢ khi đã tắt / cấu hình lỗi / mọi miner bị chặn: tắt mua trực tiếp lúc còn kênh
    # chưa settle mà bỏ luôn đối soát thì kênh PAID không bao giờ vào sổ.
    has_pending = any(isinstance(p, dict) and p.get("channel") for p in (g.get("pending") or [])) \
        or bool(g.get("orphan_since")) or bool(g.get("attempt"))
    if not enabled() and not has_pending:
        return done("off")
    wkey = fg.wallet_key(agent_key)
    if wkey is None:
        return done("unconfigured", reason="chưa có khoá ví (FLOP_WALLET_SEED_HEX hoặc FLOP_WALLET_USE_DID=on)")
    addr = fg.wallet_address(wkey)
    g = rebind_wallet(g, addr, log)
    ms = {k: dict(v) for k, v in (g.get("miners") or {}).items() if isinstance(v, dict)}
    # Miner bị nghỉ vì SDK của CHÍNH MÌNH không nhận runtime chain (trước khi có nhánh cli_outdated, 30/11 07:17Z): không
    # phải lỗi miner -> gỡ nghỉ, chuỗi lỗi và mốc "lỗi gần nhất".
    # 18/12: agent con của kênh nhiều lượt không nhận cấu hình (CLI bỏ biến FLOP_MT_*), xin 2048 token -> proxy từ chối,
    # agent ghi "session failed" cho ~15 miner và tạm bỏ chúng. Không phải lỗi miner: gỡ một lần.
    if g.get("mt_cfg_reset") != MT_CFG_RESET_TAG:
        g["mt_cfg_reset"] = MT_CFG_RESET_TAG
        for st_m in ms.values():
            if str(st_m.get("wait_why") or "") == "session failed" or int(st_m.get("own_fail") or 0) >= 1797552000:
                for f in ("wait_until", "wait_why", "fail_streak", "own_fail"):
                    st_m.pop(f, None)
    for st_m in ms.values():
        if str(st_m.get("wait_why") or "") == "RUNTIME_INCOMPATIBLE":
            for f in ("wait_until", "wait_why", "fail_streak", "own_fail"):
                st_m.pop(f, None)
    # Image CLI ĐỔI: lỗi phiên trước đó có thể do client cũ (30/11: v0.1.538 không nhận runtime 1014042, agent ghi
    # "session failed" cho từng miner và cho nghỉ tới 4 giờ, lý do lưu không phải RUNTIME_INCOMPATIBLE) -> xoá chuỗi lỗi /
    # nghỉ của MỌI miner một lần, thử lại bằng client mới. Khoản giữ "không rõ kết quả" (escrow có thể đang khoá) giữ nguyên.
    image_now = _env("FLOP_DIRECT_IMAGE") or DEFAULT_IMAGE
    if g.get("image") != image_now:
        cleared = 0
        for st_m in ms.values():
            if st_m.get("fail_streak") or st_m.get("wait_until"):
                cleared += 1
            for f in ("wait_until", "wait_why", "fail_streak", "own_fail"):
                st_m.pop(f, None)
        g.pop("wait_until", None)
        g.pop("wait_why", None)
        g["image"] = image_now
        if cleared:
            log(f"[direct] image CLI mới ({image_now.split('@')[0].rsplit(':', 1)[-1]}) — xoá lịch sử lỗi của {cleared} "
                "miner, thử lại bằng client mới")
    to_finalize = []
    to_recover = []
    # Lượt TRƯỚC bị giết giữa một phiên (mốc `attempt` lưu trước khi gọi CLI vẫn còn): không biết kênh đã mở chưa.
    _atts = g.pop("attempt", None)
    for att in (_atts if isinstance(_atts, list) else [_atts]):
        _recover_attempt(g, ms, att, now, network, addr, alert)
    # 0) Kênh MỒ CÔI: lượt trước CLI bị ngắt / kết quả mơ hồ nên không biết id kênh -> tìm kênh của ví mình mở từ
    # lúc đó mà chưa theo dõi, thêm vào danh sách chờ (đánh dấu lỗi: chặn miner đó tới khi kênh xong, rồi ghi sổ
    # nếu PAID). Tìm trong ORPHAN_WINDOW_SEC; thêm lại không trùng nhờ danh sách chờ + `done`.
    pending = [p for p in (g.get("pending") or []) if isinstance(p, dict) and p.get("channel")]
    since = int(g.get("orphan_since") or 0)
    # Mỗi khoản giữ hết hạn theo tuổi CỦA NÓ; cửa sổ tìm tính từ lần ngắt GẦN NHẤT. Trước đây cửa sổ neo ở lần ngắt
    # ĐẦU: lần ngắt sau đó vài giờ bị xoá cả khoản giữ lẫn việc tìm khi cửa sổ cũ hết -> kênh mồ côi mất hẳn và chi
    # on-chain của nó bị cổng gateway đọc thành "gateway đứng tên ví mình" (kiểm thử ngẫu nhiên: 84.5 FLOP).
    held_all = [h for h in (g.get("unknown_escrow") or []) if _hold_ok(h)]
    held_live = [h for h in held_all if now - int(h[0] or 0) <= ORPHAN_WINDOW_SEC]
    if len(held_live) != len(held_all):
        alert(f"⚠️ FLOP direct: {len(held_all) - len(held_live)} phiên bị ngắt không tìm thấy kênh trên explorer sau "
              f"{ORPHAN_WINDOW_SEC // 3600}h — có thể CLI bị ngắt trước khi mở kênh; nếu không, kiểm ví {addr[:8]}… "
              "trên explorer/RPC (chi tiêu đó chưa vào sổ).")
        g["unknown_escrow"] = held_live
    last = int(g.get("orphan_last") or since or 0)
    if since and now - last > ORPHAN_WINDOW_SEC and not held_live:
        g.pop("orphan_since", None)
        g.pop("orphan_last", None)
        g.pop("unknown_escrow", None)
    chain_rows = []
    if held_live and (own_channels_fn is not None or chain_channels_fn is not None):
        known = {_short(p["channel"]) for p in pending} | set(g.get("done") or [])
        # Mỗi kênh chỉ thay cho MỘT khoản giữ mà nó khớp: cùng mạng, mở trong khoảng giờ của phiên bị ngắt, cùng miner
        # (khoản giữ dạng cũ không có miner thì bỏ qua điều kiện này). Kênh không khớp khoản giữ nào KHÔNG được nhận.
        holds = sorted(held_live, key=lambda h: int(h[0] or 0))

        def _take(rows, src):
            cands = []
            for r in rows:
                try:
                    cid = str(r.get("channelId") or "")
                    opened = int(r.get("openedAt") or 0) // 1000
                except (AttributeError, TypeError, ValueError):
                    continue
                if not _CHANNEL_RE.match(cid) or _short(cid) in known or opened <= 0:
                    continue
                if r.get("agent") and not fg.same_account(r.get("agent"), addr):
                    continue
                cands.append((opened, cid, r))
            for opened, cid, r in sorted(cands, key=lambda x: x[0]):
                rm = str(r.get("miner") or "")
                j = next((j for j, h in enumerate(holds)
                          if h[1] == network and _hold_window(h)[0] <= opened <= _hold_window(h)[1]
                          and not (len(h) >= 4 and h[3] and rm and not fg.same_account(h[3], rm))), None)
                if j is None:
                    continue
                h = holds.pop(j)
                rec = {"channel": cid.lower(), "ts": opened or now, "network": network,
                       "miner": rm, "error": f"mồ côi (CLI bị ngắt, tìm lại qua {src})"}
                if h[0]:
                    # Khoản giữ 6 giờ của ĐÚNG phiên này (unknown_since của miner == ts khoản giữ): kênh có kết cục trên
                    # chain (hoàn / trả) thì gỡ luôn, không chặn miner đủ 6 giờ (30/11: 4 miner bị giữ dù cọc đã lấy lại).
                    rec["hold"] = int(h[0])
                esc = _flop(r.get("escrow"))
                if esc:
                    rec["max_flop"] = _flop_str(esc)   # escrow THẬT (cổng gateway trừ đúng số, không lấy trần)
                pending.append(rec)
                known.add(_short(cid))
                alert(f"⚠️ FLOP direct: tìm thấy kênh {cid[:18]}… của ví mình mà CLI không báo id (lượt bị ngắt) — đã đưa "
                      "vào theo dõi; PAID thì ghi sổ, còn mở thì chặn miner đó tới khi xong.")

        rows, failed = [], own_channels_fn is None
        if own_channels_fn is not None:
            try:
                rows = own_channels_fn(addr) or []
            except Exception as e:
                failed = True
                log(f"[direct] tìm kênh mồ côi lỗi ({type(e).__name__}) — thử lại lượt sau")
        if not failed:
            _take(rows, "explorer")
        # Đọc thẳng chain khi explorer lỗi, HOẶC explorer trả lời nhưng vẫn không có kênh của một khoản giữ đã quá
        # ORPHAN_CHAIN_AFTER_SEC: kênh force-open miner KHÔNG nhận (PendingAck) không hiện trên explorer (01/12: kênh
        # 0x4183… của edge-12 — explorer 404, 2 FLOP khoá, trần ngày bị giữ) nên trước đây không bao giờ được tìm thấy và
        # lấy lại. Chậm (~30-60 s) nên có nhịp riêng; khung giờ của từng khoản giữ (nới lệch đồng hồ), mới nhất trước.
        late = holds if failed else [h for h in holds if now - int(h[0] or 0) >= ORPHAN_CHAIN_AFTER_SEC]
        if late and chain_channels_fn is not None and now - int(g.get("chain_scan_at") or 0) >= CHAIN_SCAN_SEC \
                and (deadline is None or clock() + 400 < deadline):
            g["chain_scan_at"] = now
            wins = [(_hold_window(h)[0] - ORPHAN_MATCH_SKEW_SEC, _hold_window(h)[1] + ORPHAN_MATCH_SKEW_SEC)
                    for h in sorted(late, key=lambda h: -int(h[0] or 0))[:CHAIN_SCAN_MAX_WINDOWS]]
            try:
                chain_rows = list(chain_channels_fn(addr, wins) or [])
                log(f"[direct] {'explorer lỗi' if failed else 'explorer không có kênh của phiên bị ngắt'} — đọc chain: "
                    f"{len(chain_rows)} kênh ví trong {len(wins)} khung phiên bị ngắt")
                _take(chain_rows, "chain")
            except Exception as e:
                chain_rows = []
                log(f"[direct] tìm kênh mồ côi trên chain lỗi ({str(e)[:120] or type(e).__name__}) — thử lại sau")
        if len(holds) != len(held_live):
            g["unknown_escrow"] = holds                # kênh đã tìm thấy thay cho khoản giữ của nó

    # 0b) Kênh MẤT DẤU: một lượt GHI KV LỖI rồi lượt sau khôi phục cache CŨ -> cả state.json lẫn KV quên kênh vừa mở (CLI
    # đã báo id, nên không có khoản giữ nào để tìm như trên). Chain vẫn nhớ: kênh đứng tên ví mở SAU phiên cuối mà state
    # biết (`last_attempt`), chưa theo dõi, chưa hoàn -> đưa lại vào danh sách chờ để ghi sổ / finalize. Kênh đã ghi sổ
    # (state cũ chưa biết) bị sổ chặn ghi trùng theo direct_refs. Không có bước này kênh PAID không bao giờ vào sổ (fuzz).
    # Chỉ khi state CÓ mốc phiên trước: không có thì không phân biệt được kênh của agent với kênh đứng tên ví do nơi khác mở
    # (cùng lý do tìm kênh mồ côi chỉ nhận kênh khớp một khoản giữ).
    # Thêm: kênh đã xử lý (`done`) mà SỔ chưa ghi — sổ token ghi KV lỗi rồi cache cũ tua sổ về trước lần ghi, còn trạng
    # thái mua trực tiếp (KV khác, ghi được) vẫn nói "xong" -> đưa lại vào chờ để ghi sổ (cần booked_fn: chỉ testnet).
    floor = int(g.get("last_attempt") or 0)
    if ((floor or booked_fn is not None) and own_channels_fn is not None
            and now - int(g.get("lost_sweep_at") or 0) >= LOST_SWEEP_SEC):
        g["lost_sweep_at"] = now
        try:
            rows = own_channels_fn(addr) or []
        except Exception as e:
            rows = []
            log(f"[direct] quét kênh mất dấu lỗi ({type(e).__name__}) — thử lại sau")
        tracked = {_short(p["channel"]) for p in pending}
        done_set = set(g.get("done") or [])
        known = tracked | done_set
        for r in rows:
            try:
                cid = str(r.get("channelId") or "")
                opened = int(r.get("openedAt") or 0) // 1000
            except (AttributeError, TypeError, ValueError):
                continue
            if (not _CHANNEL_RE.match(cid) or not fg.same_account(str(r.get("agent") or ""), addr)
                    or str(r.get("paymentStatus") or "").upper() == "REFUNDED"
                    # Chỉ miner agent đã mua TRỰC TIẾP: kênh gateway đứng tên ví (nếu FLOP ghi như vậy) không bị nhận nhầm.
                    or _mkey(str(r.get("miner") or "")) not in ms):
                continue
            sc = _short(cid)
            if sc in tracked:
                continue
            if sc in done_set:
                try:
                    unbooked = (booked_fn is not None and str(r.get("paymentStatus") or "").upper() == "PAID"
                                and not booked_fn(cid))
                except Exception:
                    unbooked = False
                if not unbooked:
                    continue
                g["done"] = [d for d in (g.get("done") or []) if d != sc]
                why = "đã xử lý nhưng sổ chưa ghi (sổ bị tua về bản cũ)"
            elif floor and opened >= floor:              # kênh đã biết đã bị loại ở trên; mở đúng giây phiên cuối vẫn có thể mất
                why = "mất dấu (state/KV cũ, tìm lại qua explorer)"
            else:
                continue
            rec = {"channel": cid.lower(), "ts": opened, "network": network, "miner": str(r.get("miner") or ""),
                   "error": why}
            esc = _flop(r.get("escrow"))
            if esc:
                rec["max_flop"] = _flop_str(esc)
            pending.append(rec)
            tracked.add(sc)
            alert(f"⚠️ FLOP direct: kênh {cid[:18]}… đứng tên ví mình — {why} — đã đưa lại vào theo dõi để ghi sổ.")

    # 1) Đối soát kênh đã mở ở các lượt trước.
    keep = []
    _seen_kind = {}
    _refunds = {}

    def refunded_by_wallet(cid):
        # Đọc giao dịch ví MỘT lần mỗi lượt, chỉ khi có kênh lỗi 404; lỗi đọc -> coi như không biết (giữ như cũ).
        if "ids" not in _refunds:
            try:
                _refunds["ids"] = refunded_channel_ids(own_txs_fn(addr))
            except Exception as e:
                log(f"[direct] đọc giao dịch ví lỗi ({type(e).__name__}) — thử lại lượt sau")
                _refunds["ids"] = set()
        return str(cid or "").lower() in _refunds["ids"]

    for p in pending:
        if p.get("network") and p.get("network") != network:
            # Kênh của mạng khác (chuyển devnet <-> testnet): explorer mạng này luôn 404, cũng không ghi sổ được ở
            # chế độ này — giữ lại chỉ chặn miner / chiếm chỗ FLOP_DIRECT_MAX_PENDING suốt 48 giờ.
            st = dict(g.get("stats") or {})
            st["other_network"] = int(st.get("other_network") or 0) + 1
            g["stats"] = st
            _mark_done(g, p["channel"])
            log(f"[direct] bỏ theo dõi kênh {p['channel'][:12]}… của mạng {p.get('network')} (đang chạy {network})")
            continue
        try:
            info = fetch_channel(p["channel"])
        except Exception as e:
            log(f"[direct] đọc kênh {p['channel'][:12]}… lỗi ({type(e).__name__}) — thử lại lượt sau")
            # Explorer lỗi mà kênh LỖI đã quá hạn: vẫn thử lấy lại escrow — flop_recover.mjs đọc kênh trên chain (block
            # đã chốt) và chỉ gọi expireForceOpen/timeout khi chain cho phép; kênh đang settle/đã đóng thì không đụng.
            if (chain_channels_fn is not None and p.get("error") and not p.get("rec_tx") and not p.get("chain_final")
                    and now - int(p.get("ts") or now) >= RECOVER_FIRST_SEC
                    and now - int(p.get("rec_at") or 0) >= RECOVER_RETRY_SEC
                    and int(p.get("rec_tries") or 0) < RECOVER_MAX_TRIES):
                to_recover.append(p["channel"])
            keep.append(p)
            continue
        kind, amount = classify_channel(info, addr)
        _seen_kind[str(p.get("channel"))] = (kind, str((info or {}).get("status") or "-"),
                                             str((info or {}).get("paymentStatus") or "-"))
        if kind == "missing" and p.get("error") and own_txs_fn is not None and refunded_by_wallet(p["channel"]):
            kind = "refunded"                          # force-open hết hạn, ví đã tự lấy lại escrow (explorer xoá kênh)
            log(f"[direct] kênh lỗi {p['channel'][:12]}… đã được ví hoàn (expireForceOpen) — gỡ chặn miner "
                f"{str(p.get('miner') or '')[:8]}…")
        if kind == "paid":
            if p.get("network") == network and book_fn and amount > 0:
                # Settle HỢP TÁC trả hết escrow (99% miner + 1% phí kiểm toán, không về ví) -> ví mất cả escrow.
                # Settle cưỡng bức trả theo khối lượng, phần còn lại có thể hoàn -> chỉ trừ số đã trả (không đoán).
                coop = info.get("cooperative")
                esc = None
                if coop is True or (coop is None and not p.get("force")):
                    esc = _flop(info.get("escrow")) or (Decimal(str(p["max_flop"])) if p.get("max_flop") else None)
                r = book_fn(amount, p["channel"], p.get("model") or "", escrow=esc) or {}
                if r.get("outcome") not in ("direct_settled", "duplicate"):
                    log(f"[direct] ⚠️ không ghi được sổ cho kênh {p['channel'][:12]}… ({r.get('outcome')})")
                    keep.append(p)
                    continue
                if r.get("outcome") == "direct_settled":
                    out["booked"] += 1
                    out["booked_flop"] += float(amount)
            out["settled"] += 1                        # PAID trên explorer (cả khi tập devnet, không ghi sổ)
            st = dict(g.get("stats") or {})
            st["paid"] = int(st.get("paid") or 0) + 1
            st["paid_flop"] = round(float(st.get("paid_flop") or 0) + float(amount), 9)
            g["stats"] = st
            _learn(g, ms, p, info)
            _release_session_hold(ms, p)
            if p.get("own_noted") and own_unnote_fail(ms, p.get("miner"), p.get("ts")):
                log(f"[direct] miner {str(p.get('miner'))[:8]}… chốt muộn kênh từng bỏ dở — xoá lần hỏng đã ghi")
            own_note(ms, p.get("miner"), True, now)
            breaker_ok(g)
            _mark_done(g, p["channel"])
            log(f"[direct] kênh {p['channel'][:12]}… đã settle đứng tên ví mình: {float(amount):.6g} FLOP"
                + ("" if book_fn else " (" + network + ", không ghi sổ)"))
        elif kind == "refunded":
            _close_refunded(g, ms, p, now, _flop((info or {}).get("escrow")))
            log(f"[direct] kênh {p['channel'][:12]}… đóng không trả tiền (hoàn escrow, 0 FLOP)")
        elif kind == "foreign":
            alert(f"⚠️ FLOP direct: kênh {p['channel'][:18]}… KHÔNG đứng tên ví agent theo explorer — không ghi sổ.")
            _mark_done(g, p["channel"])
        elif kind == "missing" and now - int(p.get("ts") or now) >= MISSING_DROP_SEC:
            # Explorer 404 cả hai ngày: chain reset / indexer mất dữ liệu / CLI báo id không tồn tại. Giữ mãi thì
            # đủ FLOP_DIRECT_MAX_PENDING là dừng hẳn (kênh lỗi thì chặn miner mãi) -> bỏ theo dõi và báo để kiểm tay.
            st = dict(g.get("stats") or {})
            st["missing"] = int(st.get("missing") or 0) + 1
            g["stats"] = st
            _mark_done(g, p["channel"])
            alert(f"⚠️ FLOP direct: kênh {p['channel'][:18]}… vẫn không có trên explorer sau "
                  f"{MISSING_DROP_SEC // 3600}h — bỏ theo dõi (không ghi sổ). Kiểm ví {addr[:8]}… trên RPC nếu nghi FLOP bị khoá.")
        else:
            age = now - int(p.get("ts") or now)
            if kind == "posted" and not p.get("force"):
                p = {**p, "force": True}            # explorer cho thấy settle cưỡng bức (kênh mồ côi / khôi phục từ KV)
            if (p.get("force") and kind == "open" and age >= STUCK_OPEN_SEC and not p.get("fin_tx")
                    and not p.get("fs_tx") and (p.get("mt") or MT_SINCE_TS <= int(p.get("ts") or 0) < MT_UNTIL_TS)):
                # Cờ "force" mà kênh vẫn LOCKED nhiều giờ (chưa ai gửi settle): không phải settle cưỡng bức đang chờ
                # cửa sổ tranh chấp. 18/12: kênh nhiều lượt bị bỏ dở được ghi nhầm "force" (đóng không hợp tác) ->
                # nằm chờ 7 ngày, không lấy lại cọc, chiếm hết chỗ chờ. Bỏ cờ, xử như kênh kẹt.
                p = {k: v for k, v in p.items() if k != "force"}
            if p.get("force"):
                # Settle cưỡng bức: chờ cửa sổ tranh chấp 7 ngày là BÌNH THƯỜNG — không báo "kẹt" sau 6 giờ.
                if p.get("fin_tx"):
                    # Đã finalize thành công: chỉ chờ explorer ghi PAID, KHÔNG gọi lại (lần sau sẽ lỗi vì kênh đã xong,
                    # tốn phí và báo nhầm "thất bại"). Quá FINALIZE_RETRY_SEC × 3 mà chưa PAID thì báo một lần.
                    if now - int(p.get("fin_at") or now) >= FINALIZE_RETRY_SEC * FINALIZE_PAID_ALERT_DAYS \
                            and not p.get("fin_alerted"):
                        p = {**p, "fin_alerted": now}
                        alert(f"⚠️ FLOP direct: kênh {p['channel'][:18]}… đã finalize (tx {str(p['fin_tx'])[:18]}…) "
                              f"{FINALIZE_PAID_ALERT_DAYS} ngày mà explorer chưa ghi PAID — kiểm kênh trên explorer/RPC.")
                elif age >= FINALIZE_AFTER_SEC and now - int(p.get("fin_at") or 0) >= FINALIZE_RETRY_SEC \
                        and int(p.get("fin_tries") or 0) < FINALIZE_MAX_TRIES:
                    to_finalize.append(p["channel"])
                keep.append(p)
                continue
            if kind == "open" and age >= STUCK_OPEN_SEC and not p.get("error"):
                p = {**p, "error": f"còn khoá quá {STUCK_OPEN_SEC // 3600} giờ"}
                log(f"[direct] kênh {p['channel'][:12]}… còn khoá {age // 60} phút — coi như bỏ dở, lấy lại cọc khi chain "
                    "cho phép (không chiếm chỗ chờ)")
            if kind == "missing" and age >= RECOVER_FIRST_SEC and p.get("mt") and p.get("empty") and not p.get("error"):
                p = {**p, "error": OPEN_UNCONFIRMED_ERR}          # bản ghi cũ (trước 24/12) của phiên chưa từng mở được
            tries = int(p.get("rec_tries") or 0)
            if (age >= RECOVER_FIRST_SEC and kind in ("open", "missing") and not p.get("rec_tx")
                    and ((now - int(p.get("rec_at") or 0) >= RECOVER_RETRY_SEC and tries < RECOVER_MAX_TRIES)
                         # Kênh còn khoá lâu (thường do RPC trễ lúc thử): thử tiếp thưa hơn, không bỏ cọc nằm mãi.
                         or (age >= STUCK_OPEN_SEC and now - int(p.get("rec_at") or 0) >= STUCK_RETRY_SEC
                             and tries < STUCK_MAX_TRIES))):
                to_recover.append(p["channel"])        # quá hạn mà chưa xong: thử lấy lại escrow (chain tự kiểm hạn)
            if age >= PENDING_ALERT_SEC and not p.get("alerted"):
                p = {**p, "alerted": now}
                alert(f"⚠️ FLOP direct: kênh {p['channel'][:18]}… chưa xong sau "
                      f"{(now - int(p.get('ts') or now)) // 3600}h ({kind}). FLOP có thể đang bị khoá on-chain "
                      "tới hạn — kiểm kênh trên explorer/RPC.")
            keep.append(p)
    g["pending"] = keep[-PENDING_KEEP:]
    out["booked_flop"] = round(out["booked_flop"], 9)
    g["miners"] = ms                          # công suất vừa học không mất khi lượt dừng sớm ở các chốt dưới
    # Settle cưỡng bức đã qua cửa sổ tranh chấp -> tự finalize (tối đa FINALIZE_MAX_TRIES lần, mỗi ngày một lần). Chạy
    # TRƯỚC các chốt "đã tắt / cấu hình lỗi / mọi miner bị chặn": tắt mua trực tiếp không được để escrow của kênh cũ
    # nằm khoá mãi và chi tiêu của nó không bao giờ được tính.
    if to_finalize and (deadline is None or clock() + 120 + 180 * len(to_finalize) < deadline):
        results = finalize_channels(to_finalize, wkey=wkey, addr=addr, network=network, runner=runner, log=log,
                                    alert=alert)
        for p in g["pending"]:
            if p.get("channel") in results:
                ok, info_s = results[p["channel"]]
                p["fin_at"], p["fin_tries"] = now, int(p.get("fin_tries") or 0) + 1
                if ok:
                    p["fin_tx"] = info_s
                elif p["fin_tries"] >= FINALIZE_MAX_TRIES:
                    alert(f"⚠️ FLOP direct: finalize kênh settle cưỡng bức {p['channel'][:18]}… thất bại "
                          f"{p['fin_tries']} lần ({info_s[:100]}) — FLOP còn khoá, chi tiêu chưa được tính; kiểm tay.")
    # Explorer sập: MỌI kênh của ví mà chain vừa liệt kê (khung các phiên bị ngắt), chưa xử lý xong, cũng đi lấy lại escrow —
    # kể cả kênh không khớp khoản giữ nào và kênh đã theo dõi nhưng hết lượt thử. An toàn: flop_recover.mjs chỉ hoàn kênh
    # ĐỨNG TÊN VÍ đang PendingAck/Open QUÁ HẠN (tiền về chính ví), kênh khác chỉ đọc. Lượt 30/11 06:28Z: chain liệt kê 14
    # kênh mà 7 kênh PendingAck quá hạn (3.5 FLOP) không được gửi đi vì không khớp khoản giữ / hết lượt thử.
    extra = {}
    if chain_rows:
        skip = set(g.get("done") or []) | set(g.get("chain_closed") or [])
        by_id = {str(p.get("channel") or "").lower(): p for p in g["pending"]}
        for r in chain_rows:
            cid = str(r.get("channelId") or "").lower()
            if not _CHANNEL_RE.match(cid) or _short(cid) in skip or cid in to_recover:
                continue
            p = by_id.get(cid)
            if p is not None and (p.get("chain_final") or now - int(p.get("rec_at") or 0) < RECOVER_RETRY_SEC):
                continue
            if p is None:
                extra[cid] = r
            to_recover.append(cid)
        # Kênh chỉ chain biết đi TRƯỚC: chúng chỉ có ở lượt quét chain (mỗi CHAIN_SCAN_SEC); kênh đang theo dõi thì lượt
        # nào cũng được thử lại.
        to_recover = [c for c in to_recover if c in extra] + [c for c in to_recover if c not in extra]
    # Mỗi lượt chỉ hỏi được 8 kênh: kênh lâu chưa hỏi đi trước. 24/12: 38 kênh theo thứ tự cố định, hơn 20 lượt liền chỉ hỏi
    # lại các kênh cũ nhất, kênh chưa từng mở được không bao giờ tới lượt nên không được bỏ theo dõi.
    rec_at = {str(p.get("channel")): int(p.get("rec_at") or 0) for p in g["pending"]}
    only = recover_only(g["pending"])
    if any(str(c).lower() in only for c in to_recover):          # một kênh duyệt riêng tới lượt gửi: gửi chung cả các kênh kia (rẻ hơn)
        to_recover += [p["channel"] for p in g["pending"] if str(p["channel"]).lower() in only and p["channel"] not in to_recover]
    to_recover.sort(key=lambda c: (str(c).lower() not in only, c not in extra, rec_at.get(c, 0)))
    # Lấy lại escrow theo lô VỪA thời gian còn lại của lượt (mỗi kênh ~90 s + 150 s khởi động), không phải cả lô hoặc
    # không gì: trước đây điều kiện tính cho cả 8 kênh (870 s) mà bước này chạy khi lượt đã đi ~380/1020 s -> 7 kênh
    # PendingAck quá hạn bị bỏ qua MỖI lượt, không một dòng log (30/11).
    if to_recover and deadline is not None:
        fit = int((deadline - clock() - 150) // 90)
        if fit < min(8, len(to_recover)):
            log(f"[direct] lấy lại escrow {max(0, fit)}/{len(to_recover)} kênh lượt này — không đủ thời gian của lượt "
                "cho cả lô, phần còn lại lượt sau")
        to_recover = to_recover[:max(0, fit)]
    if to_recover:
        why = ""
        if rpc_ready_fn is not None:
            try:
                # Có kênh sẽ GỬI thật: block chốt hơi cũ thì chờ block mới như lúc mở phiên (31/12: lệch 18 s là bỏ cả lượt).
                room = rpc_lag_wait_sec() if recover_send_on() or any(str(c).lower() in only for c in to_recover) else 0
                if deadline is not None:
                    room = min(room, deadline - clock() - 150 - 90 * min(8, len(to_recover)))
                why = wait_rpc_fresh(rpc_ready_fn, room, clock=clock, log=log)
            except Exception as e:
                why = f"không kiểm được RPC ({type(e).__name__})"
        if why:
            sends = recover_send_on() or any(str(c).lower() in only for c in to_recover)
            log(f"[direct] chưa {'lấy lại escrow' if sends else 'kiểm được hạn lấy cọc của'} {len(to_recover)} kênh — RPC chưa sẵn sàng"
                f"{' để ký' if sends else '; tự lấy cọc đang tắt, không gửi gì'} ({why})")
        else:
            results = recover_channels(to_recover[:8], wkey=wkey, addr=addr, network=network, runner=runner, log=log, only=only)
            _apply_pending_recover(g, ms, results, now, log, alert)
            for cid, row in extra.items():
                r = results.get(cid)
                if not r:
                    continue
                act = r.get("action")
                try:
                    back = int(str(r.get("refunded") or "0"))
                except ValueError:
                    back = 0
                try:
                    opened = int(row.get("openedAt") or 0) // 1000
                except (TypeError, ValueError):
                    opened = 0
                rec = {"channel": cid, "ts": opened or now, "network": network, "miner": str(row.get("miner") or ""),
                       "error": "kênh của ví tìm qua chain (explorer sập)"}
                esc = _flop(row.get("escrow"))
                if esc:
                    rec["max_flop"] = _flop_str(esc)
                if r.get("ok") is True and r.get("tx") and back > 0 and act == "expire":
                    _close_refunded(g, ms, rec, now, _flop(back))
                    log(f"[direct] đã gửi expireForceOpen cho kênh {cid[:12]}… (tx {str(r['tx'])[:12]}…) — chain hoàn "
                        f"{float(_flop(back)):.6g} FLOP về ví")
                elif r.get("ok") is True and r.get("tx"):
                    # timeout (kênh Open: miner có thể đã làm một phần): theo dõi để explorer phân xử khi sống lại.
                    g["pending"].append({**rec, "rec_tx": str(r["tx"])[:80], "rec_at": now, "rec_tries": 1})
                    log(f"[direct] đã gửi {act} cho kênh {cid[:12]}… (tx {str(r['tx'])[:12]}…) — chờ explorer ghi nhận")
                elif r.get("ok") is False:
                    log(f"[direct] lấy lại escrow kênh {cid[:12]}… lỗi ({act}): {str(r.get('error'))[:400]}")
                elif act in ("closed", "none", "foreign"):
                    # Đã đóng (trả hay hoàn: explorer/quét mất dấu phân xử) hoặc không phải của ví: khỏi gửi lại mỗi lần quét.
                    g["chain_closed"] = ([c for c in (g.get("chain_closed") or []) if c != _short(cid)]
                                         + [_short(cid)])[-DONE_KEEP:]
    if not enabled():
        return done("off", reason="đã tắt — chỉ đối soát kênh còn chờ")
    cfg, errs = config()
    if errs:
        return done("unconfigured", reason="; ".join(errs)[:300])
    deny_all = [d.strip() for d in list(deny or ()) + _env("FLOP_DIRECT_DENY_MINERS").split(",")
                if d.strip() and fg.account_pubkey(d.strip()) is not None]
    miners, refused = [], []
    for m in cfg["miners"]:
        if fg.same_account(m["miner"], addr):
            refused.append("miner là chính ví agent — tự giao dịch không được tính")
        elif any(fg.same_account(d, m["miner"]) for d in deny_all):
            refused.append("miner nằm trong danh sách chặn (independent demand only)")
        else:
            miners.append(m)
    if not miners:
        return done("refused", reason="; ".join(dict.fromkeys(refused))[:300])

    def mstate(m):
        return ms.setdefault(_mkey(m["miner"]), {})

    for m in miners:                                 # model khác cỡ tốn việc khác nhau mỗi lượt (turns_fit)
        gnb = MODEL_GN_PER_BYTE.get(str(m.get("model") or "").lower())
        if gnb:
            mstate(m)["gnb"] = gnb


    if forget_channels(g, ms, now=now, fetch_channel=fetch_channel, log=log):
        g["miners"] = ms
        out["forgotten"] = True
    if release_unknown_holds(g, ms, now=now, addr=addr, nonce_fn=nonce_fn, log=log):
        g["miners"] = ms

    # 2) Chốt chung.
    if int(g.get("unknown_until") or 0) > now:                      # bản cũ: giữ chung
        return done("hold_unknown", reason="lượt trước không rõ kết quả — chờ đối soát trước khi mở kênh mới")
    if int(g.get("wait_until") or 0) > now:
        return done("backoff", reason=f"nghỉ tới {g['wait_until']} ({g.get('wait_why', '')})")
    if breaker_check(g, now, alert, log):                            # kênh bị hoàn lúc đối soát cũng tính
        return done("fail_breaker", reason=str((g.get("fail_run") or {}).get("last") or "") or None)
    if not plist:
        return done("unconfigured", reason="chưa có đề bài (FLOP_GATEWAY_PROMPTS / FLOP_KIBBLE_REQUEST_QUESTIONS)")
    waiting_index = [p for p in keep if not p.get("error")]
    if len(waiting_index) >= cfg["max_pending"]:
        old = sorted(waiting_index, key=lambda p: int(p.get("ts") or 0))[:5]
        log(f"[direct] {len(waiting_index)} kênh chờ explorer; cũ nhất: "
            + ", ".join(f"{str(p.get('channel'))[:10]}… {(now - int(p.get('ts') or now)) // 60}p"
                        f" thử lấy cọc {int(p.get('rec_tries') or 0)}" + (" đã gửi" if p.get("rec_tx") else "")
                        + (" [{}/{}/{}]".format(*_seen_kind[str(p.get("channel"))])
                           if str(p.get("channel")) in _seen_kind else " [chưa đọc]")
                        + (" force" if p.get("force") else "")
                        for p in old))
        return done("pending", reason=(f"{len(waiting_index)} kênh chờ explorer ghi nhận (>= FLOP_DIRECT_MAX_PENDING) "
                                       "— không mở thêm"))

    _health = {}
    _gate, _gate_logged = {}, set()
    _stab_logged, _stab_cache = set(), {}

    def _rate_min(m) -> int:
        """Chấm miner theo kênh cọc từ mức này (FLOP), 0 = mọi kênh: tăng tốc dồn cả ví nên kênh nhỏ không nói lên gì."""
        return BOOST_RATE_MIN_FLOP if boost_on() and prefer_tier(m["miner"], [long_miners()]) == 0 else 0

    def _stab_net(m):
        sv = mstate(m).get("stab")
        if isinstance(sv, dict) and int(sv.get("min") or 0) != _rate_min(m):
            return None                                   # số liệu chấm theo cỡ cọc khác: coi như chưa có
        lim = STAB_STALE_MAX_SEC if _explorer["down"] else STAB_MAX_AGE_SEC
        if isinstance(sv, dict) and isinstance(sv.get("net"), dict) and 0 <= now - int(sv.get("at") or 0) <= lim:
            return sv["net"]
        return None

    def _stab_score(m):
        k = _mkey(m["miner"])
        if k not in _stab_cache:
            import miner_stability
            sv = mstate(m).get("stab") or {}
            net_now = int(sv.get("at") or now) if _explorer["down"] else None
            floor = long_min_paid() if prefer_tier(m["miner"], [long_miners()]) == 0 else 0
            _stab_cache[k] = miner_stability.score(_stab_net(m), mstate(m), now, net_now=net_now, floor=floor)
        return _stab_cache[k]

    def _stab_stale(m):
        sv = mstate(m).get("stab")
        net = _stab_net(m)
        return net is None or "r50" not in net or now - int((sv or {}).get("at") or 0) >= STAB_REFRESH_SEC

    def _stab_read(m):
        """Đọc lại kênh của miner từ explorer -> lưu số liệu mạng. True nếu đọc được."""
        import miner_stability
        low = _rate_min(m)
        rows = miner_history_fn(m["miner"], low) if low else miner_history_fn(m["miner"])
        mstate(m)["stab"] = {"at": int(now), "net": miner_stability.net_stats(deposits_from(rows, low) if low else rows, now),
                             "read": int(time.time()), **({"min": low} if low else {})}
        _stab_cache.pop(_mkey(m["miner"]), None)
        return True

    def _cheap_fast(m):
        return cheap_fast_cost(mstate(m), _stab_net(m), now, cfg.get("max_flop") or cfg.get("escrow_cap"))

    def _few(m) -> int:
        """0 = miner chạy được từ MANY_TURNS lượt mà ví đủ tiền cọc: đứng trước trong nhóm. 1 = miner khác."""
        if not many_turns(mstate(m), now, _group_sec(m) or LONG_SESSION_SEC):
            return 1
        dep, av = deposit_est(mstate(m), _stab_net(m))[0], avail()
        cap = cfg.get("max_flop") or cfg.get("escrow_cap")
        return 1 if dep and (cap and dep > float(cap) or av is not None and dep > float(av)) else 0

    def _stab_sort():
        import miner_stability
        _stab_cache.clear()
        first = first_tiers()                      # nhóm nhiều lượt + BẬC ĐẦU của FLOP_DIRECT_PREFER_MINERS (22/12)
        def _key(m):
            k = miner_stability.sort_key((m, _stab_score(m)))
            no_tier = 1 if _stab_score(m).get("tier") is None else 0
            # Nhóm ưu tiên đi trước, nhưng chỉ trong số miner không bị loại VÀ đạt nấc; miner không đạt vẫn ở sau.
            grp = prefer_tier(m["miner"], first)
            grp = grp if grp >= 0 else len(first)
            if (_stab_score(m).get("tier") or 0) >= len(miner_stability.TIERS):
                grp += 0.5                                     # nấc E (ngưỡng riêng của nhóm nhiều lượt): sau miner nấc A-D cùng nhóm
            if grp < len(first) and not no_tier and not k[0]:      # trong nhóm ưu tiên: >= 120 lượt, cọc thấp + nhanh, rồi mới tới nấc
                k = k[:1] + ((_few(m), _cheap_fast(m)),) + k[1:]
                return (k[0], no_tier, grp) + k[1:4] + (chain_load_rank(mstate(m), now),) + k[4:]
            return (k[0], no_tier, grp) + k[1:3] + (chain_load_rank(mstate(m), now),) + k[3:]   # cùng nấc: còn nhiều chỗ trước
        rr.sort(key=_key)
        # 22/12: cọc bằng nhau thì miner chia nhiều công suất cho mỗi kênh đi trước (kênh đóng sớm hơn, chạy được nhiều lượt).
        # Chỉ trong đoạn đầu hàng: nhóm ưu tiên, không bị loại, đạt nấc.
        if multiturn_on():
            a = 0
            for t in (x for i in range(len(first)) for x in (i, i + 0.5)):
                n = a
                while n < len(rr) and _key(rr[n])[:3] == (0, 0, t):
                    n += 1
                if n - a > 1:
                    rr[a:n] = share_reorder(rr[a:n], lambda m: deposit_est(mstate(m), _stab_net(m))[0],
                                            lambda m: close_sec_est(mstate(m), _stab_net(m), now))
                a = n

    def _stab_recheck(m):
        """Ngay trước khi mở: số liệu mạng cũ hơn STAB_FRESH_SEC thì đọc lại; '' nếu miner vẫn đạt nấc và còn >= 2 chỗ
        (khi biết số chỗ), không thì lý do. Explorer lỗi -> dùng số liệu đã có (đã đạt nấc lúc xếp hạng)."""
        sv = mstate(m).get("stab") or {}
        if miner_history_fn is not None and not _explorer["down"] and \
                time.time() - int(sv.get("read") or sv.get("at") or 0) > STAB_FRESH_SEC:
            try:
                _stab_read(m)
            except Exception:
                pass
        r = _stab_score(m)
        if r["excl"]:
            return f"không ổn định (số liệu mới): {r['excl']}"
        if r.get("tier") is None:
            return f"số liệu mới: {r['tier_why']}"
        net = _stab_net(m) or {}
        mm = re.match(r"(\d+)/(\d+)$", str(mstate(m).get("busy_slots") or ""))
        busy_n = net.get("open_now")
        if mm and isinstance(busy_n, int) and int(mm.group(2)) - busy_n < STAB_MIN_FREE_SLOTS:
            mstate(m).update(wait_until=now + 120, wait_why="chỉ còn ít chỗ")
            return (f"chỉ còn {max(0, int(mm.group(2)) - busy_n)} chỗ ({busy_n} kênh đang mở / {mm.group(2)} chỗ) — "
                    f"kênh {mt_turns()} lượt cần ít nhất {STAB_MIN_FREE_SLOTS} chỗ trống")
        return ""
    _explorer = {"down": False}

    _big = []

    def big_escrow():
        """Ngưỡng "cọc lớn" để chấm tỉ lệ PAID: nửa cỡ phiên sắp đặt (số dư khả dụng / số phiên chia, trần phiên), tối
        thiểu BIG_ESCROW_MIN. Chỉ khi chia số dư; không thì None (giữ dải theo trần escrow như cũ)."""
        if not _big:
            v = None
            if cfg.get("escrow_all") and int(cfg.get("split") or 1) > 1 and cfg.get("max_flop"):
                b0 = avail()
                if b0 is not None and b0 > 0:
                    share = min(Decimal(str(cfg["max_flop"])), b0 / int(cfg["split"]))
                    v = max(BIG_ESCROW_MIN, share / 2)
            _big.append(v)
        return _big[0]

    _recent, _recent_logged = {}, set()

    def health(m):
        """("ok"|"stale"|"new"|"unknown", số PAID gần đây, giờ PAID mới nhất) — đọc explorer MỘT lần mỗi miner mỗi lượt."""
        k = _mkey(m["miner"])
        if k not in _health:
            if miner_channels_fn is None or not _health_on():
                _health[k] = ("unknown", 0, None, None)
            else:
                rows, err = None, ""
                if not _explorer["down"]:
                    try:
                        rows = miner_channels_fn(m["miner"])
                    except Exception as e:
                        err = type(e).__name__
                        _explorer["down"] = True
                if rows is not None:
                    _gate[k] = miner_gate(rows, now)
                    mstate(m)["gate"] = list(_gate[k]) + [int(now)]
                    _health[k] = miner_health(rows, now) + (latest_outcome_paid(rows, now),)
                    mstate(m)["health"] = list(_health[k]) + [int(now)]
                    cap = cfg.get("max_flop") or cfg.get("escrow_cap")
                    mstate(m)["rate"] = list(miner_paid_rate(rows, now, cap, min_escrow=big_escrow())) + [int(now)]
                    _recent[k] = miner_recent_fails(rows, now)
                else:
                    _health[k] = cached_health(mstate(m).get("health"), now)
                    why = f"lỗi ({err})" if err else "bỏ qua (explorer đang lỗi)"
                    log(f"[direct] đọc kênh của miner {m['miner'][:8]}… {why} — "
                        + (f"dùng sức khoẻ đã lưu: {_health[k][0]}" if _health[k][0] != "unknown"
                           else "không có sức khoẻ đã lưu, không chấm"))
        return _health[k]

    def gate(m):
        """(lý do không qua cổng chất lượng | '', PAID, số kênh hoàn tất). Đọc explorer qua health(); explorer lỗi ->
        kết quả đã lưu nếu chưa cũ hơn GATE_CACHE_SEC, không thì coi như không đạt (không đủ bằng chứng)."""
        k = _mkey(m["miner"])
        if k not in _gate:
            if miner_channels_fn is None:
                _gate[k] = ("", 0, 0)
                return _gate[k]
            if _health_on():
                health(m)
            elif not _explorer["down"]:
                try:
                    rows = miner_channels_fn(m["miner"])
                    _gate[k] = miner_gate(rows, now)
                    mstate(m)["gate"] = list(_gate[k]) + [int(now)]
                except Exception:
                    _explorer["down"] = True
            if k not in _gate:
                sv = mstate(m).get("gate")
                try:
                    if 0 <= now - int(sv[3]) <= GATE_CACHE_SEC:
                        _gate[k] = (str(sv[0]), int(sv[1]), int(sv[2]))
                except (TypeError, ValueError, IndexError):
                    pass
                if k not in _gate:
                    _gate[k] = ("explorer lỗi, không chấm được chất lượng", 0, 0)
        return _gate[k]

    _cat_noted = {}                                       # model -> danh mục đã ghi vào cat_seen
    _op_logged, _cat_logged, _cat_sane, _slow_logged, _price_logged = set(), set(), {}, set(), set()
    if isinstance(g.get("op_hold"), dict):
        g["op_hold"] = {k: v for k, v in g["op_hold"].items()
                        if isinstance(v, dict) and int(v.get("until") or 0) > now}

    # Giá trong catalog hết hạn sau ~2 phút nên miner lúc có lúc không (22/12: 5HK1uwwn, 5DoFiXLc, 5ECZcVAi bị nghỉ 6 giờ
    # oan). Catalog của lượt này lại có ĐÚNG MỘT giá cho miner (điều SDK đòi) -> hết nghỉ, trừ khi vừa bị từ chối.
    for m in (cfg["miners"] if catalog_fn is not None else []):
        st = mstate(m)
        left = int(st.get("wait_until") or 0) - now
        if st.get("wait_why") != CATALOG_REJECT_WHY or not 0 < left <= CATALOG_REJECT_SEC - CATALOG_RELEASE_SEC:
            continue
        try:
            n_price = sum(1 for x in catalog_fn(m["model"]) or [] if fg.same_account(x, m["miner"]))
        except Exception:
            break
        if n_price == 1:
            st.pop("wait_until", None)
            st.pop("wait_why", None)
            log(f"[direct] miner {m['miner'][:8]}… có giá trong catalog trở lại — hết nghỉ sớm {left // 60} phút")

    # Chờ nhóm nhiều lượt (27/12, chủ ví): g["long_wait"] = {"since": bắt đầu chờ, "rich": ví đủ tiền cho miner của nhóm}.
    long_hold = {"ids": set(), "on": False, "refused": set(), "unready": set()}

    def long_left() -> int:
        """Số giây còn phải chờ nhóm nhiều lượt trước khi dùng miner nhóm khác."""
        since = int((g.get("long_wait") or {}).get("since") or 0)
        return since + long_first_sec() - (now + int(clock() - t0))

    def long_only() -> bool:
        return long_group_only() or (bool(long_hold["ids"]) and long_left() > 0)

    def long_until() -> str:
        return ("miner nhóm khác đang tạm ngưng" if long_group_only()
                else f"còn {(long_left() + 59) // 60} phút mới dùng miner khác")

    def too_poor(st) -> bool:
        """Miner vừa đòi mức cọc cao hơn số dư dùng được của ví."""
        return (escrow_by_offer() and not cfg.get("escrow_all") and avail() is not None
                and over_cap(st, now, max(avail(), Decimal("0.000001"))))

    bare_done = []                        # các phiên mở thẳng đã mở trong lượt này

    def bare_left() -> int:
        return bare_open_max() - len(bare_done) - sum(1 for f in flights if f.ctx.get("bare"))

    def below_min_turns(m) -> bool:
        """Miner chắc chắn không chạy nổi FLOP_DIRECT_MIN_SESSION_TURNS lượt trong giờ còn lại (chưa biết phần chia -> False)."""
        need = min_session_turns()
        n = turns_fit({k: v for k, v in mstate(m).items() if k != "offer_dur"}, now, _long_session_sec(m)) if need else None
        return n is not None and n < need

    def blocked(m):
        """Lý do miner này không dùng được ở lượt này, hoặc ''."""
        st = mstate(m)
        if int(st.get("unknown_until") or 0) > now:
            return "hold_unknown"
        if _mkey(m["miner"]) not in long_hold["ids"] and long_only():
            return "wait_long"
        # Kênh lỗi của miner chặn miner tới khi kênh được giải quyết. Tắt lấy lại cọc (FLOP_DIRECT_RECOVER=0) thì kênh
        # bỏ dở không bao giờ được giải quyết -> chỉ chặn trong OWN_COOLDOWN_SEC đầu, không chặn miner mãi mãi.
        no_rec = not recover_send_on()
        if any(p.get("error") and fg.same_account(p.get("miner") or "", m["miner"])
               and not (no_rec and now - int(p.get("ts") or now) >= OWN_COOLDOWN_SEC) for p in g["pending"]):
            return "pending"
        if int(st.get("wait_until") or 0) > now:
            return "backoff"
        if st.get("offer_bare") and bare_open_max() and bare_left() <= 0:      # đủ số phiên mở thẳng của lượt này
            return "bare_quota"
        if own_select_on() and own_cooldown(st, now):
            return "own_cooldown"
        if over_cap(st, now, cfg.get("max_flop") or cfg.get("escrow_cap")):
            return "over_cap"
        # Ví không đủ mức cọc miner vừa đòi: không xin offer nữa, offer đã ký mà bỏ đó vẫn chiếm chỗ của miner tới khi hết hạn. 27/12:
        # ví dùng được 0,51 FLOP mà mỗi lượt vẫn xin 2-3 offer 1-1,25 của chính nhóm nhiều lượt rồi bỏ.
        if too_poor(st):
            return "low_balance"
        cb = chain_cap_block(st, now)
        if cb:
            if _mkey(m["miner"]) not in _slow_logged:
                _slow_logged.add(_mkey(m["miner"]))
                log(f"[direct] bỏ qua miner {m['miner'][:8]}… ({m.get('endpoint') or '?'}): "
                    + ("chưa có hiệu chuẩn công suất còn hạn trên chain — SDK không mở được kênh" if cb == "uncalibrated"
                       else f"kín chỗ trên chain ({(st.get('ccap') or [0, 0, 0, 0, 0])[4]} kênh đang giữ chỗ)"))
            return cb
        sw = slow_block(st, now)
        if sw:
            if _mkey(m["miner"]) not in _slow_logged:
                _slow_logged.add(_mkey(m["miner"]))
                log(f"[direct] loại miner chậm {m['miner'][:8]}… ({m.get('endpoint') or '?'}): {sw}")
            return "slow"
        ft = few_turns_block(st, now)
        if ft:
            if _mkey(m["miner"]) not in _slow_logged:
                _slow_logged.add(_mkey(m["miner"]))
                if _is_preferred(m["miner"], prefer_miners()):         # chỉ in miner nhóm ưu tiên, khỏi ngập log
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}…: {ft}")
            return "few_turns"
        # Không cách nào tới mức lượt tối thiểu của phiên: loại TRƯỚC khi xin offer (offer đã ký mà bỏ vẫn chiếm chỗ của miner). Bỏ
        # hạn offer cũ ra ngoài: miner đổi hạn offer giữa các lần ký (5Ci8KZWN: 1200 rồi 3600 block).
        if below_min_turns(m):
            return "few_turns"
        if stable_select_on():
            ex = _stab_score(m)["excl"]
            if ex:
                if _mkey(m["miner"]) not in _stab_logged:
                    _stab_logged.add(_mkey(m["miner"]))
                    log(f"[direct] tạm loại miner {m['miner'][:8]}… (không ổn định): {ex}")
                return "unstable"
            if _stab_score(m).get("tier") is None:
                return "no_tier"
        op = operator_key(m.get("endpoint") or "")
        oh = (g.get("op_hold") or {}).get(op) if op else None
        if isinstance(oh, dict) and int(oh.get("until") or 0) > now:
            if op not in _op_logged:
                _op_logged.add(op)
                log(f"[direct] tạm bỏ cụm miner {op} tới {time.strftime('%H:%M', time.gmtime(int(oh['until'])))} UTC "
                    f"— nút {str(oh.get('miner') or '')[:8]}… vừa hỏng: {str(oh.get('why') or '')[:80]}")
            return "operator_hold"
        if catalog_fn is not None:
            try:
                cat = catalog_fn(m["model"])
            except Exception:
                cat = None
            if cat is not None and m["model"] not in _cat_sane:
                # Catalog không khớp miner NÀO của danh sách (định dạng lạ / catalog rỗng tạm thời) -> không lọc theo nó,
                # tránh chặn nhầm cả danh sách.
                _cat_sane[m["model"]] = any(fg.same_account(x, mm["miner"]) for mm in cfg["miners"] for x in cat)
                if not _cat_sane[m["model"]]:
                    log(f"[direct] catalog gateway không có miner nào của danh sách cho {m['model']} — không lọc theo catalog")
            if cat is not None and _cat_sane.get(m["model"]):
                # Catalog là ảnh chụp ngắn hạn (mỗi giá hết hạn sau ~2 phút): một lần đọc thiếu miner không có nghĩa
                # miner bị loại (18/12: 27/65 miner, kể cả miner được trả nhiều nhất mạng). Nhớ lần thấy gần nhất; chỉ
                # bỏ qua miner KHÔNG xuất hiện trong catalog suốt CATALOG_SEEN_SEC.
                # Ghi cho MỌI miner có trong danh mục: miner kín chỗ không tới được bước này nên trước đây không bao giờ được ghi, rồi
                # một lần đọc thiếu là bị loại (01/01 10:47Z: 5CD96FHF, 5EyqNiBM, 5G6A3jc7).
                seen = g.setdefault("cat_seen", {})
                since = int(g.setdefault("cat_seen_since", now))
                if _cat_noted.get(m["model"]) != (ids := frozenset(cat)):
                    _cat_noted[m["model"]] = ids
                    seen.update((_mkey(mm["miner"]), now) for mm in cfg["miners"]
                                if mm["model"] == m["model"] and any(fg.same_account(x, mm["miner"]) for x in cat))
                if any(fg.same_account(x, m["miner"]) for x in cat):
                    seen[_mkey(m["miner"])] = now
                elif now - since < CATALOG_SEEN_SEC or now - int(seen.get(_mkey(m["miner"])) or 0) <= CATALOG_SEEN_SEC:
                    cat = None                          # 24 giờ đầu chỉ học; đã thấy trong 24 giờ -> không bỏ qua
            if cat is not None and _cat_sane.get(m["model"]) and not any(fg.same_account(x, m["miner"]) for x in cat):
                if _mkey(m["miner"]) not in _cat_logged:
                    _cat_logged.add(_mkey(m["miner"]))
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — catalog gateway chưa có giá cho {m['model']} "
                        "(CLI sẽ từ chối)")
                return "not_in_catalog"
        if quality_gate_on() and miner_channels_fn is not None:
            gw = gate(m)[0]
            if gw:
                if _mkey(m["miner"]) not in _gate_logged:
                    _gate_logged.add(_mkey(m["miner"]))
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — không qua cổng chất lượng: {gw}")
                return "quality"
        h = health(m)
        if h[0] == "stale" and now - int(st.get("probe_at") or 0) < STALE_PROBE_SEC:
            return "stale"
        rf = _recent.get(_mkey(m["miner"]))
        if rf and recent_fail_check() and rf[0] >= RECENT_FAIL_N and rf[0] > rf[1]:
            if _mkey(m["miner"]) not in _recent_logged:
                _recent_logged.add(_mkey(m["miner"]))
                log(f"[direct] bỏ qua miner {m['miner'][:8]}… — 1 giờ qua {rf[0]} kênh bị hoàn tiền, {rf[1]} PAID "
                    "(đang quá tải)")
            return "recent_fail"
        return ""

    day = time.strftime("%Y-%m-%d", time.gmtime(now))
    ds = g.get("day") if isinstance(g.get("day"), dict) and g["day"].get("day") == day else {"day": day, "escrow": 0.0}
    limit, paced = pace_limit(cfg, now, salt=addr)
    # Khi nhịp đang giới hạn: đợi tích đủ ~một phần giờ (trần/24, ≤ trần phiên) rồi mới mở, kẻo mỗi lượt 5 phút
    # mở một phiên vụn. Hết cửa sổ thì không còn ngưỡng này: phần còn thiếu thu phiên cho vừa.
    chunk = min(float(cfg["escrow_cap"]), float(cfg["per_day"]) / 24) if paced else 0.0
    cap_kind = "paced" if paced else "daily_cap"

    def cap_reason():
        if paced:
            return (f"trải đều: đến giờ này được cam kết {limit:.4g}/{cfg['per_day']:g} FLOP, đã cam kết "
                    f"{float(ds['escrow']):.4g} — lượt sau tiếp")
        return f"đã cam kết {float(ds['escrow']):.4g} FLOP hôm nay, trần {cfg['per_day']:g}"

    # Trần CHUNG mỗi ngày của cả hai đường mua (gateway + trực tiếp): caller trả số FLOP còn được cam kết lúc ĐẦU lượt
    # (đã trừ phần đường kia và phần đường này đã cam kết). Trong lượt, trừ dần escrow vừa giữ.
    try:
        room0 = spend_room() if spend_room is not None else None
        room0 = Decimal(str(room0)) if room0 is not None else None
    except Exception as e:
        room0 = Decimal(0)                                  # không tính được hạn mức chung -> an toàn: không mở phiên
        log(f"[direct] không tính được trần chi chung ({type(e).__name__}) — không mở phiên lượt này")
    esc0 = Decimal(str(ds["escrow"]))

    def combined_left():
        if room0 is None:
            return None
        return room0 - (Decimal(str(ds["escrow"])) - esc0)

    def combined_reason():
        return (f"chạm trần chi chung mỗi ngày (FLOP_MAX_SPEND_PER_DAY, cả gateway lẫn mua trực tiếp): còn "
                f"{_flop_str(max(Decimal(0), combined_left()))} FLOP")

    bal = {"read": False, "avail": None}                 # số dư đọc MỘT lần mỗi lượt, trừ dần escrow đã đưa CLI

    def hold_back() -> Decimal:
        """Phần số dư KHÔNG đem đặt cọc: mức chừa phí + phí dự kiến của các phiên lượt này (mở kênh, có thể timeout),
        để sau khi trả phí ví vẫn còn >= FLOP_DIRECT_FEE_RESERVE."""
        n = max(1, int(cfg.get("split") or 1)) if cfg.get("escrow_all") else 1
        return cfg["fee_reserve"] + cfg.get("fee_session", Decimal(0)) * n

    def avail():
        if not bal["read"]:
            bal["read"] = True
            for i in range(BALANCE_READS if balance_fn is not None else 0):
                if i:
                    _sleep(2)
                try:
                    b = balance_fn(addr)
                    if b is not None:
                        bal["avail"] = Decimal(str(b)) - hold_back()
                        out["balance"] = float(b)
                        break
                except Exception as e:
                    log(f"[direct] đọc số dư ví lỗi ({type(e).__name__})")
        return None if bal["avail"] is None else bal["avail"] - next_fee()

    def next_fee() -> Decimal:
        """Phí của phiên KẾ TIẾP khi lượt đã mở phiên (hold_back() chỉ giữ phí phiên đầu). Phải trừ TRƯỚC khi mở: 24/12 chỉ trừ
        sau khi mở nên phiên thứ 2, thứ 3 đưa ví xuống dưới mức chừa."""
        return cfg.get("fee_session", Decimal(0)) if bal.get("started") and not cfg.get("escrow_all") else Decimal(0)

    split_base = []                  # số dư khả dụng lúc định cỡ phiên ĐẦU của lượt (chia đều cho các phiên)

    def low_reason(need):
        return (f"số dư khả dụng {_flop_str(max(Decimal(0), avail()))} FLOP (đã chừa {_flop_str(hold_back() + next_fee())} "
                f"phí) < {_flop_str(Decimal(str(need)))} FLOP cần cho một phiên")

    offer_cache = {}
    mail_down = {}                   # mailbox đang lỗi (read_mailbox), dùng chung mọi miner trong lượt
    asked = {}                       # miner -> offer miner vừa tự ký (POST /session/offer), phục vụ lại qua OfferRelay
    relay = None
    more_relays = []                 # indexer riêng của các phiên thứ hai trên cùng miner
    rpc_checked = rpc_ready_fn is None
    rpc_moves = 0                    # số lần đổi RPC vì CLI không kết nối được

    def repick_rpc(avoid=False) -> str:
        try:
            return (rpc_pick_fn(avoid) or "") if rpc_pick_fn is not None else ""
        except Exception as e:
            log(f"[direct] chọn lại RPC lỗi ({type(e).__name__}) — giữ RPC đang dùng")
            return ""

    def _mt_offers(m):
        """Các offer sẽ đưa cho SDK của phiên nhiều lượt: offer miner vừa ký, không có thì offer mailbox."""
        mail = offer_cache.get(_mkey(m["miner"])) or ("", [])
        return asked.get(_mkey(m["miner"])) or (mail[1] if mail[0] == "ok" else [])

    def _group_sec(m) -> int:
        """Thời hạn phiên riêng của miner thuộc nhóm nhiều lượt; 0 = không thuộc nhóm / không đặt."""
        return long_group_sec() if long_group_sec() and prefer_tier(m["miner"], [long_miners()]) == 0 else 0

    def _long_session_sec(m):
        """Thời hạn của phiên dài: LONG_SESSION_SEC (miner nhóm nhiều lượt: FLOP_DIRECT_LONG_GROUP_SEC), thu lại theo giờ còn lại của lượt chạy; không ngắn hơn phiên thường."""
        base_s = mt_session_timeout(rpc_timeout_ms() // 1000)
        if deadline is None or deadline == float("inf"):
            return max(base_s, _group_sec(m) or LONG_SESSION_SEC)
        # chừa đúng phần các chốt phía sau còn cần (nạp keystore, chờ RPC, 30 s) và 60 s cho các bước ở giữa
        left_s = int(deadline - clock()) - IMPORT_RESERVE_SEC - 30 - rpc_lag_wait_sec() - 60
        return max(base_s, min(_group_sec(m) or LONG_SESSION_SEC, left_s))
    stale_opens = 0                                      # số lần trong lượt SDK không ký mở kênh vì RPC trễ
    work, password, ks = None, None, None
    last = ("idle", "")                                               # (kết quả, lý do) của lần thử cuối
    start = int(g.get("miner_idx") or 0)
    tried = 0
    # Chưa tới hạn mức (nhịp rải đều / trần ngày) thì không phiên nào mở được: dừng NGAY, trước khi đọc explorer chấm sức
    # khoẻ từng miner. Trước đây lượt "paced" (phần lớn các lượt) vẫn đọc kênh của mọi miner (7 miner x tới 3 lần thử khi
    # explorer 503) chỉ để rồi dừng ở chốt hạn mức. Ngưỡng khớp đúng chốt trong vòng lặp: escrow cố định (đường force có
    # FLOP_DIRECT_MAX_FLOP) cần đủ cả phiên; escrow theo offer cần ít nhất `chunk` khi đang rải đều.
    if cfg["per_day"] > 0:
        fixed = cfg.get("max_flop") is not None and cfg.get("via") != "offer"
        need = float(cfg["max_flop"]) if fixed else (chunk if paced else 0.0)
        room = float(limit) - float(ds["escrow"])
        if room <= 0 or room + 1e-9 < need:
            return done(cap_kind, reason=cap_reason())
    if long_first_sec() and long_miners():
        long_hold["ids"] = {_mkey(m["miner"]) for m in miners if prefer_tier(m["miner"], [long_miners()]) == 0}
        grp = [mstate(m) for m in miners if _mkey(m["miner"]) in long_hold["ids"]]
        # "Đủ tiền" = đủ cho mọi miner của nhóm trong trần cọc. Lấy mức rẻ nhất từng thấy thì một miner từng đòi 0,2 làm ví nghèo bị
        # coi là đủ tiền, và lúc faucet trả giờ chờ không tính lại.
        need = max(Decimal(str(cfg.get("max_flop") or cfg.get("escrow_cap") or 0)), turns_deposit(g))
        lw = g.get("long_wait") if isinstance(g.get("long_wait"), dict) else {}
        since, rich, av = min(now, int(lw.get("since") or now)), lw.get("rich"), avail()
        if av is not None:
            if av >= need and rich is False:
                since = now                                  # vừa đủ tiền trở lại (faucet trả): giờ chờ tính từ lúc này
            rich = bool(av >= need)
        if long_group_only():
            since = now                                      # bật lại miner nhóm khác thì vẫn chờ nhóm đủ giờ từ đầu
        g["long_wait"] = {"since": since, "rich": rich}
        long_hold["on"] = long_only()
        if long_hold["on"]:
            for x in grp:                                    # bận / tạm dừng / chưa sẵn sàng ở lượt trước: hỏi lại ngay lượt này
                if x.get("wait_why") in (BUSY_WHY, PAUSED_WHY, FEE_WHY, "not ready", "không đọc được session-offers", "chỉ còn ít chỗ"):
                    x.pop("wait_until", None)
                    x.pop("wait_why", None)
        if grp:
            log(f"[direct] nhóm nhiều lượt ({len(grp)} miner) được ưu tiên: " + (
                long_until() if long_hold["on"]
                else f"đã chờ đủ {long_first_sec() // 60} phút — dùng cả miner nhóm khác"))
    # Không biết số dư thì không giữ được mức chừa của ví (27/12: RPC và explorer cùng lỗi -> trước đây vẫn mở phiên, không kiểm).
    if escrow_by_offer() and cfg["fee_reserve"] > 0 and balance_fn is not None and avail() is None:
        return done("balance_unread", reason=f"không đọc được số dư ví sau {BALANCE_READS} lần — lượt này không mở phiên")
    # Ví không đủ cho cả mức cọc thấp nhất từng biết: dừng ngay, khỏi dò miner / canh chỗ ~10 phút (24/12: 0.48 FLOP dùng
    # được, miner đòi từ 0.5). Quá OVER_CAP_SEC không ai ký offer nào thì vẫn dò lại một lượt, phòng miner hạ giá.
    if escrow_by_offer():
        mins = [mstate(m)["offer_min"] for m in miners if offer_min_known(mstate(m), now)]     # chỉ giá trong 24 giờ
        if any(now - int(om[1] or 0) <= OVER_CAP_SEC for om in mins):
            low = max(min(Decimal(str(om[0])) for om in mins), turns_deposit(g, None, max(mt_turns(), min_session_turns())))
            if avail() is not None and avail() < low:
                return done("low_balance", reason=low_reason(low))
    own_on = own_select_on()
    own_total = sum(len(own_opens(v, now)) for v in ms.values()) if own_on else 0
    if own_on and own_day_channels() and own_total >= own_day_channels():
        return done("daily_cap", reason=(f"đã mở {own_total} kênh trong 24 giờ qua, tối đa {own_day_channels()} "
                                         "(FLOP_DIRECT_MAX_CHANNELS_PER_DAY) — mở ít mà chắc"))

    # Thứ tự thử: xoay vòng như cũ, rồi xếp ỔN ĐỊNH theo sức khoẻ — đang trả > chưa rõ/mới > ngừng trả; trong nhóm "đang
    # trả", miner có kênh PAID GẦN NHẤT đứng trước. Xếp theo SỐ kênh PAID trong 3 giờ (trước đây) để miner chạy nhiều mà
    # vừa hỏng đứng đầu suốt 3 giờ (27/11: 5FJ34C7r 21 PAID, chết từ 17:30Z, vẫn được thử trước 5FZAzdnV đang trả đều);
    # thất bại force-open của chính ví không hiện trên explorer nên luật "đang hỏng" không bắt được trường hợp này.
    # Chỉ đọc explorer khi còn ít nhất 2 miner (một miner thì thứ tự không đổi; bỏ qua do "stale" vẫn xét trong blocked).
    rr = [miners[(start + j) % len(miners)] for j in range(len(miners))]

    no_route = set()                      # miner trả 404 khi xin offer trong lượt này: xem chỗ trống thẳng trên chain
    by_ep = {str(x["endpoint"]).rstrip("/"): x for x in rr if x.get("endpoint")}

    def chain_row(x):
        """chain_offer của miner khi được phép mở thẳng, không thì None."""
        if (chain_reserved_fn is None or cfg["via"] != "offer" or cfg.get("max_flop") is None or cfg.get("escrow_all")):
            return None
        return chain_offer(x, mstate(x), now, cfg["max_flop"])

    said = {}                             # miner nhóm tăng tốc vừa báo hết chỗ (0) / không trả lời (giờ được hỏi lại)

    def in_boost(x) -> bool:
        return boost_on() and prefer_tier(x["miner"], [long_miners()]) == 0

    def standby_losses() -> int:
        sl = g.get("standby_loss")
        return int(sl[1]) if isinstance(sl, list) and len(sl) == 2 and sl[0] == day else 0

    def standby_room(x, need: int) -> int:
        """Số giây được chờ sẵn ở miner này (0 = không chuẩn bị sẵn): còn đủ giờ canh, và đủ `need` giây cho phiên sau khi có chỗ."""
        if not in_boost(x) or prefer_tier(x["miner"], [standby_miners()]) != 0 or not multiturn_on() or flights or bare_left() <= 0 \
                or standby_losses() >= STANDBY_MAX_LOSS:
            return 0
        left = min(STANDBY_SEC, slot_watch_sec() - watch["spent"])
        if deadline is not None:
            left = min(left, deadline - clock() - need)
        return int(left) if left >= STANDBY_MIN_SEC else 0

    def chain_room(x) -> bool:
        return chain_reserved_fn(x["miner"]) + channel_share(mstate(x), now) <= int(mstate(x).get("cap") or 0)

    def or_chain(ask):
        """`ask(endpoint)`, riêng miner không có đường xin offer thì trả lời bằng chỗ trống đọc trên chain. 01/01: 5EyqNiBM trả 404 nên
        bị nghỉ 6 giờ, trong khi ví khác mở thẳng ở đó 77 kênh mỗi giờ.
        Nhóm tăng tốc: miner báo HẾT CHỖ cũng xem chain (02/01, chủ ví duyệt: 72/90 phiên từ 10 FLOP của nhóm mở thẳng, 70 được trả). Miner báo tạm
        dừng thì không: 125/127 kênh mở ở ba miner đó trong 75 phút vẫn còn khoá."""
        def f(ep):
            e = str(ep).rstrip("/")
            x = by_ep.get(e)
            row = chain_row(x) if x is not None else None
            if row is None:
                return ask(ep)
            k = _mkey(x["miner"])
            if k not in no_route:
                boost = in_boost(x)

                def peek():
                    try:
                        return chain_room(x)
                    except Exception:
                        return None                    # đọc chain lỗi: giữ câu trả lời của miner, vòng sau xem lại
                # Miner vừa báo hết chỗ / không trả lời thì xem chain TRƯỚC: chỗ trống chỉ còn vài giây (02/01 09:58Z).
                if boost and k in said and peek():
                    OFFER_STATUS.pop(e, None)
                    return [row]
                if boost and clock() < said.get(k, 0):
                    OFFER_STATUS[e] = "no free capacity (on-chain)"
                    return []
                try:
                    rows = ask(ep)
                    why = str(OFFER_STATUS.get(e) or "")
                except Exception as err:
                    if not boost:
                        raise
                    rows, why = [], f"lỗi kết nối {type(err).__name__}"
                    OFFER_STATUS[e] = why
                first = k not in said
                said.pop(k, None)
                if rows:
                    return rows
                dead = why.startswith("lỗi kết nối")
                if boost and (dead or offer_refusal_wait(why)[1] == BUSY_WHY):
                    # 02/01 10:27Z: 5G6A3jc7 trả lời chậm 3 lần nên bị thôi canh, trong khi 13 kênh mở ở đó 17 phút sau. Không trả lời thì
                    # canh bằng chain, hỏi lại sau SLOT_WATCH_DEAD_EVERY giây. Trước khi mở vẫn phải qua info-proof (ready_fn, rồi SDK).
                    said[k] = clock() + SLOT_WATCH_DEAD_EVERY if dead else 0
                    room = peek() if first or dead else False
                    if room:
                        OFFER_STATUS.pop(e, None)
                        return [row]
                    if dead and room is False:
                        OFFER_STATUS[e] = "no free capacity (on-chain)"
                    return []
                if not why.startswith("HTTP 404"):
                    return rows
                no_route.add(k)
                log(f"[direct] miner {x['miner'][:8]}… không có đường xin offer — canh chỗ trống thẳng trên chain")
            try:
                room = chain_room(x)
            except Exception as err:
                OFFER_STATUS[e] = f"không đọc được chỗ trống trên chain ({type(err).__name__})"
                return []
            if room:
                OFFER_STATUS.pop(e, None)
                return [row]
            OFFER_STATUS[e] = "no free capacity (on-chain)"
            return []
        return f
    if chain_reserved_fn is not None:
        request_offer_fn = or_chain(request_offer_fn) if request_offer_fn is not None else None
        watch_offer_fn = or_chain(watch_offer_fn) if watch_offer_fn is not None else None
        for x in rr:                      # lượt trước cho nghỉ 6 giờ chỉ vì 404
            if mstate(x).get("wait_why") == NO_ROUTE_WHY and chain_row(x) is not None:
                mstate(x).pop("wait_until", None)
                mstate(x).pop("wait_why", None)
    if len(rr) > 1 and miner_channels_fn is not None and _health_on():
        _rank = {"ok": 0, "unknown": 1, "new": 1, "stale": 2}
        def _tier(st_m):
            # Tỉ lệ PAID đã lưu (đọc lượt này, hoặc lượt trước khi explorer sập, còn trong HEALTH_CACHE_SEC), trộn với
            # kết cục của chính ví (OWN_WEIGHT).
            r = st_m.get("rate")
            try:
                fresh = 0 <= now - int(r[2]) <= HEALTH_CACHE_SEC
            except (TypeError, ValueError, IndexError):
                fresh = False
            net = rate_tier(r) if fresh else 5
            own = rate_tier(own_rate(st_m, now))
            return round((1 - OWN_WEIGHT) * net + OWN_WEIGHT * own, 2)

        _status = {}

        def _bad(m):
            # Trạng thái explorer của miner, MỘT lần mỗi lượt; explorer sập thì không chấm.
            k = _mkey(m["miner"])
            if k not in _status:
                info = None
                if miner_info_fn is not None and not _explorer["down"]:
                    try:
                        info = miner_info_fn(m["miner"])
                    except Exception:
                        info = None
                _status[k] = miner_status_bad(info)
                if _status[k]:
                    log(f"[direct] miner {m['miner'][:8]}… trên explorer: {_status[k]} — xếp cuối")
            return _status[k]

        def _order(m):
            h = health(m)
            st_m = mstate(m)
            if _bad(m):
                return (3, 1, 0, int(st_m.get("last_used") or 0))
            if h[0] == "ok" and h[3] is True and not int(st_m.get("fail_streak") or 0):
                # khoẻ: tỉ lệ PAID cao trước; cùng bậc thì lần lượt, lâu chưa dùng trước
                return (0, 0, -_tier(st_m), int(st_m.get("last_used") or 0))
            if h[0] == "unknown":                                       # explorer sập, không có sức khoẻ đã lưu
                own = own_history_rank(st_m, now)
                if own == 0:                                            # vừa xong với ví: luân phiên như miner khoẻ
                    return (0, 0, -_tier(st_m), int(st_m.get("last_used") or 0))
                return (own, 1, -int(st_m.get("own_ok") or 0), 0)
            return (_rank.get(h[0], 1), 1, -(h[2] or 0), -h[1])
        # Ưu tiên N miner ĐẦU danh sách cấu hình (FLOP_DIRECT_PRIORITY_TOP, mặc định 10 = top 10 theo miner_rank): thử
        # hết nhóm này (trong nhóm vẫn xếp theo sức khoẻ) rồi mới tới phần còn lại. 0 = tắt.
        n_top = priority_top()
        pos = {_mkey(x["miner"]): i for i, x in enumerate(miners)}

        def _high(m):
            # Nhóm "cọc lớn + PAID cao": tỉ lệ PAID (kênh cọc lớn, mọi agent) >= HIGH_PAID_RATE trên >= HEALTH_RATE_MIN
            # kết cục, đọc trong HEALTH_CACHE_SEC.
            r = mstate(m).get("rate")
            try:
                fresh = 0 <= now - int(r[2]) <= HEALTH_CACHE_SEC
                return fresh and int(r[1]) >= HEALTH_RATE_MIN and int(r[0]) >= HIGH_PAID_RATE * int(r[1])
            except (TypeError, ValueError, IndexError):
                return False

        tiers = prefer_tiers()

        def _group(m):
            if _bad(m):
                return 2
            ti = prefer_tier(m["miner"], tiers)
            if ti >= 0:
                return -100 + ti                            # FLOP_DIRECT_PREFER_MINERS: thử trước mọi nhóm khác, theo bậc
            o = _order(m)                                   # đọc sức khoẻ + tỉ lệ PAID của miner trước khi xét nhóm
            hi = tuple(o[:2]) == (0, 0) and not int(mstate(m).get("fail_streak") or 0) and _high(m)
            top = bool(n_top) and pos.get(_mkey(m["miner"]), n_top) < n_top
            return 0 if hi else (1 if top else 2)
        rr.sort(key=lambda m: (_group(m), _order(m)))
    elif prefer_miners():
        tiers = prefer_tiers()
        rr.sort(key=lambda m: (lambda t: t if t >= 0 else len(tiers))(prefer_tier(m["miner"], tiers)))
    elif priority_top():
        n_top = priority_top()
        pos = {_mkey(x["miner"]): i for i, x in enumerate(miners)}
        rr.sort(key=lambda m: 0 if pos.get(_mkey(m["miner"]), n_top) < n_top else 1)      # giữ vòng xoay trong mỗi nhóm
    if quality_gate_on() and miner_channels_fn is not None and len(rr) > 1:
        # Cổng chất lượng: miner qua cổng trước, xếp theo tỉ lệ PAID toàn mạng (50 kênh hoàn tất gần nhất) giảm dần;
        # cùng tỉ lệ thì giữ thứ tự cũ (nhóm ưu tiên, sức khoẻ, vòng xoay) vì sort ổn định.
        def _gate_key(m):
            gw, p, n = gate(m)
            return (1 if gw else 0, -round(p / n, 3) if n else 0)
        rr.sort(key=_gate_key)
        ok_g = [m for m in rr if not gate(m)[0]]
        log(f"[direct] cổng chất lượng: {len(ok_g)}/{len(rr)} miner đạt"
            + (": " + ", ".join(f"{m['miner'][:8]}… {gate(m)[1]}/{gate(m)[2]}" for m in ok_g[:8]) if ok_g else ""))
    def tick():
        """`tick_fn` (vd. xin faucet theo nhịp, chạy nền) ở mọi chỗ lượt mất thời gian (xếp hạng, dò
        miner, canh chỗ, chờ phiên), để lượt dài không làm lỡ nhịp của nó."""
        if tick_fn is not None:
            try:
                tick_fn()
            except Exception as e:
                log(f"[direct] giữa lượt: tick lỗi ({type(e).__name__})")

    if stable_select_on() and len(rr) > 1:
        import miner_stability
        # 22/12: "cũ nhất trước" trên cả 228 miner, 8-24 miner mỗi lượt, mỗi giờ một lượt -> bậc đầu phần lớn mang số liệu cũ
        # (agent thấy 4/33 miner đạt nấc, số liệu tươi cùng lúc là 12/33). Bậc đầu làm mới trước, phần còn lại như cũ.
        pt = first_tiers()
        in_first = {_mkey(m["miner"]) for m in rr if prefer_tier(m["miner"], pt) >= 0}
        weak = {_mkey(m["miner"]) for m in rr if few_turns_block(mstate(m), now)}   # blocked() loại sẵn: đọc sau cùng
        in_first -= weak
        stale = sorted((m for m in rr if _stab_stale(m)),
                       key=lambda m: (_mkey(m["miner"]) in weak, _mkey(m["miner"]) not in in_first,
                                      # nhóm đang được mở phiên trước hết: explorer hỏng giữa chừng thì nhóm này đã có số liệu mới (01/01)
                                      prefer_tier(m["miner"], [long_miners()]) != 0, int((mstate(m).get("stab") or {}).get("at") or 0)))
        n_first = min(STAB_REFRESH_PREFER, sum(1 for m in stale if _mkey(m["miner"]) in in_first))
        fresh_n, errs, err_last = 0, 0, ""
        if miner_history_fn is not None:
            cold = sum(1 for m in stale if _stab_net(m) is None or "r50" not in _stab_net(m))
            for m in stale[:max(n_first + STAB_REFRESH_MAX, min(cold, STAB_REFRESH_COLD))]:
                if _explorer["down"] or (deadline is not None and clock() + 120 > deadline):
                    break
                tick()
                try:
                    _stab_read(m)
                except Exception as e:
                    # Lỗi của MỘT miner (dry run 18/12: 6/65 miner explorer trả lỗi) không dừng cả lượt làm mới;
                    # 3 lỗi liền nhau mới coi explorer sập.
                    errs += 1
                    err_last = type(e).__name__
                    if errs >= 3:
                        _explorer["down"] = True
                        break
                    continue
                errs = 0
                fresh_n += 1
        # Xếp: không bị loại -> nấc cao (A > B > C) -> ví vừa được trả với miner -> điểm. Miner không đạt nấc nào (kể cả
        # chưa có số liệu mạng) không được mở (blocked "no_tier").
        _stab_sort()
        names = [t[0] for t in miner_stability.TIERS] + ([miner_stability.FLOOR_TIER] if long_min_paid() else [])
        top = [m for m in rr if not _stab_score(m)["excl"] and _stab_score(m).get("tier") is not None]
        n_ex = sum(1 for m in rr if _stab_score(m)["excl"])
        cnt = {nm: sum(1 for m in top if _stab_score(m)["tier"] == i) for i, nm in enumerate(names)}
        op_, on_ = 0, 0
        for m in rr:
            a, b = miner_stability.own_counts(mstate(m), now)
            op_, on_ = op_ + a, on_ + b
        pf = first_tiers()
        for gi, grp_m in enumerate(pf):
            in_g = [m for m in top if prefer_tier(m["miner"], pf) == gi]
            def _cf(m):
                om, osrc = deposit_est(mstate(m), _stab_net(m))
                t, src = turn_sec_est(mstate(m), _stab_net(m), now)
                return (f"{m['miner'][:8]}… cọc {'?' if om is None else ('~' if osrc == 'ước' else '') + f'{om:g}'}, "
                        + ("tốc độ ?" if t is None else f"{'~' if src == 'ước' else ''}{t:.0f}s/lượt")
                        + (f", {sh} Gn/block mỗi kênh" if (sh := channel_share(mstate(m), now)) else ""))
            log(f"[direct] nhóm {'nhiều lượt' if long_miners() and gi == 0 else 'ưu tiên'}: {len(in_g)}/{len(grp_m)} miner đạt nấc, thử trước"
                + (" (cọc thấp + nhanh trước; cọc bằng nhau thì kênh đóng sớm trước): " + "; ".join(_cf(m) for m in in_g[:8]) if in_g else ""))
        log(f"[direct] xếp hạng ổn định ({fresh_n} miner vừa cập nhật, {len(stale) - fresh_n} chờ cập nhật"
            + (f", explorer lỗi {err_last}" if err_last else "") + f"; ví 24h: {op_}/{on_} kênh được trả"
            + "; nấc " + " ".join(f"{k}={v}" for k, v in cnt.items())
            + f", không đạt nấc {len(rr) - len(top) - n_ex}, tạm loại {n_ex}): "
            + (", ".join(f"{m['miner'][:8]}… {names[_stab_score(m)['tier']]} {_stab_score(m)['score']:.2f}"
                         + (" (ví vừa được trả)" if _stab_score(m).get("own_paid") else "")
                         + (f" [{_stab_score(m)['tier_why']}]" if i < 5 else "")
                         for i, m in enumerate(top[:10])) or "không miner nào đạt nấc"))
    elif own_on and len(rr) > 1:
        # Xếp CUỐI theo kết quả của chính ví (sort ổn định: cùng khoá giữ thứ tự nhóm ưu tiên / vòng xoay ở trên).
        focus = list(focus) if focus else focus_miners()

        def _own_key(m):
            k = own_select_key(mstate(m), now, own_total)
            # Nhóm tập trung (FLOP_DIRECT_FOCUS_MINERS) đi trước mọi miner khác khi vừa trả / chưa thử với ví.
            idx = next((i for i, x in enumerate(focus) if m["miner"].startswith(x)), None)
            f = 0 if (idx is not None and k[0] in (0, 1)) else 1
            # Trong nhóm: miner đòi cọc cao (offer gần đây) trước, rồi theo thứ tự liệt kê.
            hi = -offer_min_known(mstate(m), now) if (f == 0 and focus_high_escrow()) else 0
            slow = 1 if slow_why(mstate(m), now) else 0          # miner chậm / hay quá hạn: sau các miner khác cùng nhóm
            return (f, slow, hi, k[0], idx if f == 0 else 0) + k[1:]
        rr.sort(key=_own_key)
        tags = {0: "vừa trả", 1: "chưa thử", 2: "từng hỏng", 3: "đủ phần"}
        log(f"[direct] chọn theo kết quả của ví ({own_total} kênh/24h): "
            + ", ".join(f"{m['miner'][:8]}… "
                        + ("tạm bỏ" if own_cooldown(mstate(m), now)
                           else tags[own_select_key(mstate(m), now, own_total)[0]]
                           + (lambda r: f" {r[0]}/{r[1]}" if r[1] else "")(own_rate(mstate(m), now))
                           + (lambda w: f" chậm ({w})" if w else "")(slow_why(mstate(m), now)))
                        for m in rr[:10]))
    dirty = False                                                     # có kết quả phiên chưa lưu xuống đĩa

    def save(fn=None):
        """Đẩy trạng thái hiện tại cho caller lưu (checkpoint). Lỗi lưu không được làm hỏng lượt."""
        g["miners"] = ms
        state[KEY] = g
        fn = fn or checkpoint
        if fn is None:
            return
        try:
            fn()
        except Exception as e:
            log(f"[direct] ⚠️ không lưu được mốc phiên ({type(e).__name__}: {str(e)[:80]})")

    def release_fee():
        """Phiên bị từ chối TRƯỚC KHI KÝ không tốn phí mở kênh: trả lại phần phí đã giữ thêm cho nó. Phí của phiên đầu nằm
        trong hold_back(), để dành cho phiên thay thế."""
        n = int(bal.get("started") or 0)
        if bal["avail"] is None or n < 1:
            return
        if n > 1:
            bal["avail"] += cfg.get("fee_session", Decimal(0))
        bal["started"] = n - 1

    def handle(c):
        """Xử lý kết quả MỘT phiên (CLI đã thoát). Trả "break" (dừng mở phiên mới trong lượt) | "continue"."""
        nonlocal last, ds, dirty, rpc_checked, stale_opens, rpc_moves
        m, st, pre_nonce, max_flop = c["m"], c["st"], c["pre_nonce"], c["max_flop"]
        orphan_kw, sess_timeout, plan, tokens = c["orphan_kw"], c["sess_timeout"], c["plan"], c["tokens"]
        cmd, per_session = c["cmd"], c["per_session"]
        rc, so, se = c["res"]
        dirty = True
        if c.get("standby") and c["signed"].get("signed"):
            r0 = (last_json(so) or {}) if rc == 0 else {}
            if not r0.get("channel") or (not r0.get("turns") and (r0.get("states") or [""])[0] == "opening"):
                g["standby_loss"] = [day, standby_losses() + 1]
                log(f"[direct] chuẩn bị sẵn: đã ký mà không mở được phiên (có thể mất phí), lần {standby_losses()}/{STANDBY_MAX_LOSS} hôm nay"
                    + (" — thôi chuẩn bị sẵn tới hết ngày UTC" if standby_losses() >= STANDBY_MAX_LOSS else ""))
        # Đề đã gửi tới miner (kể cả khi kết quả không rõ / kênh lỗi): xoay sang đề khác. Trước đây chỉ xoay khi
        # thành công -> phiên sau gửi LẠI cùng đề, prompt_hash trùng trên chain (tín hiệu lặp việc).
        if not c.get("prompt_done"):
            g["prompt_idx"] = int(g.get("prompt_idx") or 0) + 1
        if rc is None:
            log(f"[direct] phiên với miner {m['miner'][:8]}… quá {sess_timeout}s, bị ngắt — không rõ kết quả"
                + (f" | CLI in cuối: {_tail(se) or _tail(so)}" if (se or so) else " | CLI không in gì"))
            st["unknown_until"] = now + UNKNOWN_HOLD_SEC
            _note_unknown(st, now, pre_nonce, max_flop, day)
            _mark_orphan(g, now, network, max_flop, **orphan_kw)
            alert(f"⚠️ FLOP direct: phiên với miner {m['miner'][:8]}… quá {sess_timeout}s và bị ngắt — có thể đã mở "
                  f"kênh mà không biết id. Ngừng miner này {UNKNOWN_HOLD_SEC // 3600}h; kiểm ví {addr[:8]}… trên "
                  "explorer/RPC.")
            last = ("unknown_outcome", "CLI quá giờ, không rõ kết quả")
            breaker_fail(g, m["miner"], "CLI quá giờ, không rõ kết quả", now)
            if breaker_check(g, now, alert, log):
                last = ("fail_breaker", "CLI quá giờ, không rõ kết quả")
                return "break"
            return "continue"                               # quá giờ thường do RIÊNG miner đó (không xác nhận): miner khác vẫn thử
        if rc == 0:
            res = last_json(so) or {}
            ch = str(res.get("channel") or "")
            if not _CHANNEL_RE.match(ch):
                st["unknown_until"] = now + UNKNOWN_HOLD_SEC
                _note_unknown(st, now, pre_nonce, max_flop, day)
                _mark_orphan(g, now, network, max_flop, **orphan_kw)
                alert(f"⚠️ FLOP direct: CLI báo thành công nhưng không trả id kênh hợp lệ (miner {m['miner'][:8]}…) — "
                      "ngừng miner này, kiểm tay.")
                last = ("unknown_outcome", "thành công nhưng thiếu id kênh")
                return "break"
            rec = {"channel": ch, "ts": now, "network": network, "miner": m["miner"], "model": m["model"],
                   "settle_tx": str(res.get("settle_tx") or "")[:80], "max_flop": max_flop}
            if res.get("cooperative") is False and not res.get("multiturn"):
                rec["force"] = True              # chờ cửa sổ tranh chấp rồi tự finalize
            if plan:
                rec.update(model_hash=plan["model_hash"], ptok=plan["ptok"], gn_est=plan["gn_est"])
            try:
                rec["completion_tokens"] = int(str(res.get("completion_tokens")))
            except (TypeError, ValueError):
                pass
            terr = str(res.get("turn_error") or "")
            if res.get("multiturn") and not res.get("turns") and "finalized head is" in terr:
                # SDK từ chối gửi lượt vì RPC của MÌNH trễ (finalized head cũ hơn giới hạn): không phải lỗi miner.
                rec["no_blame"] = True
                g.update(wait_until=now + RPC_BACKOFF_SEC, wait_why="rpc finalized head stale")
                log(f"[direct] RPC trễ (finalized head quá cũ) — lượt 1 với miner {m['miner'][:8]}… không gửi được; "
                    f"không tính lỗi cho miner, nghỉ chung {RPC_BACKOFF_SEC // 60} phút")
            if res.get("own_side"):
                rec["no_blame"] = True
                st.update(wait_until=now + OWN_ORPHAN_WAIT_SEC, wait_why="own side: channel not settled")
                log(f"[direct] kênh với miner {m['miner'][:8]}… bỏ dở do phía mình ({res['own_side']}) — không tính lỗi cho miner")
            # Giao dịch mở gửi rồi mà không thấy vào block (24/12: 14 phiên khi chain nghẽn). Trước đây ghi "xong", tính là miner
            # nuốt cọc và giữ một chỗ chờ tới 48 giờ. Đánh dấu lỗi: chain không có kênh sau RECOVER_AFTER_SEC thì bỏ theo dõi.
            unconfirmed = bool(res.get("multiturn") and not res.get("turns") and (res.get("states") or [""])[0] == "opening")
            if unconfirmed:
                rec.update(no_blame=True, error=OPEN_UNCONFIRMED_ERR)
            # Escrow đã trả (settle hợp tác trả CẢ escrow) mà không có câu trả lời: 0 token, hoặc CLI có trường
            # `reply` mà rỗng. Đếm liên tiếp theo miner; tới EMPTY_STREAK_MAX thì ngừng miner đó EMPTY_HOLD_SEC.
            if rec.get("no_blame"):
                pass
            elif rec.get("completion_tokens") == 0 or ("reply" in res and not str(res.get("reply") or "").strip()):
                rec["empty"] = True
                st["empty_streak"] = int(st.get("empty_streak") or 0) + 1
                out["empty_sessions"] = int(out.get("empty_sessions") or 0) + 1
                log(f"[direct] ⚠️ phiên với miner {m['miner'][:8]}… trả escrow {max_flop} FLOP mà KHÔNG có câu trả lời "
                    f"({st['empty_streak']} lần liền)")
                if st["empty_streak"] >= EMPTY_STREAK_MAX:
                    st.update(wait_until=now + EMPTY_HOLD_SEC, wait_why="empty answers")
                    alert(f"⚠️ FLOP direct: miner {m['miner'][:8]}… nhận escrow {st['empty_streak']} phiên liền mà không trả "
                          f"lời — ngừng mua của miner này {EMPTY_HOLD_SEC // 3600}h.")
                    st["empty_streak"] = 0
            else:
                st.pop("empty_streak", None)
            # Kênh nhiều lượt bị SDK bỏ dở (lượt hỏng / CLI chết): miner không đóng, cọc chỉ về khi VÍ gửi timeout sau
            # hạn kênh ("run with --recover after their window"). Đánh dấu lỗi để bước lấy lại escrow xử lý và để nó
            # không chiếm chỗ FLOP_DIRECT_MAX_PENDING (18/12: 20 kênh LOCKED nhiều giờ, agent ngừng mở phiên).
            states = list(res.get("states") or [])
            if res.get("multiturn"):
                rec["mt"] = True
            fsd = res.get("force_settled") or {}
            if res.get("multiturn") and states and states[0] == "orphaned":
                if fsd.get(ch.lower()):
                    rec.update(force=True, fs_tx=fsd[ch.lower()][:80])   # đã chốt lượt đã xong: chờ tranh chấp rồi finalize
                else:
                    rec["error"] = MT_ORPHAN_ERR
                if not rec.get("no_blame"):
                    # Kênh bỏ dở là lần HỎNG của miner với ví NGAY BÂY GIỜ: tắt lấy lại cọc thì kênh không bao giờ được
                    # hoàn, kết cục "hoàn tiền" (nơi vốn ghi lần hỏng) không đến -> điểm ổn định không thấy lần hỏng.
                    own_note(ms, m["miner"], False, now)
                    rec["own_noted"] = True
            if res.get("multiturn"):
                # Lượt 1 gồm cả mở kênh và chờ block chốt (31/12: phiên một lượt ghi 221 s/lượt làm miner bị loại 3 ngày): không tính vào tốc độ.
                note_turn_speed(st, (res.get("turn_secs") or [])[1:], now,
                                failed=bool(res.get("late_stop")) or bool(res.get("turn_error")) and any(x in str(res.get("turn_error")).lower()
                                                                           for x in SLOW_FAIL_ERRORS))
            g["pending"] = g["pending"] + [rec]
            for j, xc in enumerate(res.get("extra_channels") or []):   # SDK mở thêm kênh khi kênh đầu hết hạn
                if _CHANNEL_RE.match(str(xc)):
                    xr = {"channel": str(xc), "ts": now, "network": network, "miner": m["miner"], "model": m["model"],
                          "max_flop": max_flop}
                    if j + 1 < len(states) and states[j + 1] == "orphaned":
                        if fsd.get(str(xc).lower()):
                            xr.update(force=True, fs_tx=fsd[str(xc).lower()][:80])
                        else:
                            xr["error"] = MT_ORPHAN_ERR
                    g["pending"] = g["pending"] + [xr]
            if res.get("multiturn"):
                te = re.sub(r'\\+"', '"', str(res.get("turn_error") or ""))
                log(f"[direct] kênh nhiều lượt với miner {m['miner'][:8]}…: {res.get('turns')} lượt, "
                    f"{res.get('completion_tokens')} token, trạng thái {','.join(res.get('states') or [])}"
                    + (f" — lượt hỏng: {te[:600]}" if te else ""))
                if res.get("slow_stop"):
                    # Trung bình cả phiên có thể vẫn dưới mức "chậm" (nhiều lượt nhanh, một lượt 218 s) nên phải cho nghỉ riêng. Giờ
                    # THỰC lúc dừng, không phải `now` (giờ bắt đầu lượt).
                    st.update(wait_until=now + max(0, int(clock() - t0)) + SLOW_STOP_REST_SEC, wait_why="slow turns")
                    log(f"[direct] đóng kênh sớm vì miner {m['miner'][:8]}… chậm ({max((res.get('turn_secs') or [])[1:] or [0])} s/lượt lâu nhất) — "
                        f"nghỉ miner này {SLOW_STOP_REST_SEC // 3600}h")
                if res.get("late_stop"):
                    # Đã đóng kênh để trả các lượt xong, nhưng miner quá giờ hai lần liền: vẫn nghỉ miner và cả cụm như khi bỏ kênh.
                    st.update(wait_until=now + max(0, int(clock() - t0)) + SLOW_STOP_REST_SEC, wait_why="slow turns")
                    log(f"[direct] miner {m['miner'][:8]}… quá giờ xử lý nhiều lần — "
                        + (f"đóng kênh trả {res.get('turns')} lượt đã xong, " if res.get("cooperative") else "không đóng được kênh, chờ lấy lại cọc, ") +
                        f"nghỉ miner này {SLOW_STOP_REST_SEC // 3600}h")
                low_te = (te or str(res.get("late_stop") or "")).lower()
                why_op = next((x for x in OP_HOLD_ERRORS if x in low_te), "")
                op = operator_key(m.get("endpoint") or "")
                if why_op and op:
                    oh = dict(g.get("op_hold") or {})
                    oh[op] = {"until": now + OP_HOLD_SEC, "miner": m["miner"], "why": why_op}
                    g["op_hold"] = oh
                    log(f"[direct] tạm bỏ cả cụm miner {op} {OP_HOLD_SEC // 3600}h — nút {m['miner'][:8]}… hỏng "
                        f"lượt {int(res.get('turns') or 0) + 1}: {why_op}")
                elif op and not rec.get("no_blame") and OP_502_RE.search(te):
                    # Giờ THỰC lúc hỏng, không phải `now` (giờ bắt đầu lượt): lượt chạy 15-25 phút sẽ nuốt gần hết 30 phút.
                    n_502 = note_op_502(g, op, m["miner"], now + max(0, int(clock() - t0)))
                    if n_502:
                        log(f"[direct] tạm bỏ cả cụm miner {op} {OP_502_HOLD_SEC // 60} phút — {n_502} nút lỗi 502 trong "
                            f"{OP_502_WINDOW_SEC // 60} phút, mới nhất {m['miner'][:8]}…")
            out["opened"] += 1
            if c.get("bare"):
                bare_done.append(m["miner"])
            if isinstance(g.get("long_wait"), dict):
                g["long_wait"]["since"] = now + int(clock() - t0)      # phiên xong: lần mở kế lại chờ nhóm nhiều lượt từ đầu
            out["sessions"].append({"miner": m["miner"], "channel": ch, "escrow": max_flop, "max_tokens": tokens})
            st["sessions"] = int(st.get("sessions") or 0) + 1
            own_note_open(st, now)
            if unconfirmed:
                log(f"[direct] phiên với miner {m['miner'][:8]}… chưa mở được: giao dịch mở kênh {ch[:12]}… chưa được xác nhận "
                    f"— kiểm trên chain sau {RECOVER_AFTER_SEC // 60} phút, không tính lỗi cho miner")
                last = ("open_unconfirmed", "giao dịch mở kênh chưa được xác nhận")
                return "continue"
            st.pop("fail_streak", None)
            st["own_ok"] = now
            breaker_ok(g)
            log(f"[direct] phiên với miner {m['miner'][:8]}… xong, kênh {ch[:12]}… "
                f"({res.get('completion_tokens') or '?'} token, escrow {max_flop}) — chờ explorer finalized để ghi sổ")
            last = ("opened", "")
            return "continue"
        err = last_json(se) or {}
        msg = str(err.get("message") or se.strip()[-200:] or f"exit {rc}")[:240]
        ch = str(err.get("channel") or "")
        has_ch = bool(_CHANNEL_RE.match(ch))
        low = msg.lower()
        log(f"[direct] phiên với miner {m['miner'][:8]}… thất bại (mã {rc}): {msg[:200]}"
            + (f" — kênh {ch[:12]}…" if has_ch else ""))
        extra = {k: v for k, v in err.items() if k not in ("message", "channel", "diagnostics", "ok")}
        if extra:
            log(f"[direct] chi tiết lỗi CLI: {json.dumps(extra, ensure_ascii=False, default=str)[:400]}")
        tail = [x.strip() for x in str(se or "").splitlines() if x.strip() and not x.strip().startswith("{")
                and "[turn-timeout]" not in x and "[fee-ceiling]" not in x and "[miner-retry]" not in x
                and "[fresh-head]" not in x and "[catalog]" not in x and "[settle-wait]" not in x and "[offer-only]" not in x
                and "[open-era]" not in x]
        if tail:
            log(f"[direct] stderr CLI (cuối): {' | '.join(tail[-4:])[:400]}")
        diag = err.get("diagnostics")
        if isinstance(diag, dict):
            # Giai đoạn lỗi + bước thu hồi (SDK getDirectSessionDiagnostics): chỉ mã/giai đoạn, không chứa bí mật.
            log(f"[direct] chẩn đoán: {json.dumps(diag, ensure_ascii=False)[:400]}")
        else:
            # Không có diagnostics (05/12 v0.1.603: "offer open outcome unknown" mà nonce ví không đổi): in các
            # trường khác của JSON lỗi + đuôi stderr không phải JSON để biết CLI dừng ở bước nào.
            extra = {k: v for k, v in err.items() if k not in ("message", "ok", "channel")}
            if extra:
                log(f"[direct] lỗi CLI (chi tiết): {json.dumps(extra, ensure_ascii=False, default=str)[:500]}")
            tail = [ln for ln in (se or "").splitlines() if ln.strip() and not ln.lstrip().startswith("{")]
            if tail:
                log(f"[direct] stderr CLI: {' | '.join(tail[-6:])[:500]}")
        unsupported = "unknown option" in low or "unknown command" in low      # lỗi cú pháp: CLI chưa làm gì
        runtime_old = "unsupported runtime spec version" in low                # SDK từ chối runtime chain mới
        below_min, min_need = min_escrow_hint(msg)                             # chain nâng escrow tối thiểu
        ambiguous = "outcome unknown" in low or "recovery failed" in low
        # Từ chối RÕ RÀNG trước khi có kênh: JSON ok:false không mơ hồ, lỗi cú pháp, hoặc Docker không khởi động được
        # container. Còn lại (thoát lỗi KHÔNG kèm JSON: container bị giết 137, Node crash...) = KHÔNG RÕ: CLI có thể đã
        # mở kênh trước khi chết. Trước đây nhánh này chỉ nghỉ 1 giờ, kênh (nếu có) không bao giờ được tìm lại.
        refused = not ambiguous and (unsupported or runtime_old or below_min or err.get("ok") is False
                                     or _never_started(cmd, rc))
        if has_ch:
            g["pending"] = g["pending"] + [{"channel": ch, "ts": now, "network": network, "miner": m["miner"],
                                            "model": m["model"], "error": msg[:120], "max_flop": max_flop,
                                            "hold": now}]   # = unknown_since nếu phiên này bị giữ 6 giờ
        elif refused:
            # CLI từ chối RÕ RÀNG trước khi có kênh (vd. ví thiếu FLOP) -> không khoá đồng nào: trả lại phần đã giữ
            # trong trần ngày, kẻo vài lần lỗi "ăn" hết trần dù chưa chi gì. Mơ hồ (quá giờ/không JSON) thì giữ.
            ds = {"day": day, "escrow": round(max(0.0, float(ds["escrow"]) - per_session), 9)}
            g["day"] = ds
            if bal["avail"] is not None:
                bal["avail"] += Decimal(max_flop)
        if runtime_old and not has_ch:
            g.update(wait_until=now + RUNTIME_OLD_BACKOFF_SEC, wait_why="CLI too old for chain runtime")
            img = _env("FLOP_DIRECT_IMAGE") or DEFAULT_IMAGE
            if g.get("runtime_old_alerted") != img:
                g["runtime_old_alerted"] = img
                alert(f"⛔ FLOP direct: CLI/SDK trong image không nhận runtime hiện tại của chain ({msg[:110]}) — "
                      f"không mở được phiên nào; nghỉ chung {RUNTIME_OLD_BACKOFF_SEC // 60} phút/lần, không chặn "
                      "miner. Cần image CLI mới hơn (flop_direct.DEFAULT_IMAGE / FLOP_DIRECT_IMAGE).")
            last = ("cli_outdated", msg)
            return "break"
        if below_min and not has_ch:
            g.update(wait_until=now + MIN_ESCROW_BACKOFF_SEC, wait_why="escrow below network minimum")
            need = f" (tối thiểu ~{min_need.normalize():f} FLOP)" if min_need else ""
            if g.get("min_escrow_alerted") != str(max_flop):
                g["min_escrow_alerted"] = str(max_flop)
                alert(f"⛔ FLOP direct: chain từ chối phiên escrow {max_flop} FLOP — dưới mức tối thiểu của mạng"
                      f"{need}. Không mở được phiên nào (không mất FLOP); nghỉ chung "
                      f"{MIN_ESCROW_BACKOFF_SEC // 60} phút/lần, không chặn miner. Cần nâng FLOP_DIRECT_MAX_FLOP. "
                      f"Lỗi: {msg[:110]}")
            last = ("escrow_below_min", msg)
            return "break"
        if unsupported:
            g.update(wait_until=now + UNSUPPORTED_BACKOFF_SEC, wait_why="CLI unsupported option")
            alert(f"⛔ FLOP direct: CLI không nhận tuỳ chọn ({msg[:120]}) — dừng 24h, kiểm phiên bản image/CLI.")
            last = ("unsupported", msg)
            return "break"
        if ambiguous or not (has_ch or refused):
            st["unknown_until"] = now + UNKNOWN_HOLD_SEC
            st["own_fail"] = now
            _note_unknown(st, now, pre_nonce, max_flop, day)
            if not has_ch:
                _mark_orphan(g, now, network, max_flop, **orphan_kw)
            if ambiguous:
                alert(f"⚠️ FLOP direct (miner {m['miner'][:8]}…): {msg[:160]}" + (f" — kênh {ch[:18]}…" if ch else ""))
            else:
                alert(f"⚠️ FLOP direct: CLI thoát mã {rc} không kèm kết quả rõ ràng (miner {m['miner'][:8]}…: "
                      f"{msg[:120]}) — có thể đã mở kênh. Ngừng miner này {UNKNOWN_HOLD_SEC // 3600}h, tìm kênh của "
                      f"ví {addr[:8]}… trên explorer.")
            last = ("unknown_outcome", msg)
            breaker_fail(g, m["miner"], msg, now)
            breaker_check(g, now, alert, log)
            return "break"                                  # "outcome unknown" thường do RPC/chain: miner kế cũng sẽ gặp
        if not has_ch and "fee multiplier" in low and "exceeds ceiling" in low:
            # Phí CHAIN cao (vd. 51x > trần 50x của SDK): không phải lỗi của miner, miner kế cũng bị từ chối y hệt.
            # 12/12 11:25Z: mỗi lần từ chối bị tính là lỗi miner -> cả danh sách miner nghỉ 1 giờ.
            g.update(wait_until=now + FEE_HIGH_BACKOFF_SEC, wait_why="chain fee multiplier above ceiling")
            log(f"[direct] phí chain vượt trần ({msg[:110]}) — nghỉ chung {FEE_HIGH_BACKOFF_SEC // 60} phút, "
                f"không chặn miner {m['miner'][:8]}… (đổi trần: FLOP_DIRECT_MAX_FEE_MULTIPLIER)")
            last = ("fee_high", msg)
            return "break"
        if refused and not has_ch and rpc_moves < 1 and any(x in low for x in _RPC_DOWN_MARKERS) and repick_rpc(True):
            rpc_moves += 1
            warm["ok_at"] = None
            release_fee()
            st.update(wait_until=now + 180, wait_why=BUSY_WHY)      # miner không lỗi: để vòng canh hỏi lại ngay trong lượt
            last = ("rpc_down", msg)
            log(f"[direct] CLI không kết nối được RPC khi mở phiên với miner {m['miner'][:8]}… — chưa ký gì, không mất phí; "
                "đã đổi RPC, thử tiếp trong lượt này")
            return "continue"
        if refused and not has_ch and any(x in low for x in _RPC_DOWN_MARKERS):
            g.update(wait_until=now + RPC_BACKOFF_SEC, wait_why="rpc unreachable")
            log(f"[direct] RPC chain không tới được — nghỉ chung {RPC_BACKOFF_SEC // 60} phút, không chặn miner "
                f"{m['miner'][:8]}…")
            last = ("rpc_down", msg)
            return "break"                                  # miner kế cũng dùng cùng RPC: thử lại cả lượt sau
        if refused and not has_ch and any(x in low for x in _CATALOG_DOWN):
            g.update(wait_until=now + CATALOG_BACKOFF_SEC, wait_why="gateway catalog unavailable")
            log(f"[direct] danh mục model của gateway hỏng ({msg[:110]}) — chưa mở kênh, không mất cọc, không phạt miner "
                f"{m['miner'][:8]}…; nghỉ chung {CATALOG_BACKOFF_SEC // 60} phút")
            last = ("catalog_down", msg)
            return "break"                                  # miner kế cũng đọc cùng danh mục
        if not has_ch and any(x in low for x in _AGENT_REQ_REFUSED):
            # Proxy cục bộ của `flop launch` từ chối YÊU CẦU của agent (vd. xin quá số token model cho phép) trước khi
            # có kênh: lỗi cấu hình của mình, không phải miner — không phạt miner, nghỉ chung một lúc.
            g.update(wait_until=now + AGENT_REQ_BACKOFF_SEC, wait_why="agent request refused by launch proxy")
            log(f"[direct] proxy của CLI từ chối yêu cầu của agent ({msg[:140]}) — lỗi cấu hình phía mình, không chặn "
                f"miner {m['miner'][:8]}…; nghỉ chung {AGENT_REQ_BACKOFF_SEC // 60} phút")
            last = ("agent_config", msg)
            return "break"
        if refused and not has_ch and "finalized head is" in low:
            # RPC của MÌNH trễ (block chốt cũ hơn giới hạn của SDK): chưa ký gì, không phải lỗi miner. Lần đầu trong lượt:
            # kiểm lại RPC trước phiên kế tiếp (thường chỉ trễ thoáng qua). Lần hai: thôi mở thêm, kẻo thử hết mọi miner.
            release_fee()
            stale_opens += 1
            last = ("rpc_down", msg)
            head = (f"[direct] RPC trễ (finalized head quá cũ) — không ký mở kênh với miner {m['miner'][:8]}…; không mất phí, "
                    "không tính lỗi cho miner")
            if stale_opens < 2:
                rpc_checked = rpc_ready_fn is None
                warm["ok_at"] = None
                log(head + ", kiểm lại RPC rồi thử tiếp")
                return "continue"
            g.update(wait_until=now + RPC_BACKOFF_SEC, wait_why="rpc finalized head stale")
            log(head + f"; lần thứ {stale_opens} trong lượt — nghỉ chung {RPC_BACKOFF_SEC // 60} phút")
            return "break"
        if refused and not has_ch and any(x in low for x in CHAIN_FULL_ERRORS):
            # Coi miner là kín chỗ trên chain cho tới lần đọc công suất kế tiếp (chain_cap_block) để không thử lại ngay:
            # miner vẫn ký offer khi đã kín, offer không giữ chỗ.
            cap = st.get("ccap")
            cap = list(cap) if isinstance(cap, list) and len(cap) >= 5 else [0, 1, 0, 0.0, 0, 0]
            cap[0], cap[1], cap[2], cap[3] = int(now), 1, 0, 0.0
            if _mkey(m["miner"]) not in no_route and not c.get("bare"):    # xem chỗ trên chain thì không có cảnh ký mãi mà chain vẫn kín
                long_hold["refused"].add(_mkey(m["miner"]))
            if c.get("bare") and in_boost(m) and long_only():
                # 02/01 12:16Z, 12:40Z: 5G6A3jc7 hụt chỗ một lần là bị nghỉ 180 s, mà `now` đứng yên cả lượt nên hết lượt không được canh nữa.
                # Chỉ ghi "kín chỗ trên chain": full_long() canh tiếp ngay.
                st["ccap"] = cap
                st.pop("wait_until", None)
                st.pop("wait_why", None)
            else:
                st.update(ccap=cap, wait_until=now + 180, wait_why=BUSY_WHY)
            watch["fit"].pop(_mkey(m["miner"]), None)
            if "minercapacityfullyreserved" in low:
                paid = "giao dịch mở hỏng trên chain, mất phí"
            else:
                paid = "chưa ký, không mất phí"
                release_fee()
            if "standby is over" in low:
                log(f"[direct] miner {m['miner'][:8]}… không có chỗ sau {c['standby']} giây chờ sẵn ({paid}) — hỏi lại các miner khác")
            else:
                log(f"[direct] bỏ qua miner {m['miner'][:8]}… — vừa kín chỗ trên chain ({paid}); thử miner kế tiếp")
            last = ("error", msg)
            return "continue"
        soft = next((x for x in PRE_OPEN_SOFT if x[0] in low), None) if (refused and not has_ch) else None
        if soft:
            st.update(wait_until=now + soft[1], wait_why=soft[0][:60])
            if soft[0] not in ("offernonceused", "computechannel.offerexpired"):     # giao dịch đã lên chain: phí đã mất
                release_fee()
            again_in = f"kiểm lại miner này sau {soft[1] // 60} phút"
            if soft[0] == TX_EXPIRED and slot_watch_sec():
                st["wait_why"] = BUSY_WHY                       # chain nghẽn, miner không lỗi: vòng canh hỏi lại ngay trong lượt
                again_in = "hỏi lại miner này trong lượt"
            log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {soft[2]} (chưa mở kênh, không mất cọc); thử miner kế tiếp, {again_in}")
            last = ("error", msg)
            return "continue"
        streak = int(st.get("fail_streak") or 0) + 1
        st["fail_streak"] = streak
        st["own_fail"] = now
        wait = min(ERROR_BACKOFF_MAX_SEC, ERROR_BACKOFF_SEC * 2 ** min(streak - 1, 8))
        st.update(wait_until=now + wait, wait_why=str(err.get("code") or "session failed")[:60])
        if streak > 1:
            log(f"[direct] miner {m['miner'][:8]}… lỗi {streak} lần liền — nghỉ {wait // 3600}h")
        last = ("no_offer" if "no live signed offer" in msg.lower() else "error", msg)
        breaker_fail(g, m["miner"], msg, now)
        if breaker_check(g, now, alert, log):
            last = ("fail_breaker", msg)
            return "break"
        return "continue"

    flights = []                                                     # phiên đang chạy song song (FLOP_DIRECT_PARALLEL)

    def drop_attempt(att):
        cur = g.get("attempt")
        if isinstance(cur, list):
            cur = [a for a in cur if a is not att]
            if cur:
                g["attempt"] = cur
            else:
                g.pop("attempt", None)
        else:
            g.pop("attempt", None)

    mid = {"at": None, "t0": clock()}

    def mid_recover():
        """Giữa lượt (đang chờ phiên song song): thử lấy lại escrow các kênh đang theo dõi đã quá hạn."""
        tick()
        if not recover_send_on():
            return        # tắt lấy lại cọc: đọc lại cũng không gửi gì; đầu mỗi lượt vẫn đọc trạng thái các kênh này
        t = clock()
        if mid["at"] is None:
            mid["at"] = t                                             # lần đầu: chờ đủ MID_RECOVER_SEC (cho giao dịch mở xong)
            return
        if t - mid["at"] < MID_RECOVER_SEC:
            return
        mid["at"] = t
        tnow = now + int(t - mid["t0"])
        cand = [p["channel"] for p in sorted(g.get("pending") or [], key=lambda p: int(p.get("rec_at") or 0))   # lâu chưa thử trước
                if p.get("channel") and not p.get("force") and not p.get("rec_tx") and not p.get("chain_final")
                and tnow - int(p.get("ts") or tnow) >= RECOVER_FIRST_SEC
                and tnow - int(p.get("rec_at") or 0) >= MID_RECOVER_SEC
                and int(p.get("rec_tries") or 0) < RECOVER_MAX_TRIES][:8]
        if not cand:
            return
        if rpc_ready_fn is not None:
            try:
                why = rpc_ready_fn()
            except Exception as e:
                why = f"không kiểm được RPC ({type(e).__name__})"
            if why:
                log(f"[direct] giữa lượt: chưa lấy lại escrow {len(cand)} kênh — RPC chưa sẵn sàng để ký ({why})")
                return
        log(f"[direct] giữa lượt: thử lấy lại escrow {len(cand)} kênh quá hạn trong lúc chờ phiên song song")
        results = recover_channels(cand, wkey=wkey, addr=addr, network=network, runner=runner, log=log)
        if results:
            _apply_pending_recover(g, ms, results, tnow, log, alert)
            save()

    def drain() -> bool:
        """Chờ mọi phiên song song xong rồi xử lý kết quả theo thứ tự mở. True = có phiên báo dừng mở thêm.
        Trong lúc chờ, cứ MID_RECOVER_SEC lại thử lấy lại escrow các kênh treo khác đã quá hạn."""
        stop = False
        for fl in list(flights):
            while True:
                fl.join(MID_RECOVER_POLL_SEC)
                if not fl.is_alive():
                    break
                try:
                    mid_recover()
                except Exception as e:                                # không để bước phụ làm hỏng phiên đang chạy
                    log(f"[direct] giữa lượt: lấy lại escrow lỗi ({type(e).__name__}: {str(e)[:160]})")
            if fl.error is not None:
                flights.clear()
                raise fl.error
            fl.ctx["res"] = fl.res
            drop_attempt(fl.att)
            stop = handle(fl.ctx) == "break" or stop
        flights.clear()
        return stop

    def drain_any() -> bool:
        """Chờ tới khi MỘT phiên song song xong, xử lý nó và trả chỗ. Phiên hỏng sớm -> vòng lặp mở ngay phiên thay thế
        với miner khác (nếu lượt còn đủ thời gian), thay vì để phần số dư đó nằm yên tới khi phiên kia xong (~47 phút;
        12/12 18:05Z: m7 hỏng ngay, 61.7 FLOP chờ tới hết lượt). True = có phiên báo dừng mở thêm."""
        while True:
            done_fl = next((f for f in flights if not f.is_alive()), None)
            if done_fl is not None:
                break
            flights[0].join(MID_RECOVER_POLL_SEC)
            if all(f.is_alive() for f in flights):
                try:
                    mid_recover()
                except Exception as e:
                    log(f"[direct] giữa lượt: lấy lại escrow lỗi ({type(e).__name__}: {str(e)[:160]})")
        flights.remove(done_fl)
        if done_fl.error is not None:
            raise done_fl.error
        done_fl.ctx["res"] = done_fl.res
        drop_attempt(done_fl.att)
        opened0, held0 = out["opened"], bal["avail"]
        stop = handle(done_fl.ctx) == "break"
        if out["opened"] == opened0 and bal["avail"] is not None and balance_fn is not None:
            # Phiên hỏng: CLI có thể đã hoàn cọc -> đọc lại số dư (không vượt phần đã giữ cho phiên đó, tránh đặt trùng).
            try:
                b = balance_fn(addr)
                if b is not None:
                    fresh = Decimal(str(b)) - hold_back() + next_fee()      # phí các phiên đã mở đã trả; avail() tự trừ phí phiên kế
                    back = max(bal["avail"] - held0, Decimal(str(done_fl.ctx["max_flop"])))   # handle() có thể đã trả lại cọc
                    bal["avail"] = min(fresh, held0 + back)
            except Exception:
                pass
        return stop

    # canh chỗ trống (slot_watch_sec); ready = miner vừa ký offer trong vòng canh, chưa dùng tới
    watch = {"spent": 0, "keys": [], "ready": [], "logged": False, "extra": 0, "fit": {}, "next": {}, "miss": {}, "nocat": {}}
    warm = {"keys": False, "at": None, "ok_at": None}                  # các bước làm trước trong lúc canh (warm_up)
    rescan = {"done": False}                                          # quét lại khi không miner nào đạt nấc

    def fit(x) -> bool:
        """Ngoài chuyện hết chỗ, miner có dùng được không (nhớ trong lượt): không xin offer — tức giữ chỗ — rồi bỏ."""
        k = _mkey(x["miner"])
        if k not in watch["fit"]:
            s = mstate(x)
            wu = s.pop("wait_until", None)
            try:
                watch["fit"][k] = not blocked(x)
            finally:
                s["wait_until"] = wu
        return watch["fit"][k]

    def no_price(x) -> bool:
        return catalog_store is not None and multiturn_on() and catalog_store.priced(x["model"], x["miner"]) is False

    price_miss = {}                  # miner bỏ qua vì vắng giá: giá hay trở lại sau 1-2 phút, canh rồi xét lại

    def price_waiting():
        return [x for x in price_miss.values() if not blocked(x)
                and not any(_mkey(f.ctx["m"]["miner"]) == _mkey(x["miner"]) for f in flights)]

    def watch_rank(x) -> int:
        """0 = lần ký gần nhất (24 giờ) đòi cọc trong trần, 1 = chưa biết, 2 = từng đòi quá trần."""
        low, limit = offer_min_known(mstate(x), now), cfg.get("max_flop") or cfg.get("escrow_cap")
        return 1 if not low or not limit else 0 if Decimal(str(low)) <= Decimal(str(limit)) else 2

    doubled = set()                       # miner đã thử phiên thứ hai trong lượt này (mỗi miner một lần)

    def flying(x) -> int:
        return sum(1 for f in flights if _mkey(f.ctx["m"]["miner"]) == _mkey(x["miner"]))

    def is_fast(x) -> bool:
        return (turns_fit(mstate(x), now, LONG_SESSION_SEC) or 0) >= DOUBLE_MIN_TURNS and not slow_why(mstate(x), now)

    def second_session(rest=()):
        """Miner nhanh đang chạy một phiên và vừa ký thêm offer MỚI cho phiên thứ hai, hoặc None. `rest` = các miner chưa xét:
        còn miner nhanh khác dùng được thì chưa dồn hai phiên vào một nơi."""
        if sessions_per_miner() < 2 or not flights or request_offer_fn is None or not multiturn_on():
            return None
        if any(is_fast(x) and not flying(x) and not blocked(x) for x in rest):
            return None
        for f in list(flights):
            x = f.ctx["m"]
            k = _mkey(x["miner"])
            if (k in doubled or not f.is_alive() or flying(x) >= sessions_per_miner() or not x.get("endpoint")
                    or not is_fast(x) or blocked(x)):
                continue
            doubled.add(k)
            try:
                rows = [w for w in request_offer_fn(x["endpoint"]) or []
                        if _offer_nonce(w) and _offer_nonce(w) not in f.ctx["offer_nonces"]]
            except Exception:
                rows = []
            info = pick_offer(rows, x["miner"], x["model_hash"])[0] if rows else None
            av = avail()
            if info is None or (av is not None and max(info["min_escrow"], turns_deposit(g, info["model_hash"])) > av):
                log(f"[direct] miner {x['miner'][:8]}… không mở thêm phiên thứ hai: "
                    + ("số dư không đủ" if info is not None else "miner không ký offer mới"))
                continue
            asked[k] = rows
            log(f"[direct] miner {x['miner'][:8]}… nhận phiên thứ hai cùng lúc (không còn miner nhanh nào khác trống)")
            return x
        return None

    def in_long(x) -> bool:
        return _mkey(x["miner"]) in long_hold["ids"]

    def full_long():
        """Đang chờ nhóm nhiều lượt: miner của nhóm chỉ vướng "kín chỗ trên chain" (số đọc đầu lượt). Vẫn hỏi thẳng miner mỗi vòng canh:
        miner ký offer là có chỗ trở lại. Miner đã ký mà lúc mở chain vẫn báo kín ("refused") thì thôi tới lượt sau."""
        if not long_only():
            return []
        got = []
        for x in rr:
            if not in_long(x) or not x.get("endpoint") or flying(x) or blocked(x) != "chain_full" \
                    or _mkey(x["miner"]) in long_hold["refused"]:
                continue
            k = "full:" + _mkey(x["miner"])
            if k not in watch["fit"]:
                s = mstate(x)
                cc = s.pop("ccap", None)
                try:
                    why = blocked(x)
                finally:
                    s["ccap"] = cc
                if why == "not_in_catalog":                           # vắng giá thường chỉ 1-2 phút: vòng sau xét lại
                    watch["nocat"][k] = x
                    continue
                watch["nocat"].pop(k, None)
                watch["fit"][k] = not why
            if watch["fit"][k]:
                got.append(x)
        return got

    def busy_list():
        got = []
        for x in sorted(rr, key=watch_rank):                          # sort ổn định: cùng hạng giữ thứ tự nhóm
            if (len(got) < SLOT_WATCH_N and x.get("endpoint") and blocked(x) == "backoff"
                    and (str(mstate(x).get("wait_why") or "") in WATCH_WHY
                         or (in_long(x) and long_only() and (mstate(x).get("wait_why") == FEE_WHY
                                                             or (mstate(x).get("wait_why") == "not ready"
                                                                 and _mkey(x["miner"]) in long_hold["unready"]))))
                    and not any(_mkey(f.ctx["m"]["miner"]) == _mkey(x["miner"]) for f in flights) and fit(x)
                    and not too_poor(mstate(x))
                    and not no_price(x)):
                got.append(x)
        return got

    def load_keystore():
        """Nạp khoá ví vào keystore tạm của lượt -> ("", "") | ("error" | "mismatch", chi tiết). Hỏng thì xoá sạch, lần sau nạp lại."""
        nonlocal work, password, ks
        work = tempfile.mkdtemp(prefix="flop-direct-")
        try:
            password = secrets.token_hex(24)
            actions_mask(password)
            base, ks = cli_command(work, [SECRET_ENV, PASSWORD_ENV], name=f"flop-direct-{secrets.token_hex(6)}")
            rc, so, se = runner(base + ["--output", "agent", "keys", "import", "--secret-env", SECRET_ENV,
                                        "--out", ks, "--password-env", PASSWORD_ENV, "--type", "ed25519"],
                                {SECRET_ENV: "0x" + fg._raw_priv(wkey).hex(), PASSWORD_ENV: password}, 120)
            imported = last_json(so) or {}
            if rc == 0 and imported.get("address"):
                if fg.same_account(imported["address"], addr):
                    return "", ""
                bad = ("mismatch", "")
            else:
                bad = ("error", str((last_json(se) or {}).get("code") or rc))
        except BaseException:
            shutil.rmtree(work, ignore_errors=True)
            work = password = ks = None
            raise
        shutil.rmtree(work, ignore_errors=True)
        work = password = ks = None
        return bad

    def warm_up():
        """Trong lúc canh: làm trước các bước không phụ thuộc miner (nạp keystore, kiểm RPC + phí chain) để có chỗ là mở ngay. Hỏng
        thì không kết luận gì ở đây: lúc mở phiên sẽ làm lại từ đầu và báo lỗi như thường."""
        if work is None and not warm["keys"]:
            warm["keys"] = True
            try:
                load_keystore()
            except Exception as e:
                log(f"[direct] nạp khoá sẵn lỗi ({type(e).__name__}) — sẽ nạp lại lúc mở phiên")
        if rpc_checked or (warm["at"] is not None and clock() - warm["at"] < WARM_CHECK_SEC):
            return
        warm.update(at=clock(), ok_at=None)
        try:
            fm = fee_mult_fn() if fee_mult_fn is not None else None
            if not rpc_ready_fn() and (fm is None or fm <= (max_fee_multiplier() or 50)):
                warm["ok_at"] = clock()
        except Exception:
            pass

    def standby_skip(x, why):
        """Ghi một lần mỗi lý do vì sao miner chờ sẵn không được chuẩn bị. 02/01: bốn lượt liền không chờ sẵn mà log không nói gì."""
        key = ("standby", _mkey(x["miner"]), why)
        if in_boost(x) and prefer_tier(x["miner"], [standby_miners()]) == 0 and key not in _stab_logged:
            _stab_logged.add(key)
            log(f"[direct] miner {x['miner'][:8]}… chưa chuẩn bị sẵn được: {why}")

    def watch_round(busy):
        """Một vòng canh: chờ rồi hỏi lại các miner `busy` (và miner full_long()); miner ký thì thả ra cho vòng chính mở phiên."""
        full = {_mkey(x["miner"]) for x in full_long()}
        busy = busy + full_long()
        t0 = clock()
        warm_up()
        _sleep(SLOT_WATCH_EVERY)
        # Mốc theo watch["spent"]: vòng này rơi vào giây spent + SLOT_WATCH_EVERY của đợt canh.
        eps = {str(x["endpoint"]).rstrip("/"): x for x in busy
               if watch["next"].get(_mkey(x["miner"]), 0) <= watch["spent"] + SLOT_WATCH_EVERY}
        need = max(1, min(cfg["per_run"] - out["opened"], cfg["parallel"]) - len(flights))
        limit = cfg.get("max_flop") or cfg.get("escrow_cap")
        got = poll_offers(watch_offer_fn or request_offer_fn, list(eps), need, limit,
                          lambda ep: bare_left() > 0 and bare_deposit(mstate(eps[ep]), now, limit) is not None) if eps else {}
        watch["spent"] += max(SLOT_WATCH_EVERY, int(clock() - t0))
        mailbox = clock() >= float(mail_down.get("until") or 0)       # mailbox còn sống: miner hết offer vẫn xét ở đó
        free, packed = [], []                                         # packed: miner vừa trả lời / vừa đọc trên chain là hết chỗ
        for ep, rows in got.items():
            x, k, why = eps[ep], _mkey(eps[ep]["miner"]), OFFER_STATUS.get(ep) or ""
            s = mstate(x)
            wait_s, wait_why = offer_refusal_wait(why)
            if not rows and wait_why == BUSY_WHY:
                packed.append(x)
            elif not rows:
                standby_skip(x, wait_why)
            if not rows and wait_why == PAUSED_WHY and not long_only():
                watch["next"][k] = watch["spent"] + SLOT_WATCH_PAUSED_EVERY
            low = offer_rows_min(rows)
            if low is not None:
                note_ask(s, low, now, limit)
            if rows or wait_why != UNREAD_WHY:
                watch["miss"].pop(k, None)
            else:
                watch["miss"][k] = watch["miss"].get(k, 0) + 1
                if watch["miss"][k] < SLOT_WATCH_MISSES and not why.startswith("HTTP 429"):
                    watch["next"][k] = watch["spent"] + SLOT_WATCH_MISS_EVERY
                    continue                                          # có thể chỉ rớt mạng một nhịp: hỏi lại rồi mới kết luận
                log(f"[direct] thôi canh miner {x['miner'][:8]}… ({watch['miss'].pop(k)} lần không đọc được): {why or 'không rõ lý do'}")
            if over_cap(s, now, limit) and rows:
                s.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="escrow below offer")
                log(f"[direct] miner {x['miner'][:8]}… có chỗ nhưng đòi cọc {_flop_str(low)} FLOP, trên trần {limit} — bỏ qua")
            elif k in full and not rows:
                if wait_why not in (*WATCH_WHY, FEE_WHY):             # hỏng / từ chối kiểu khác: thôi hỏi miner này
                    s.update(wait_until=now + wait_s, wait_why=wait_why)
            elif rows or (mailbox and not offer_declined(why)):
                if k in full:
                    s["ccap"][2] = 1
                asked[k] = rows
                offer_cache.pop(k, None)
                s.pop("wait_until", None)
                s.pop("wait_why", None)
                free.append(k)
            elif wait_why not in WATCH_WHY:                           # hỏng / từ chối kiểu khác: thôi canh miner này
                s.update(wait_until=now + wait_s, wait_why=wait_why)
            elif wait_why != s.get("wait_why"):
                s.update(wait_until=now + wait_s, wait_why=wait_why)
            elif busy_slots(why):
                s["busy_slots"] = busy_slots(why)
        for x in price_waiting():
            k = _mkey(x["miner"])
            if k not in free and not no_price(x):
                price_miss.pop(k)
                free.append(k)
                log(f"[direct] miner {x['miner'][:8]}… có giá trở lại sau {watch['spent']} giây — xét lại")
        # Nhiều miner chờ sẵn thì luân phiên, lâu chưa chờ đi trước (nhớ qua các lượt: một lượt chỉ đủ ~3 đợt).
        for x in sorted(packed, key=lambda x: int(mstate(x).get("standby_at") or 0)) if not free else []:
            k, s, row = _mkey(x["miner"]), mstate(x), chain_row(x)
            if row is None or no_price(x) or not standby_room(x, need_sec()):
                standby_skip(x, "chưa đủ dữ liệu để mở thẳng" if row is None else "vắng giá" if no_price(x) else
                             "hết giờ canh, hết lượt mở thẳng hoặc đủ số lần mất phí")
                continue
            if isinstance(s.get("ccap"), list) and len(s["ccap"]) > 2:
                s["ccap"][2] = 1
            asked[k] = [row]
            offer_cache.pop(k, None)
            s.pop("wait_until", None)
            s.pop("wait_why", None)
            free.append(k)
            watch["standby"] = k
            s["standby_at"] = int(clock())
            log(f"[direct] miner {x['miner'][:8]}… kín chỗ — chuẩn bị sẵn phiên, có chỗ là ký ngay")
            break
        watch["ready"] = free
        watch["keys"] = free or [_mkey(x["miner"]) for x in busy]
        # Miner vừa thả ra luôn còn lượt thử, kể cả khi vòng chọn trước đã đếm quá giới hạn.
        watch["extra"] = max(watch["extra"], tried - len(miners) * cfg["per_run"]) + len(free)

    def need_sec():
        """Thời gian một phiên cần từ lúc này: nhiều lượt = cả mt_session_timeout (dài hơn cfg["timeout"]) + nạp keystore."""
        if not multiturn_on():
            return cfg["timeout"] + 30
        return mt_session_timeout(rpc_timeout_ms() // 1000) + (IMPORT_RESERVE_SEC if work is None else 0) + 30

    def can_watch():
        room = deadline is None or clock() + SLOT_WATCH_EVERY + need_sec() <= deadline
        ok = room and watch["spent"] + SLOT_WATCH_EVERY <= slot_watch_sec() and bool(
            busy_list() or full_long() or (watch["spent"] + SLOT_WATCH_EVERY <= PRICE_WAIT_SEC and (price_waiting() or watch["nocat"])))
        if not ok and watch["logged"] and not watch.get("ended") and watch["keys"]:
            watch["ended"] = True
            log(f"[direct] canh chỗ {watch['spent']}s không miner nào có chỗ"
                + ("" if room else " (sắp hết giờ của lượt)"))
        return ok

    if min_session_turns():
        pool = [m for m in rr if in_long(m)] if long_only() else rr
        log(f"[direct] chỉ mở phiên từ {min_session_turns()} lượt: {sum(not below_min_turns(m) for m in pool)}/{len(pool)} miner đủ sức")
    try:
        while out["opened"] + len(flights) < cfg["per_run"] and (
                tried < len(miners) * cfg["per_run"] + watch["extra"] or can_watch()):
            # Mỗi miner được dò và mỗi vòng canh chỗ. 24/12: canh chỗ ~8 phút không xin faucet -> lỡ 4/12 khung; 27/12 02:35Z:
            # xếp hạng + dò miner 5 phút rưỡi không xin -> quá 5 phút đầu khung, mất cả đợt.
            tick()
            # Phiên song song vừa xong thì xử lý ngay. 27/12: phiên hỏng lúc 11:32:06Z nhưng vòng canh chỗ chạy hết 8 phút mới
            # ngó tới (11:39:34Z) -> miner còn chỗ không được thử lại, cọc của phiên hỏng vẫn bị tính là đang giữ.
            ended = False
            while not ended and any(not f.is_alive() for f in flights):
                ended = drain_any()
            if ended:
                break
            if dirty:
                save()                                                # kết quả phiên trước (kênh mới) xuống đĩa
                dirty = False
            if long_hold["on"] and not long_only():
                long_hold["on"] = False
                log(f"[direct] đã chờ nhóm nhiều lượt đủ {long_first_sec() // 60} phút — dùng cả miner nhóm khác")
                watch.update(keys=[], ready=[], logged=False)
                watch["fit"].clear()
                watch["next"].clear()
                watch["extra"] += len(rr)
            if deadline is not None and clock() + need_sec() > deadline:
                last = ("run_budget", "không đủ thời gian của lượt cho thêm một phiên (CLI có thể chờ hạn on-chain)")
                break
            pick = None
            # Đang canh chỗ: chỉ xét các miner đang canh, theo thứ tự nhóm (tốt hơn trước).
            order = ([x for x in rr if _mkey(x["miner"]) in watch["keys"]] if watch["keys"]
                     else [rr[(tried + i) % len(rr)] for i in range(len(rr))])
            exhausted = tried >= len(miners) * cfg["per_run"] + watch["extra"]
            for i in range(0 if exhausted else len(order)):
                m = order[i]
                why = ("đang chạy phiên song song" if any(_mkey(f.ctx["m"]["miner"]) == _mkey(m["miner"]) for f in flights)
                       else blocked(m))
                if not why and _mkey(m["miner"]) in price_miss and no_price(m):
                    # 24/12 08:22Z: vắng giá không có giờ nghỉ nên bị chọn lại liên tục, hết số lần thử của lượt -> miner có
                    # giá / có chỗ trở lại lúc canh không còn được thử.
                    why = "no_price"
                if not why:
                    pick = None if is_fast(m) else second_session(order[i + 1:])
                    if pick is not None:                              # miner chậm hơn `m` chờ lần chọn sau
                        break
                    pick = m
                    tried += 1 if watch["keys"] else i + 1
                    break
                last = (why, f"miner {m['miner'][:8]}…: {why}")
            if pick is None:
                pick = second_session()
            if pick is None:
                busy = busy_list()
                if can_watch():
                    if not watch["logged"]:
                        watch["logged"] = True
                        log(f"[direct] nhóm nhiều lượt chưa có chỗ — hỏi lại mỗi {SLOT_WATCH_EVERY} giây, {long_until()}: "
                            + ", ".join(f"{x['miner'][:8]}…" for x in busy + full_long())
                            if long_only() and (busy or full_long()) else
                            f"[direct] chờ giá trở lại trong danh mục, tối đa {PRICE_WAIT_SEC}s: "
                            + ", ".join(f"{x['miner'][:8]}…" for x in [*price_waiting(), *watch["nocat"].values()]) if not busy else
                            f"[direct] mọi miner tốt đều kín chỗ hoặc tạm dừng — canh chỗ trống {len(busy)} miner, mỗi "
                            f"{SLOT_WATCH_EVERY}s (tạm dừng: {SLOT_WATCH_PAUSED_EVERY}s), tối đa {slot_watch_sec()}s: "
                            + ", ".join(f"{x['miner'][:8]}…" for x in busy))
                    watch_round(busy)
                    continue
                if (stable_select_on() and not rescan["done"] and not out["opened"] and not flights
                        and miner_history_fn is not None and not _explorer["down"]
                        and (deadline is None or clock() + STAB_RESCAN_SEC + need_sec() <= deadline)
                        and not any(blocked(x) in ("", "backoff") for x in rr)
                        and any(blocked(x) == "no_tier" for x in rr)):
                    # Không miner nào đạt nấc: không mở bừa — chờ rồi đọc lại các miner gần đạt nhất, quét lại MỘT lần.
                    rescan["done"] = True
                    near = [x for x in rr if blocked(x) == "no_tier"][:STAB_REFRESH_MAX]
                    log(f"[direct] không miner nào đạt nấc — chờ {STAB_RESCAN_SEC} giây rồi quét lại {len(near)} miner")
                    _sleep(STAB_RESCAN_SEC)
                    for x in near:
                        try:
                            _stab_read(x)
                        except Exception:
                            break
                    _stab_sort()
                    ok_n = sum(1 for x in rr if not blocked(x))
                    log(f"[direct] quét lại: {ok_n} miner đạt nấc" + ("" if ok_n else " — bỏ lượt này, không mở bừa"))
                    watch["extra"] += len(rr)
                    continue
                if not out["opened"] and not flights:
                    cnt, soon = {}, None
                    for mm in miners:
                        w = blocked(mm)
                        cnt[w or "ok"] = cnt.get(w or "ok", 0) + 1
                        wu = int(mstate(mm).get("wait_until") or 0)
                        if w == "backoff" and wu > now:
                            soon = wu if soon is None else min(soon, wu)
                    whys = {}
                    for mm in miners:
                        wy = str(mstate(mm).get("wait_why") or "")
                        if blocked(mm) == "backoff" and wy:
                            whys[wy] = whys.get(wy, 0) + 1
                    log(f"[direct] không còn miner dùng được: {cnt}; lý do nghỉ {whys}"
                        + (f"; miner sớm nhất hết nghỉ sau {(soon - now) // 60} phút" if soon else ""))
                break
            m, st = pick, mstate(pick)
            if ready_fn is not None and m.get("endpoint"):
                try:
                    nr = ready_fn(m)
                except Exception as e:
                    nr = f"kiểm sẵn sàng lỗi ({type(e).__name__})"
                new_model = switched_model(nr) if follow_model() else ""
                if new_model:
                    log(f"[direct] miner {m['miner'][:8]}… đổi model {m.get('model')} -> {new_model}: dùng model mới, "
                        "hash lấy từ offer miner ký")
                    m = {**m, "model": new_model, "model_hash": None}
                    try:
                        nr = ready_fn(m)
                    except Exception as e:
                        nr = f"kiểm sẵn sàng lỗi ({type(e).__name__})"
                if nr:
                    st.update(wait_until=now + NOT_READY_BACKOFF_SEC, wait_why="not ready")
                    k = _mkey(m["miner"])
                    # Tăng tốc: trả lời chậm cũng chỉ là tạm bận (02/01 11:10Z: 5G6A3jc7 chậm 7,1 s, bị nghỉ 30 phút, lỡ cả lượt).
                    if (nr == NOT_READY_NOW or (in_boost(m) and "trả lời chậm" in nr)) and in_long(m) and long_only():
                        # Đang chờ nhóm nhiều lượt: miner của nhóm chỉ tạm chưa sẵn sàng thì hỏi lại ngay trong lượt.
                        again_in = f"{SLOT_WATCH_UNREADY_EVERY} giây"
                        long_hold["unready"].add(k)
                        watch["next"][k] = watch["spent"] + SLOT_WATCH_UNREADY_EVERY
                        watch["keys"] = watch["ready"] = [x for x in watch["ready"] if x != k]
                    else:
                        again_in = f"{NOT_READY_BACKOFF_SEC // 60} phút"
                        long_hold["unready"].discard(k)
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {nr}; thử miner khác, kiểm lại sau {again_in}")
                    last = ("not_ready", f"miner {m['miner'][:8]}…: {nr}")
                    continue
            if stable_select_on():
                fw = _stab_recheck(m)
                if fw:
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {fw}")
                    last = ("unstable", f"miner {m['miner'][:8]}…: {fw}")
                    continue
            if no_price(m):
                # Không ghi thời gian nghỉ: giá hay trở lại sau 1-2 phút, watch_round xét lại (24/12: bỏ hẳn sau một lần đọc
                # danh mục -> lượt 07:35Z kết thúc sau 1 phút dù một lần đọc có khi thiếu 27/65 miner).
                k = _mkey(m["miner"])
                price_miss[k] = m
                watch["keys"] = watch["ready"] = [x for x in watch["ready"] if x != k]
                if k not in _price_logged:
                    _price_logged.add(k)
                    log(f"[direct] miner {m['miner'][:8]}… đang vắng giá trong danh mục — chưa xin offer, thử miner khác")
                last = ("no_price", f"miner {m['miner'][:8]}…: đang vắng giá trong danh mục")
                continue
            price_miss.pop(_mkey(m["miner"]), None)
            # Escrow: cố định (FLOP_DIRECT_MAX_FLOP) hoặc theo offer miner công bố. Chế độ offer mà miner không có
            # offer -> không gọi CLI (khỏi kéo image + mở kết nối chain chỉ để nhận "no live signed offer").
            max_flop, tokens, plan = cfg["max_flop"], cfg["max_tokens"], None
            tip = Decimal(0)                               # phần cọc thêm cho miner (FLOP_DIRECT_TIP_FLOP)
            long_turns = 0                                 # số lượt khác mt_turns() của phiên này; 0 = mt_turns() lượt
            long_sess = False                              # phiên dài: chờ tới _long_session_sec(m)
            lifted = False                                 # cọc nâng trên mức miner đòi cho đủ số lượt (turns_deposit)
            by_offer = cfg["max_flop"] is None             # cọc lấy theo offer, không theo số cố định
            esc = None                                     # minEscrow của offer (khi đọc được)
            bare, plan_rows = None, None                   # mức cọc mở thẳng (None = mở bằng offer) và offer dùng để tính kế hoạch
            rpc_s = rpc_timeout_ms() // 1000               # CLI chờ kết nối RPC chừng này TRƯỚC khi làm gì on-chain
            sess_timeout = cfg["timeout"] + rpc_s
            prompt_i = plist[int(g.get("prompt_idx") or 0) % len(plist)]
            if cfg.get("max_duration"):
                # CLI phải sống quá thời hạn kênh: SDK chỉ thu hồi escrow của kênh hỏng SAU openedAt + maxDuration.
                sess_timeout = max(sess_timeout, int(cfg["max_duration"]) + MAXDUR_MARGIN_SEC + rpc_s)
            if offers_fn is not None and (max_flop is None or cfg["via"] == "offer"):
                k = _mkey(m["miner"])
                # 22/12: XIN THẲNG miner ký offer (1 lần) là đường CHÍNH — offer mới, không phải tranh với agent khác cùng đọc
                # mailbox; mailbox (/api/session-offers) DỰ PHÒNG khi miner hết offer hoặc không xin được (offer_declined).
                direct_why, kind, rows = "", "err", "chưa xin được offer"
                if request_offer_fn is not None and m.get("endpoint"):
                    ep_k = str(m["endpoint"]).rstrip("/")
                    if k not in asked:
                        OFFER_STATUS.pop(ep_k, None)               # bỏ lý do của lần xin trước
                        try:
                            asked[k] = ask_offers(request_offer_fn, m["endpoint"], log=log, miner=m["miner"])
                        except Exception as e:
                            asked[k] = []
                            OFFER_STATUS[ep_k] = f"lỗi kết nối {type(e).__name__}"
                    direct_why = OFFER_STATUS.get(ep_k) or ""
                    if asked[k]:
                        kind, rows = "ok", asked[k]
                        o0 = asked[k][0].get("offer") or {}
                        if k in watch["keys"] and watch.get("standby") == k:
                            watch["keys"] = watch["ready"] = [x for x in watch["ready"] if x != k]
                        elif k in watch["keys"]:
                            ns = str(mstate(m).pop("busy_slots", "") or "")
                            log(f"[direct] miner {m['miner'][:8]}… vừa có chỗ" + (f" (trước đó {ns})" if ns else "")
                                + f" sau {watch['spent']} giây canh — mở ngay")
                            watch["keys"] = watch["ready"] = [x for x in watch["ready"] if x != k]
                        note_ask(mstate(m), _flop(o0.get("minEscrow")), now, cfg.get("max_flop") or cfg.get("escrow_cap"))
                        if signed_offers(asked[k]):
                            log(f"[direct] miner {m['miner'][:8]}… ký offer: minEscrow {_flop_str(_flop(o0.get('minEscrow')) or Decimal(0))} "
                                f"FLOP, maxDuration {o0.get('maxDuration')} block")
                if not asked.get(k) and not offer_declined(direct_why):
                    if k not in offer_cache:
                        offer_cache[k] = read_mailbox(offers_fn, m["miner"], m["model_hash"], down=mail_down,
                                                      clock=clock, log=log)
                    kind, rows = offer_cache[k]
                    if kind == "ok" and not rows and offer_refusal_wait(direct_why)[1] == BUSY_WHY:
                        kind, rows = "err", "miner hết offer, mailbox trống"       # vẫn là "hết chỗ": nghỉ ngắn, canh chỗ
                    if kind == "ok" and rows and request_offer_fn is not None:
                        if k in watch["keys"]:
                            watch["keys"] = watch["ready"] = [x for x in watch["ready"] if x != k]
                        log(f"[direct] miner {m['miner'][:8]}… dùng mailbox dự phòng ({len(rows)} offer) — xin thẳng không được"
                            + (f": {direct_why}" if direct_why else ""))
                if kind == "err":
                    why_m = OFFER_STATUS.get(str(m.get("endpoint") or "").rstrip("/"))
                    hm = re.search(r'"minEscrowFlop"\s*:\s*([0-9.]+)', str(why_m or ""))
                    if hm:
                        note_ask(mstate(m), Decimal(hm.group(1)), now, cfg.get("max_flop") or cfg.get("escrow_cap"))
                    if why_m:
                        log(f"[direct] miner {m['miner'][:8]}… không ký offer: {why_m}")
                    wait_s, wait_why = offer_refusal_wait(why_m)
                    st.update(wait_until=now + wait_s, wait_why=wait_why)
                    if wait_why == BUSY_WHY and busy_slots(why_m):
                        st["busy_slots"] = busy_slots(why_m)
                    last = ("offer_lookup_error", f"không đọc được session-offers ({rows})")
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {wait_why}; thử miner kế tiếp, "
                        f"kiểm lại miner này sau {max(1, wait_s // 60)} phút")
                    continue
                info, why = pick_offer(rows, m["miner"], m["model_hash"])
                if info is None:
                    st.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="no offer")
                    last = ("no_offer", why)
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — không có offer dùng được: {why}; "
                        f"kiểm lại sau {ERROR_BACKOFF_SEC // 60} phút")
                    continue
                if max_flop is not None and not cfg.get("escrow_all"):
                    room = min(x for x in (Decimal(str(max_flop)), avail()) if x is not None)
                    by_chain = len(signed_offers(rows)) < len(rows)   # miner không có đường xin offer: chỉ mở thẳng được
                    bare = bare_deposit(st, now, room) if info["min_escrow"] > room or by_chain else None
                    if bare is not None and bare_left() <= 0:
                        st.update(wait_until=now + MIN_SESSION_RECHECK_SEC, wait_why="bare quota")
                        last = ("no_offer", "đủ số phiên mở thẳng của lượt này")
                        continue
                    if bare is not None:
                        log(f"[direct] miner {m['miner'][:8]}… " + ("chờ chỗ trên chain" if watch.get("standby") == k else "còn chỗ trên chain" if by_chain else
                            f"đòi cọc {_flop_str(info['min_escrow'])} FLOP trong offer") + " — mở thẳng với cọc "
                            f"{_flop_str(bare)} FLOP ({channel_share(st, now)} Gn/block x {BARE_BLOCKS} block)")
                        plan_rows = bare_rows(_mt_offers(m), bare)
                        info = {**info, "min_escrow": bare, "max_duration": BARE_BLOCKS, "min_duration": BARE_BLOCKS}
                if info["max_duration"]:
                    sess_timeout = max(sess_timeout, int(info["max_duration"]) + MAXDUR_MARGIN_SEC + rpc_s)
                    st["offer_dur"] = [int(info["max_duration"]), int(now)]
                    ft = few_turns_block(st, now)          # hạn offer ngắn: từ đây blocked() cũng loại, không xin offer lại
                    if ft:
                        last = ("few_turns", f"miner {m['miner'][:8]}…: {ft}")
                        log(f"[direct] bỏ qua miner {m['miner'][:8]}… — hạn offer {info['max_duration']} block: {ft}; thử miner kế tiếp")
                        continue
                esc = _flop_str(info["min_escrow"])
                if max_flop is None:
                    # Định cỡ theo việc thật: GFLOP/token (đã học, hoặc suy từ cỡ model), công suất miner, giá.
                    mh = info["model_hash"]
                    learned = (g.get("gnpt") or {}).get(mh)
                    size = model_size_b(m["model"])
                    gnpt = float(learned) if isinstance(learned, (int, float)) and learned > 0 else (
                        2.0 * size if size else DEFAULT_GN_PER_TOKEN)
                    cap = st.get("cap")
                    if not cap and miner_cap_fn is not None:
                        try:
                            cap = miner_cap_fn(m["miner"])
                        except Exception:
                            cap = None
                        if cap:
                            st["cap"] = float(cap)
                    price = cfg["price"]
                    if price is None and price_fn is not None:
                        try:
                            price = price_fn(mh)
                        except Exception:
                            price = None
                    if info["min_escrow"] > cfg["escrow_cap"]:
                        st.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="offer above cap")
                        last = ("no_offer", f"minEscrow của offer {_flop_str(info['min_escrow'])} FLOP > trần "
                                            f"{_flop_str(cfg['escrow_cap'])} (FLOP_DIRECT_ESCROW_CAP)")
                        continue
                    # Phần trần NGÀY còn lại cũng là trần của phiên này: thu phiên cho vừa thay vì bỏ hẳn.
                    cap_eff, limiter = cfg["escrow_cap"], None
                    if cfg["per_day"] > 0:
                        left = Decimal(str(limit)) - Decimal(str(ds["escrow"]))
                        if left <= 0 or (paced and float(left) < chunk):
                            last = (cap_kind, cap_reason())
                            break
                        if left < cap_eff:
                            cap_eff, limiter = left, cap_kind
                    # Trần CHUNG cả hai đường mua (FLOP_MAX_SPEND_PER_DAY, caller tính): cũng thu phiên cho vừa.
                    left_c = combined_left()
                    if left_c is not None:
                        if left_c <= 0:
                            last = ("daily_cap", combined_reason())
                            break
                        if left_c < cap_eff:
                            cap_eff, limiter = left_c, "combined"
                    # Số dư ví cũng vậy: chi hết phần đang có bằng một phiên nhỏ hơn, không gọi CLI để nhận lỗi thiếu tiền.
                    av = avail()
                    if av is not None:
                        if av <= 0 or av < info["min_escrow"]:
                            last = ("low_balance", low_reason(info["min_escrow"]))
                            break
                        if av < cap_eff:
                            cap_eff, limiter = av, "low_balance"
                    plan, why = plan_session(
                        prompt=prompt_i, max_tokens=cfg["max_tokens"], gn_per_token=gnpt,
                        cap_gfs=float(cap or cfg["default_cap"]), price=Decimal(str(price or DEFAULT_PRICE_PER_GN)),
                        min_escrow=info["min_escrow"], escrow_cap=cap_eff,
                        settle_target=min(cfg["settle_target"], cfg["timeout"] - 60),
                        margin=cfg["margin"], max_duration=info["min_duration"],
                        max_overpay=cfg["max_overpay"] or None, overpay_min=cfg["overpay_min"])
                    if plan is None:
                        # Hạn mức (trần ngày / trần chung / số dư) đã thu nhỏ phiên: phiên nhỏ không vừa trần escrow, hoặc
                        # minEscrow thành "quá đắt" so với phiên nhỏ — lỗi của hạn mức, không phải của miner: không phạt
                        # miner 1 giờ, chỉ dừng lượt.
                        squeezed = limiter and ("trần" in why or "quá đắt" in why)
                        if squeezed and limiter == "low_balance":
                            last = ("low_balance", f"số dư khả dụng {_flop_str(cap_eff)} FLOP không đủ một phiên")
                            break
                        if squeezed and limiter == "combined":
                            last = ("daily_cap", f"phần trần chung còn lại ({_flop_str(cap_eff)} FLOP, "
                                                 "FLOP_MAX_SPEND_PER_DAY) không đủ một phiên")
                            break
                        if squeezed:
                            last = (cap_kind, f"phần trần {'tới giờ này' if paced else 'ngày'} còn lại "
                                              f"({_flop_str(cap_eff)} FLOP) không đủ một phiên")
                            break
                        overpriced = "quá đắt" in why
                        st.update(wait_until=now + ERROR_BACKOFF_SEC,
                                  wait_why="offer overpriced" if overpriced else "session sizing")
                        if overpriced and not st.get("overpay_alerted"):
                            st["overpay_alerted"] = now
                            alert(f"⚠️ FLOP direct: KHÔNG mua của miner {m['miner'][:8]}… — {why}. Escrow là chi phí (settle "
                                  "hợp tác trả cả escrow); nới FLOP_DIRECT_MAX_OVERPAY nếu chấp nhận giá này.")
                        last = ("no_offer", why)
                        continue
                    st.pop("overpay_alerted", None)
                    max_flop, tokens = plan["escrow"], plan["max_tokens"]
                    plan = {**plan, "model_hash": mh}
                elif Decimal(max_flop) < Decimal(esc):
                    st.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="escrow below offer")
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — đòi cọc {esc} FLOP, trên trần {max_flop}; "
                        f"hỏi lại sau {OVER_CAP_SEC // 3600} giờ")
                    last = ("no_offer", f"FLOP_DIRECT_MAX_FLOP {max_flop} < minEscrow của offer {esc} — CLI sẽ không "
                                        "khớp offer; bỏ FLOP_DIRECT_MAX_FLOP để tự lấy theo offer")
                    continue
                elif escrow_by_offer() and not cfg.get("escrow_all") and Decimal(esc) > 0:
                    # 22/12: SDK vốn mở kênh ở minEscrow (22/22 kênh đã chốt), MAX_FLOP chỉ để nạp thêm giữa kênh, nhưng sổ
                    # và kiểm số dư lại tính theo MAX_FLOP. Đặt đúng mức miner đòi cho cả ba (offer đòi 0: giữ trần).
                    need = turns_deposit(g, info["model_hash"])
                    if mt_turns_max():
                        rooms = [Decimal(str(cfg["max_flop"])), avail(), combined_left(),
                                 Decimal(str(limit)) - Decimal(str(ds["escrow"])) if cfg["per_day"] > 0 else None]
                        lp = long_plan(st, now, plan_rows or _mt_offers(m), Decimal(esc),
                                       min(x for x in rooms if x is not None), _long_session_sec(m), g, info["model_hash"],
                                       _group_sec(m))
                        if lp is not None:
                            (long_turns, need), long_sess = lp, True
                            log(f"[direct] miner {m['miner'][:8]}… đủ nhanh ({channel_share(st, now)} Gn/block mỗi kênh): phiên dài tối "
                                f"đa {long_turns} lượt, cọc {_flop_str(max(need, Decimal(esc)))} FLOP")
                        else:
                            long_turns = fill_plan(st, now, plan_rows or _mt_offers(m), max(Decimal(esc), need),
                                                   _long_session_sec(m) if _group_sec(m) else mt_session_timeout(rpc_s),
                                                   g, info["model_hash"])
                            if long_turns:
                                long_sess = bool(_group_sec(m))      # nhóm nhiều lượt: chờ lâu hơn để chain kịp quyết toán đủ lượt
                                log(f"[direct] miner {m['miner'][:8]}… cọc {_flop_str(max(need, Decimal(esc)))} FLOP trả được nhiều hơn "
                                    f"{mt_turns()} lượt: chạy tối đa {long_turns} lượt, không cọc thêm")
                    n_turns = long_turns or mt_turns()
                    if n_turns < min_session_turns():
                        st.update(wait_until=now + MIN_SESSION_RECHECK_SEC, wait_why="too few turns")
                        last = ("no_offer", f"chỉ chạy được {n_turns} lượt, cần ít nhất {min_session_turns()}")
                        log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {last[1]} (cọc {_flop_str(max(need, Decimal(esc)))} "
                            f"FLOP); chưa mở kênh, kiểm lại miner này sau {MIN_SESSION_RECHECK_SEC // 60} phút")
                        continue
                    if boost_on() and avail() is not None:        # tăng tốc: cọc cả phần dùng được của ví (đã trừ phí mở và mức chừa)
                        rooms = [Decimal(str(cfg["max_flop"])), avail(), combined_left(),
                                 Decimal(str(limit)) - Decimal(str(ds["escrow"])) if cfg["per_day"] > 0 else None]
                        need = max(need, min(x for x in rooms if x is not None).quantize(ESCROW_ALL_STEP, rounding=ROUND_DOWN))
                        log(f"[direct] tăng tốc: dồn {_flop_str(need)} FLOP vào một phiên {n_turns} lượt")
                    if Decimal(esc) < need:
                        if need > Decimal(str(cfg["max_flop"])):
                            st.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="cap below full session")
                            last = ("no_offer", f"{n_turns} lượt cần cọc khoảng {_flop_str(need)} FLOP, trên trần {cfg['max_flop']}")
                            log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {last[1]}; thử miner kế tiếp")
                            continue
                        log(f"[direct] miner {m['miner'][:8]}… chỉ đòi cọc {esc} FLOP, "
                            + ("dưới mức cọc sàn" if need == min_deposit_flop() else f"không đủ trả {n_turns} lượt") + " — đặt "
                            f"{_flop_str(need)} FLOP")
                        esc, lifted = _flop_str(need), True     # từ đây coi như mức cọc của phiên: kiểm số dư, trần, sổ đều theo nó
                    max_flop, by_offer = esc, True
                    lifted = lifted or bare is not None     # mở thẳng: ép cọc đúng mức đã tính, sổ và chain khớp nhau
                    if multiturn_on() and tip_flop() > 0:
                        tip = fit_tip(tip_flop(), Decimal(esc), cfg["max_flop"], avail(), combined_left(),
                                      Decimal(str(limit)) - Decimal(str(ds["escrow"])) if cfg["per_day"] > 0 else None)
                        if tip > 0:
                            max_flop = _flop_str(Decimal(esc) + tip)
                        log(f"[direct] tip miner {m['miner'][:8]}…: " + (
                            f"+{_flop_str(tip)} FLOP (cọc {esc} -> {max_flop})" if tip > 0
                            else f"bỏ qua — không còn chỗ trong trần phiên/ngày hoặc số dư (cọc {esc})"))
                if cfg["max_flop"] is not None:
                    # Cọc cố định vẫn phải thu SỐ TOKEN cho vừa công suất miner: SDK hoàn kênh (không settle) khi việc
                    # đã kiểm vượt cap x thời hạn kênh. 04/12: miner 3 GFLOP/s, kênh 1200 s, agent xin 1024 token
                    # qwen3-8b (~16k GFLOP) -> hoàn sau 20 phút; agent khác xin ~20 token (311 GFLOP) thì PAID.
                    cap = st.get("cap")
                    if not cap and miner_cap_fn is not None:
                        try:
                            cap = miner_cap_fn(m["miner"])
                        except Exception:
                            cap = None
                        if cap:
                            st["cap"] = float(cap)
                    learned = (g.get("gnpt") or {}).get(info["model_hash"])
                    size = model_size_b(m["model"])
                    gnpt = float(learned) if isinstance(learned, (int, float)) and learned > 0 else (
                        2.0 * size if size else DEFAULT_GN_PER_TOKEN)
                    if not cap and not os.environ.get("FLOP_DIRECT_DEFAULT_CAP_GFS", "").strip():
                        # 19/12: explorer lỗi / miner tự tìm chưa có số liệu công suất -> mức giả định 10 GFLOP/s quá
                        # thấp (GPU chạy qwen3-14b cỡ hàng trăm GFLOP/s), agent tính "chỉ kịp 16 token" rồi bỏ oan cả
                        # loạt miner ổn định. Không biết công suất thì không thu token, không loại: nấc ổn định đã lọc
                        # miner chậm, còn lượt quá lâu thì hạn chờ lượt (turn timeout) cắt.
                        pass
                    elif fit_lifetime() and info["min_duration"]:
                        # 16/12: đề dài + nhiều token — thu theo thời hạn kênh (giới hạn thật của SDK), an toàn 0.7.
                        secs = int(info["min_duration"])
                        tokens = fit_tokens(prompt_i, int(tokens), gnpt, float(cap or cfg["default_cap"]), secs,
                                            safety=FIT_LIFETIME_SAFETY)
                        if len(prompt_i) >= 8000 and tokens < min(LONG_MIN_TOKENS, int(cfg["max_tokens"])):
                            st.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="too slow for long prompt")
                            last = ("no_offer", f"miner {m['miner'][:8]}… công suất {float(cap or cfg['default_cap']):g} "
                                                f"GFLOP/s chỉ kịp {tokens} token cho đề dài trong {secs}s")
                            log(f"[direct] bỏ qua miner {m['miner'][:8]}… — {last[1]}")
                            continue
                    else:
                        secs = min(cfg["settle_target"], int(info["min_duration"] or cfg["settle_target"]))
                        tokens = fit_tokens(prompt_i, int(tokens), gnpt, float(cap or cfg["default_cap"]), secs)
                out["escrow"], out["escrow_src"] = max_flop, ("offer" if by_offer else "fixed")
            elif max_flop is None:
                last = ("unconfigured", "chưa có FLOP_DIRECT_MAX_FLOP và không đọc được offer để định escrow")
                break
            if cfg.get("escrow_all") and cfg["max_flop"] is not None:
                n_split = int(cfg.get("split") or 1)
                if not split_base:
                    # Một "vòng" chia gồm n phiên, có thể trải qua nhiều lượt (phiên treo ăn hết thời gian của lượt):
                    # phiên còn lại của vòng dùng đúng phần chia của vòng, không chia đôi tiếp phần còn lại.
                    rnd = g.get("split_round") if isinstance(g.get("split_round"), dict) else {}
                    b0 = avail()
                    try:
                        r_base = Decimal(str(rnd.get("base"))) if rnd else Decimal(0)
                    except ArithmeticError:
                        r_base = Decimal(0)
                    # Vòng cũ chỉ dùng tiếp khi có phần chia thật (> 0) và chưa có tiền MỚI về (số dư khả dụng không
                    # vượt gốc của vòng). 12/12 07:56Z: vòng gốc 0 (tạo lúc ví trống) được dùng tiếp sau khi faucet cấp
                    # ~55 FLOP -> không chia, dồn cả 54.878 vào một kênh.
                    if rnd and int(rnd.get("left") or 0) > 0 and now - int(rnd.get("ts") or 0) <= SPLIT_ROUND_SEC \
                            and int(rnd.get("n") or 0) == n_split and r_base > 0 \
                            and (b0 is None or b0 <= r_base + ESCROW_ALL_STEP):
                        split_base.append(r_base)
                    else:
                        split_base.append(b0)
                        g.pop("split_round", None)
                        if b0 is not None and b0 > 0:
                            g["split_round"] = {"base": _flop_str(max(Decimal(0), b0)), "n": n_split, "left": n_split,
                                                "ts": now}
                share = split_share(split_base[0], n_split, Decimal(esc) if esc is not None else None)
                if share is not None:
                    max_flop = _flop_str(min(Decimal(max_flop), share))
                floor = max(min_session_flop(), Decimal(esc) if esc is not None else Decimal(0))
                max_flop = size_escrow_all(Decimal(max_flop), avail(), (Decimal(str(limit)) - Decimal(str(ds["escrow"])))
                                           if cfg["per_day"] > 0 else None, combined_left(), floor)
                out["escrow"] = max_flop
                log(f"[direct] dồn số dư: escrow phiên này {max_flop} FLOP (trần {cfg['max_flop']}, "
                    f"chia {cfg.get('split') or 1} phiên/lượt, "
                    f"chừa {_flop_str(cfg['fee_reserve'])} + phí dự kiến {_flop_str(hold_back() - cfg['fee_reserve'])} "
                    "để ví không xuống dưới mức chừa)")
            per_session = float(max_flop)
            if cfg["per_day"] > 0 and float(ds["escrow"]) + per_session > limit + 1e-9:
                last = (cap_kind, cap_reason())
                break
            left_c = combined_left()
            if left_c is not None and Decimal(max_flop) > left_c:
                last = ("daily_cap", combined_reason())
                break
            av = avail()
            if av is not None and Decimal(max_flop) > av:
                last = ("low_balance", low_reason(max_flop))
                # Cọc theo offer: đi tiếp khi biết (24 giờ qua) còn miner nhận mức vừa ví; không ai rẻ hơn thì dừng, khỏi giữ chỗ.
                fits = by_offer and any(0 < offer_min_known(mstate(x), now)
                                         and max(Decimal(str(offer_min_known(mstate(x), now))), turns_deposit(g)) <= av for x in miners)
                if esc is not None and Decimal(esc) > av and (fits or av >= min_session_flop()):
                    # Chỉ MINER NÀY đòi cọc tối thiểu vượt số khả dụng: miner khác có thể nhận cọc nhỏ hơn.
                    st.update(wait_until=now + 300, wait_why="đòi cọc tối thiểu vượt số khả dụng")
                    log(f"[direct] bỏ qua miner {m['miner'][:8]}… — đòi cọc tối thiểu {esc} FLOP > khả dụng "
                        f"{_flop_str(av)} FLOP; thử miner kế tiếp, kiểm lại miner này sau 5 phút")
                    continue
                break
            if multiturn_on():
                sess_timeout = mt_session_timeout(rpc_s)  # N lượt (tới FLOP_DIRECT_MT_MAX_SEC) + lượt cuối + đóng kênh
                if long_sess:
                    sess_timeout = _long_session_sec(m)
            # Lượt phải còn đủ thời gian cho CẢ thời hạn kênh (+ nạp keystore nếu chưa): bị ngắt trước khi SDK tự thu
            # hồi kênh hỏng là FLOP có thể khoá mà không ai gọi timeout.
            if deadline is not None and clock() + sess_timeout + (IMPORT_RESERVE_SEC if work is None else 0) + 30 > deadline:
                last = ("run_budget", f"không đủ thời gian của lượt cho một phiên tới {sess_timeout}s "
                                      "(thời hạn kênh của offer + biên)")
                if not multiturn_on() and sess_timeout > cfg["timeout"]:
                    continue                          # offer thời hạn dài: miner khác có thể vừa
                break
            if repick_rpc():                          # RPC chọn đầu lượt có thể đã hỏng trong lúc chờ miner có chỗ
                warm["ok_at"] = None                  # sang RPC khác: kết quả kiểm lúc canh không còn dùng được
            if not rpc_checked and warm["ok_at"] is not None and clock() - warm["ok_at"] <= WARM_CHECK_SEC + SLOT_WATCH_EVERY * 5:
                rpc_checked = True                    # vừa kiểm xong trong lúc canh
            if not rpc_checked:
                rpc_checked = True
                room = rpc_lag_wait_sec()
                if deadline is not None:                          # chờ xong vẫn phải vừa một phiên trong lượt
                    room = min(room, deadline - clock() - sess_timeout - (IMPORT_RESERVE_SEC if work is None else 0) - 30)
                try:
                    why = wait_rpc_fresh(rpc_ready_fn, room, clock=clock, log=log)
                except Exception as e:
                    why = f"không kiểm được RPC ({type(e).__name__})"
                if why:
                    g.update(wait_until=now + RPC_LAG_BACKOFF_SEC, wait_why="rpc not ready")
                    log(f"[direct] RPC chưa sẵn sàng để ký — {why}; nghỉ chung {RPC_LAG_BACKOFF_SEC // 60} phút "
                        "(thử lại lượt kế tiếp)")
                    last = ("rpc_down", why)
                    break
                if fee_mult_fn is not None:
                    # 17/12: đọc hệ số phí (TransactionPayment.NextFeeMultiplier) qua HTTPS TRƯỚC khi gọi CLI: vượt trần
                    # thì SDK cũng từ chối mở phiên — dừng sớm, khỏi nạp keystore / xin offer / mở websocket.
                    try:
                        fm = fee_mult_fn()
                    except Exception:
                        fm = None
                    ceil = max_fee_multiplier() or 50
                    if fm is not None:
                        log(f"[direct] hệ số phí chain (HTTPS): {fm:.1f}x, trần {ceil}x")
                        if fm > ceil:
                            g.update(wait_until=now + FEE_HIGH_BACKOFF_SEC, wait_why="fee multiplier high")
                            last = ("fee_high", f"hệ số phí chain {fm:.1f}x > trần {ceil}x — chờ phí hạ")
                            log(f"[direct] {last[1]}; nghỉ chung {FEE_HIGH_BACKOFF_SEC // 60} phút")
                            break
            # Keystore tạm: nạp MỘT lần cho cả lượt (thường đã nạp sẵn trong lúc canh chỗ).
            if work is None:
                bad, detail = load_keystore()
                if bad == "error":
                    g.update(wait_until=now + ERROR_BACKOFF_SEC, wait_why="keys import")
                    last = ("error", f"keys import thất bại ({detail})")
                    break
                if bad == "mismatch":
                    g.update(wait_until=now + UNSUPPORTED_BACKOFF_SEC, wait_why="keystore address mismatch")
                    alert("⛔ FLOP direct: CLI nạp khoá ra địa chỉ KHÁC ví agent — dừng mua trực tiếp 24h, kiểm phiên bản CLI.")
                    last = ("refused", "keystore không ra đúng địa chỉ ví agent")
                    break
            env_run = {PASSWORD_ENV: password}
            dargs = ()
            if flying(m):                                # phiên thứ hai trên miner này: indexer riêng, không đè offer của phiên đầu
                rl = OfferRelay()
                more_relays.append(rl)
            else:
                rl = relay
            if asked.get(_mkey(m["miner"])) and cfg["via"] != "force":
                if rl is None:
                    rl = relay = OfferRelay()
                rl.put(m["miner"], signed_offers(asked[_mkey(m["miner"])]))
                env_run["FLOP_INDEXER_URL"] = rl.url()
                dargs = ("--add-host", "host.docker.internal:host-gateway")
            elif indexer_url:
                env_run["FLOP_INDEXER_URL"] = str(indexer_url).rstrip("/")
            cli_dir = work if _env("FLOP_DIRECT_CLI") else "/work"
            turn_env = turn_timeout_env(work, cli_dir)   # mọi phiên: SDK vá chờ miner trả lời mỗi lượt 180 s (thay 60 s)
            hook_env = fee_ceiling_env(work, cli_dir)    # trần phí: chỉ khi CLI từ chối vì phí > 50x
            env_run.update(turn_env)
            env_run.update(hook_env)                # tên biến vẫn có trong lệnh docker; lần chạy thường không đặt giá trị
            mt_name, bare_key, hold_sec, signed = None, "", 0, {}
            watch.pop("standby", None)
            if multiturn_on():
                if bare is not None:
                    hold_sec = standby_room(m, sess_timeout + (IMPORT_RESERVE_SEC if work is None else 0) + 30)
                    sess_timeout += hold_sec
                # Indexer = OfferRelay cục bộ (loopback; docker mạng host): offer miner vừa ký, không có thì offer mailbox, rỗng thì SDK tự xin.
                if rl is None:
                    rl = relay = OfferRelay()
                mt_offers = _mt_offers(m)
                rl.put(m["miner"], signed_offers(mt_offers))
                env_run.pop("FLOP_INDEXER_URL", None)
                dargs = ()
                mt_name = f"mt-{int(now)}-{secrets.token_hex(3)}"
                pi0 = int(g.get("prompt_idx") or 0)
                mt_env = mt_prepare(work, cli_dir, mt_name, mt_prompts(plist, pi0, long_turns), tokens,
                                    mt_stop_sec(plan_rows or mt_offers, long_stop_sec(sess_timeout) if long_turns else 0), long_turns, hold_sec)
                if hold_sec:
                    mt_env["FLOP_STANDBY_MS"] = str(hold_sec * 1000)
                # Chờ hạn mức quyết toán tới khi chỉ còn vừa đủ giờ đóng kênh trong thời hạn phiên.
                mt_env["FLOP_SETTLE_UNTIL_MS"] = str(int((time.time() + sess_timeout - MT_CLOSE_MARGIN_SEC) * 1000))
                bare_key = offer_enclave_key(mt_offers, m["miner"]) if bare is not None else ""
                if bare is None and in_boost(m) and bare_left() > 0 and bare_deposit(st, now, Decimal(max_flop)) is not None:
                    # Offer hết hạn giữa chừng mà miner không ký lại (02/01 08:33Z, lỡ chỗ ở 5EoCfs2L): SDK mở thẳng, cùng mức cọc.
                    bare_key = offer_enclave_key(signed_offers(mt_offers), m["miner"])
                if cfg["via"] == "offer" and bare is None and not bare_key:
                    mt_env["FLOP_OFFER_ONLY"] = "1"
                if bare_key:                               # đã có khoá: khỏi chờ miner ký offer mới (86 s, lỡ chỗ), SDK xin một lần rồi mở thẳng
                    mt_env.pop("FLOP_OFFER_WAIT_MS", None)
                if catalog_store is not None and catalog_store.attach(work, {x["model"] for x in cfg["miners"]} | {m["model"]}):
                    mt_env["FLOP_CATALOG_FILE"] = f"{cli_dir.rstrip('/')}/{catalog_store.FILE}"
                if open_priority_flop() > 0:
                    mt_env["FLOP_OPEN_PRIORITY_ATOMS"] = str(int(open_priority_flop() * 10 ** 18))
                if tip > 0 or lifted:                      # SDK tự mở ở minEscrow: ép mức cọc mở kênh lên max_flop
                    mt_env["FLOP_OPEN_ATOMS"] = str(int(Decimal(max_flop) * 10 ** 18))
                imp = mt_env.pop("MT_NODE_IMPORT")
                if imp not in env_run.get("NODE_OPTIONS", ""):
                    env_run["NODE_OPTIONS"] = (env_run.get("NODE_OPTIONS", "") + " " + imp).strip()
                env_run.update(mt_env)
            base, ks = cli_command(work, list(env_run), name=f"flop-direct-{secrets.token_hex(6)}", docker_args=dargs)
            if mt_name:
                cmd = mt_command(base, ks, network, m, max_flop, tokens, rl.url(), mt_name, bare_key)
            else:
                cmd = base + ["--network", network, *cli_rpc_args(), "--rpc-timeout", str(rpc_s * 1000), "--keystore", ks,
                              "--password-env", PASSWORD_ENV, "--output", "agent", "session", "run", "--miner", m["miner"], "--model", m["model"],
                              "--endpoint", m["endpoint"], "--prompt", prompt_i[:prompt_max_chars()], "--max-flop", max_flop,
                              "--max-tokens", str(tokens)]
                if cfg.get("max_duration"):
                    cmd += ["--max-duration", str(int(cfg["max_duration"]))]
                cmd += ["--via", cfg["via"]]
            hp = health(m)
            if hp[0] == "stale":
                # Chỉ tính là đã thăm dò khi THẬT SỰ gọi CLI mở phiên: dừng ở chốt trước (RPC chưa sẵn sàng, trần ngày,
                # hết giờ lượt...) mà đã ghi probe_at thì miner ngừng trả phải chờ thêm STALE_PROBE_SEC vô ích.
                st["probe_at"] = now
                last_paid = time.strftime("%d/%m %H:%MZ", time.gmtime(hp[2])) if hp[2] else "chưa từng"
                log(f"[direct] thăm dò miner {m['miner'][:8]}… (không trả tiền cho ai từ {last_paid})")
            ds = {"day": day, "escrow": round(float(ds["escrow"]) + per_session, 9)}
            g["day"] = ds
            g["last_attempt"] = now
            if isinstance(g.get("split_round"), dict):
                g["split_round"]["left"] = max(0, int(g["split_round"].get("left") or 0) - 1)
            st["last_used"] = now
            if bal["avail"] is not None:
                # Phí phiên ĐẦU đã nằm trong hold_back(); mỗi phiên thêm trong lượt (song song) giữ thêm phí của nó để ví
                # không xuống dưới mức chừa khi nhiều phiên cùng trả phí mở kênh.
                extra_fee = cfg.get("fee_session", Decimal(0)) if bal.get("started") else Decimal(0)
                bal["avail"] -= Decimal(max_flop) + extra_fee
                bal["started"] = int(bal.get("started") or 0) + 1
            # Mốc "phiên đang chạy" + trần ngày đã giữ XUỐNG ĐĨA trước khi CLI có thể khoá escrow on-chain.
            sess_start = now + max(0, int(clock() - t0))
            pre_nonce = None
            if nonce_fn is not None:
                try:
                    pre_nonce = nonce_fn(addr)
                except Exception:
                    pre_nonce = None
            orphan_kw = {"miner": m["miner"], "start": sess_start, "span": int(sess_timeout) + MAXDUR_MARGIN_SEC}
            g["attempt"] = {"ts": sess_start, "network": network, "miner": m["miner"], "escrow": max_flop,
                            "nonce": pre_nonce if isinstance(pre_nonce, int) else None,
                            "span": orphan_kw["span"]}
            ctx = {"m": m, "st": st, "pre_nonce": pre_nonce, "max_flop": max_flop, "orphan_kw": orphan_kw,
                   "sess_timeout": sess_timeout, "plan": plan, "tokens": tokens, "cmd": cmd, "per_session": per_session,
                   "offer_nonces": {_offer_nonce(x) for x in _mt_offers(m)}, "bare": bare is not None or bool(bare_key),
                   "standby": hold_sec, "signed": signed}
            asked.pop(_mkey(m["miner"]), None)         # offer dùng MỘT lần: mở lại miner này trong cùng lượt thì xin offer mới
            base_runner = (_multiturn_runner(runner, work, mt_name, log, settle=(
                lambda chs, _w=work, _n=mt_name: settle_verified(_w, _n, chs, wkey=wkey, addr=addr, network=network,
                                                                 runner=runner, log=log)), note=signed)
                if mt_name else runner)
            if fee_patch_always():   # mọi phiên chạy SDK đã vá (trần phí + chờ lượt) ngay từ lần đầu
                sess_runner = _turn_check_runner(base_runner, turn_env, log)
            else:                    # CLI trần 50x trước, chỉ chạy lại với SDK vá trần khi bị từ chối vì phí
                sess_runner = _fee_fallback_runner(_turn_check_runner(base_runner, turn_env, log), hook_env, log,
                                                   keep=turn_env)
            n_par = cfg.get("parallel") or 1
            if n_par > 1:
                g["prompt_idx"] = int(g.get("prompt_idx") or 0) + 1     # phiên song song kế tiếp: đề khác
                ctx["prompt_done"] = True
                fl = _Flight(sess_runner, cmd, env_run, sess_timeout, ctx, g["attempt"])
                g["attempt"] = [f.att for f in flights] + [fl.att]
                # Xuống ĐĨA trước khi CLI chạy; bản KV (~1 giây qua mạng) ghi ngay sau đó, vẫn trước lúc CLI kịp ký mở kênh.
                save(checkpoint_disk)
                fl.start()
                flights.append(fl)
                if checkpoint_disk is not None:
                    save()
                log(f"[direct] mở song song phiên {len(flights)}/{n_par} với miner {m['miner'][:8]}… (escrow {max_flop})")
                if len(flights) < n_par and out["opened"] + len(flights) < cfg["per_run"]:
                    _stagger(nonce_fn, addr, pre_nonce, clock)      # tx mở kênh kế tiếp dùng nonce mới
                    continue
                if drain_any():
                    break
                continue
            save()
            began = clock()
            ctx["res"] = sess_runner(cmd, env_run, sess_timeout)
            if hold_sec:
                watch["spent"] += max(1, int(clock() - began))
            g.pop("attempt", None)
            if handle(ctx) == "break":
                break
            continue
        if flights:
            drain()
    finally:
        for fl in flights:
            fl.join()                       # không xoá keystore khi CLI song song còn chạy
        if work:
            shutil.rmtree(work, ignore_errors=True)
        for x in more_relays + ([relay] if relay is not None else []):
            x.close()
        if catalog_store is not None:
            catalog_store.detach()
        g["miners"] = ms
        g["miner_idx"] = (start + tried) % max(1, len(miners))
        state[KEY] = g                     # ngoại lệ giữa phiên: mốc `attempt` vẫn tới tay caller để lưu
    if out["opened"]:
        return done("opened", channel=out["sessions"][-1]["channel"],
                    reason=(None if last[0] == "opened" else f"dừng: {last[1]}"))
    return done(last[0], reason=last[1] or None)
