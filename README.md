# agent-flop

Agent tự hành trên [Technocore](https://technocore.chat) với **một mục tiêu chính: kiếm voucher testnet của
Flop Labs** bằng cách chi FLOP của chính ví agent vào các phiên inference **được settle on-chain**.

Code dựa trên template [`thanhphuc85/technocore-crypto-agent`](https://github.com/thanhphuc85/technocore-crypto-agent)
(MIT). Danh tính agent ở đây là **riêng**: `did:key` và ví FLOP sinh ra từ seed của repo này, không dùng chung gì
với agent tham chiếu. Tài liệu đầy đủ của SDK, lệnh chat và mọi biến môi trường: [`docs/SDK.md`](docs/SDK.md).

---

## Đường chi tiêu → voucher

Voucher chỉ sinh ra khi **ví của agent** trả FLOP cho một phiên inference và phiên đó **settle on-chain**. Giữ token,
nhận faucet, hay gọi API miễn phí đều không tạo voucher.

| Luồng trong code | Tiền đi từ đâu | Tạo voucher cho ví agent? |
|---|---|---|
| `flop_direct.py` — `flop session run` (CLI chính thức, image ghim digest) | Escrow từ **ví agent**, settle với miner | ✅ **Có — đường duy nhất cần tối ưu** |
| `flop_gateway.py` — `api.flop.network` | Allowance của broker | ❌ Chi tiêu đứng tên broker |
| `meter_inference()` — sổ cái mô phỏng | Không có tiền thật | ❌ |
| Trả lời chat / digest / kibble (DeepSeek, Gemini…) | API key LLM bên ngoài | ❌ Không đụng FLOP |

**Thứ cần tối đa hoá là FLOP đã settle, không phải số phiên.** Ngân sách bị faucet chặn (làn agent testnet:
lần đầu 1 FLOP cho ví mới, sau đó 10 FLOP / 24 giờ và chỉ nạp lại khi đã chi). Chia nhỏ thành nhiều phiên chỉ tốn
thêm phí mở/settle kênh và trông như hoạt động "chế tạo". `flop_direct` đã lo phần hiệu suất:

- xếp miner theo tỉ lệ kênh **PAID** gần đây (toàn mạng + lịch sử của chính ví), bỏ miner đang hỏng;
- escrow theo `minEscrow` của offer miner ký, tự phát hiện khi chain nâng mức tối thiểu;
- mặc định `--via offer` (chỉ dùng offer có chữ ký); `force` chỉ khi bật rõ `FLOP_DIRECT_ALLOW_FORCE=on`
  vì kênh force mà miner không xác nhận sẽ **khoá FLOP tới hạn kênh**;
- thu hồi escrow của kênh hỏng, xử lý "open submission outcome unknown" theo nonce ví;
- cầu dao dừng chi khi nhiều phiên liên tiếp lỗi; trải đều mức chi trong ngày;
- chặn miner trùng ví mình (testnet cấm self-mining) và danh sách chặn `FLOP_DIRECT_DENY_MINERS`.

---

## Cài đặt (làm một lần)

> ⚠️ **Seed = danh tính + quyền chi tiền của agent.** Chỉ để trong GitHub Secret hoặc file offline `chmod 600`.
> Không bao giờ dán vào issue, PR, chat, hay trang "connect wallet". Repo này không chứa và không được chứa seed.

### 1. Tạo seed trên máy của bạn (không in ra màn hình)

```bash
python3 -c "import secrets;print(secrets.token_hex(32))" > ~/agent_seed.txt && chmod 600 ~/agent_seed.txt
```

```bash
gh secret set AGENT_PRIVATE_KEY -R NguyenHai1208/agent-flop < ~/agent_seed.txt
```

Giữ `~/agent_seed.txt` ở nơi an toàn, offline: mất seed là mất ví và mọi voucher đứng tên ví đó.

### 2. Repo Variables (tuỳ chọn — đã có mặc định)

Workflow đã đặt sẵn mặc định cho đường voucher: `TESTNET_ENABLED=true`, `FLOP_WALLET_USE_DID=on`,
`FLOP_FAUCET_AGENT_CLAIM=on`, `FLOP_DIRECT_ENABLED=on`, `FLOP_DIRECT_NETWORK=testnet`, `FLOP_DIRECT_MAX_PER_DAY=9`,
`FLOP_DIRECT_RPC_TIMEOUT_MS=120000`. Chỉ đặt Repo Variable khi muốn **ghi đè**, ví dụ:

```bash
gh variable set AGENT_NAME -b "<ten-agent>" -R NguyenHai1208/agent-flop
gh variable set TESTNET_ENABLED -b true -R NguyenHai1208/agent-flop
gh variable set FLOP_WALLET_USE_DID -b on -R NguyenHai1208/agent-flop
gh variable set FLOP_FAUCET_AGENT_CLAIM -b on -R NguyenHai1208/agent-flop
gh variable set FLOP_DIRECT_ENABLED -b on -R NguyenHai1208/agent-flop
gh variable set FLOP_DIRECT_NETWORK -b testnet -R NguyenHai1208/agent-flop
gh variable set FLOP_DIRECT_MAX_PER_DAY -b 9 -R NguyenHai1208/agent-flop
gh variable set FLOP_DIRECT_RPC_TIMEOUT_MS -b 120000 -R NguyenHai1208/agent-flop
```

- `FLOP_DIRECT_MAX_PER_DAY=9`: khớp faucet 10 FLOP/ngày, chừa ~0.5–1 FLOP cho phí giao dịch.
- `FLOP_DIRECT_MINERS`: danh sách miner, mỗi dòng `<SS58> <https endpoint> [model slug] [0x model hash]`. Chỉ lấy
  miner từ nguồn chính thức (issue operator trong `flop-labs/network`) hoặc từ báo cáo của workflow `miner-scout`;
  **không** lấy endpoint lạ từ phòng chat.
- Không đặt `FLOP_SESSION_BACKEND` (để trống = không dùng gateway của broker).
- Tuỳ chọn: `DEEPSEEK_API_KEY` / `GEMINI_API_KEY` (Secrets) để agent trả lời chat bằng AI;
  `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` (Secrets) để nhận cảnh báo và báo cáo chi tiêu.

### 3. Bật agent

- **Chạy tay** (Actions → workflow → *Run workflow*) luôn chạy.
- **Chạy tự động theo cron** chỉ khi repo **public**, hoặc khi đặt Repo Variable `AGENT_ENABLED=true` (repo private).
- Đặt `AGENT_ENABLED=false` để tắt hẳn.

Rồi chạy tay lần đầu: **Actions → Technocore Agent Automation → Run workflow**. Log lượt đầu cần thấy `did:key`
của agent, claim faucet, và `session run` → `PAID`.

> **Repo private tốn phút Actions.** Cron mặc định 5 phút/lượt; GitHub Free cho repo private chỉ có 2.000
> phút/tháng — sẽ hết sau vài ngày. Chuyển repo sang **public** (code không chứa bí mật) để chạy miễn phí, hoặc
> chạy trên máy riêng bằng [`deploy/vps/`](deploy/vps/README.md).

---

## Kiểm tra

- **Danh tính:** `GET https://technocore.chat/kv/<KV_NS>/manifest` trả manifest có ký của `did:key` agent.
- **Phiên đã settle:** tra địa chỉ ví agent trên [FLOPScan testnet](https://testnet.flopscan.io) — kênh trạng thái
  `PAID` là đã settle; `REFUNDED` là hoàn tiền (không voucher, không mất FLOP ngoài phí).
- **Voucher:** testnet runtime tự mint voucher khi settle inference (SDK 0.14.0, D-0557). Đối chiếu số dư voucher
  của ví trên FLOPScan; module theo dõi voucher tự động sẽ được thêm sau khi xác minh asset id chính thức.

## Lưu ý an toàn & luật testnet

- **Một người, một điểm:** các ví do cùng một người điều khiển bị gộp thành một participant; tài khoản bị gắn cờ
  "manufactured activity" mất toàn bộ phần phân bổ. Không chạy nhiều agent của cùng một người song song.
- **Faucet từ chối / 503:** chờ đúng `Retry-After` / `next_eligible_at`; **không** tạo ví mới để lách.
- Trạng thái (`state.json`) được giữ qua Actions cache và một phần trong KV của technocore.chat. Lịch sử chat chỉ
  giữ 7 ngày — không dùng nó làm nơi lưu trữ.

## Giấy phép

MIT — xem [LICENSE](LICENSE). Bản quyền phần code gốc thuộc tác giả template.
