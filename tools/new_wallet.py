"""Tạo VÍ FLOP MỚI cho agent (bỏ ví cũ) — chạy trên máy nhà, seed KHÔNG bao giờ đi qua chat hay repo.

1. Sinh seed ngẫu nhiên 32 byte (ed25519) bằng `secrets` của hệ điều hành.
2. Chép seed vào CLIPBOARD (Windows: clip.exe) — không in ra màn hình (tránh lộ khi chụp màn hình).
   Bạn dán nó vào GitHub Secret FLOP_WALLET_SEED_HEX (và một chỗ cất riêng của bạn).
3. Bạn dán lại seed (ô ẩn) để kiểm tra đã chép đúng.
4. Ký sẵn 90 ngày xin faucet cho ví mới (file cũ được đổi tên làm bản lưu), rồi xoá clipboard.

Agent trên GitHub: secret FLOP_WALLET_SEED_HEX THẮNG khoá DID -> lượt kế tiếp dùng ví mới, tự bỏ trạng thái ví cũ.
Danh tính agent (AGENT_PRIVATE_KEY / DID) KHÔNG đổi.
"""
import getpass
import json
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # noqa: E402

import flop_agent_claim as fac  # noqa: E402
import flop_gateway  # noqa: E402
import presign_faucet as pf  # noqa: E402
from claim_faucet import http_get, read_seed  # noqa: E402

SECRETS_URL = "https://github.com/NguyenHai1208/agent-flop/settings/secrets/actions"


def to_clipboard(text: str) -> bool:
    try:
        r = subprocess.run(["clip"], input=text.encode("ascii"), timeout=10)
        return r.returncode == 0
    except Exception:
        return False


def presign(key, addr: str, out: Path, days: int = 90, get=http_get, now=None) -> int:
    status, chain = get(f"{fac.base_url()}/chain")
    gen = str((chain or {}).get("genesisHash") or "").lower() if isinstance(chain, dict) else ""
    if status != 200 or (chain or {}).get("network") != "testnet" or gen != fac.expected_genesis():
        print(f"Faucet /chain không khớp testnet ({status}) — chưa ký sẵn được. Chạy lại sau: "
              f"python tools\\presign_faucet.py --expect {addr}")
        return 0
    t0 = time.time() if now is None else now
    start = time.strftime("%Y-%m-%d", time.gmtime(t0))
    times = [t for t in pf.slot_times(start, days, pf.DEFAULT_SLOTS) if t >= t0 - 86400]
    doc = pf.build(key, addr, gen, times)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        try:
            old = json.loads(out.read_text(encoding="utf-8")).get("address") or "cu"
        except Exception:
            old = "cu"
        if old != addr:
            bak = out.with_name(f"{out.stem}.{old[:8]}.old.json")
            os.replace(out, bak)
            print(f"File chữ ký ví cũ đổi tên thành {bak.name} (không còn được gửi).")
    tmp = out.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, indent=1), encoding="utf-8")
    os.replace(tmp, out)
    print(f"Đã ký sẵn {len(doc['claims'])} yêu cầu faucet cho ví mới ({days} ngày). Lịch chạy sẵn trên máy tự dùng file này.")
    return len(doc["claims"])


def main(argv=None, *, prompt=getpass.getpass, confirm=input, clip=to_clipboard, get=http_get, now=None) -> int:
    out = pf.DEFAULT_DIR / "faucet_presigned.json"
    seed = secrets.token_bytes(32)
    key = Ed25519PrivateKey.from_private_bytes(seed)
    addr = flop_gateway.wallet_address(key)
    hexseed = seed.hex()
    print("=" * 64)
    print(f"VÍ MỚI: {addr}")
    print("=" * 64)
    if clip(hexseed):
        print("Seed (64 ký tự hex) đã được CHÉP VÀO CLIPBOARD — không hiện ra màn hình.")
    else:
        print("Không chép được vào clipboard. Seed ở dòng dưới — KHÔNG chụp màn hình / gửi cho ai:")
        print(hexseed)
    print()
    print("Làm ngay 2 việc:")
    print(f"  1) Mở {SECRETS_URL}")
    print("     -> New repository secret -> Name: FLOP_WALLET_SEED_HEX -> Secret: chuột phải/Ctrl+V -> Add secret")
    print("  2) Dán seed vào một chỗ cất RIÊNG của bạn (trình quản lý mật khẩu...). GitHub không cho xem lại secret.")
    confirm("Xong cả 2 việc thì nhấn Enter… ")
    print("Kiểm tra: dán lại seed (chuột phải) — sẽ không hiện ra.")
    k2 = read_seed(prompt)
    if k2 is None or flop_gateway.wallet_address(k2) != addr:
        print("Seed dán lại KHÔNG khớp ví mới. Chạy lại script (sẽ tạo ví khác) và nhớ sửa secret theo ví đó.")
        return 1
    presign(key, addr, out, get=get, now=now)
    (pf.DEFAULT_DIR / "wallet_address.txt").write_text(addr + "\n", encoding="utf-8")
    clip("")
    key = k2 = seed = hexseed = None
    print()
    print(f"HOÀN TẤT. Ví mới: {addr}  (đã lưu ở {pf.DEFAULT_DIR / 'wallet_address.txt'}, clipboard đã xoá).")
    print("Agent dùng ví mới từ lượt chạy kế tiếp (5 phút) và tự xin 1 FLOP lần đầu cho ví này.")
    return 0


if __name__ == "__main__":
    code = main()
    try:
        input("Nhấn Enter để đóng…")
    except EOFError:
        pass
    sys.exit(code)
