"""Chặn MẠNG THẬT trong mọi test.

CI chạy với GITHUB_REPOSITORY của repo chủ -> KV_NS = namespace THẬT của agent. Test nào lỡ
gọi main() mà không stub hết đường mạng sẽ ghi đè KV thật (đã xảy ra: sổ cái rỗng ký bằng
khoá test đè lên `token_ledger` mỗi lần CI chạy -> runner thật báo "bỏ qua sổ KV không có
chữ ký hợp lệ"). Test cần mạng phải tự giả `requests` (monkeypatch) — gọi lọt ra ngoài sẽ
nhận ConnectionError (là RequestException, nên code xử lý như mất mạng bình thường).
"""
import socket

import pytest
import requests

_LOCAL = {"localhost", "127.0.0.1", "::1"}


def _blocked_request(self, method, url, *a, **k):
    raise requests.ConnectionError(f"test không được gọi mạng thật: {method} {url}")


@pytest.fixture(autouse=True)
def _no_real_network(monkeypatch):
    monkeypatch.setattr(requests.Session, "request", _blocked_request)
    real_gai = socket.getaddrinfo

    def guarded_gai(host, *a, **k):                 # lưới thứ 2: urllib / socket trực tiếp
        if host not in _LOCAL:
            raise OSError(f"test không được phân giải mạng thật: {host}")
        return real_gai(host, *a, **k)

    monkeypatch.setattr(socket, "getaddrinfo", guarded_gai)


@pytest.fixture(autouse=True)
def _isolated_state_files(monkeypatch, tmp_path):
    """File trạng thái mặc định (state.json, flop_pacer.json) nằm ở thư mục làm việc = repo. Test
    nào lỡ ghi (vd persist sổ cái -> bản sao state.json; metering -> pacer) sẽ để lại file thật
    trong repo. Mặc định trỏ chúng vào thư mục tạm; test tự đặt đường dẫn riêng vẫn ghi đè được."""
    monkeypatch.setenv("FLOP_PACER_FILE", str(tmp_path / "flop_pacer.json"))
    import agent_cron
    monkeypatch.setattr(agent_cron, "STATE_FILE", str(tmp_path / "state.json"))
    # main() đặt mốc ngân sách thời gian của lượt vào biến toàn cục -> không để rò sang test sau.
    monkeypatch.setattr(agent_cron, "_RUN_STARTED", None)
    # Provider LLM bị đánh dấu hỏng (401/402) trong một test không được rò sang test sau.
    monkeypatch.setattr(agent_cron, "_llm_dead", {})
    monkeypatch.setattr(agent_cron, "_llm_paid", {})


@pytest.fixture(autouse=True)
def _fresh_direct_rpc(monkeypatch):
    """Mạng thật bị chặn trong test: coi RPC mua trực tiếp là đủ mới (test riêng kiểm phần kiểm tra này)."""
    import agent_cron
    monkeypatch.setattr(agent_cron, "direct_rpc_not_ready", lambda call: "")
    monkeypatch.setattr(agent_cron, "direct_rpc_genesis_bad", lambda call, genesis: "")   # test riêng kiểm genesis
    monkeypatch.setattr(agent_cron, "direct_miner_ready", lambda m, testnet: "")    # miner luôn "sẵn sàng" trong test
    monkeypatch.setattr(agent_cron, "EXPLORER_RETRY_PAUSE", 0)          # thử lại explorer không ngủ trong test
    monkeypatch.setattr(agent_cron, "_EXPLORER_DOWN", {})               # explorer "đang lỗi" không rò sang test sau
    monkeypatch.setattr(agent_cron, "_EXPLORER_FAILS", {}, raising=False)


@pytest.fixture(autouse=True)
def _quality_gate_off(monkeypatch):
    """Cổng chất lượng miner (50 kênh hoàn tất, >= 90% PAID…) cần dữ liệu explorer lớn mà fixture cũ không có: tắt mặc
    định trong test; test riêng của cổng tự bật lại (FLOP_DIRECT_QUALITY_GATE=on)."""
    monkeypatch.setenv("FLOP_DIRECT_QUALITY_GATE", "off")


@pytest.fixture(autouse=True)
def _short_prompts_by_default(monkeypatch):
    """Đề dài ~3 000 từ (long_prompts) đổi số token/miner được chọn trong các test cũ: tắt mặc định; test riêng bật lại."""
    monkeypatch.setenv("FLOP_DIRECT_LONG_PROMPTS", "off")


@pytest.fixture(autouse=True)
def _single_turn_by_default(monkeypatch):
    """Kênh nhiều lượt (flop launch) đổi lệnh CLI mà các test cũ kiểm: tắt mặc định; test riêng bật lại."""
    monkeypatch.setenv("FLOP_DIRECT_MULTITURN", "off")
    monkeypatch.setenv("FLOP_DIRECT_SELECT", "network")       # chọn miner theo kết quả của ví: test riêng bật lại
    monkeypatch.setenv("FLOP_DIRECT_RECOVER", "1")           # gửi timeout lấy lại cọc: mặc định tắt (phí cao), test cũ bật


@pytest.fixture(autouse=True)
def _no_real_docker(monkeypatch, tmp_path_factory):
    """Runner CI có docker thật: container đi thẳng ra mạng, lọt qua _no_real_network (22/12: 9 test đọc công suất miner
    từ chain THẬT nên đỏ trên CI mà xanh ở máy không có docker). Coi như không cài docker, trừ docker giả của test."""
    import os
    import shutil
    import subprocess
    tmp_root = str(tmp_path_factory.getbasetemp())

    class _Popen(subprocess.Popen):
        def __init__(self, args, *a, **k):
            exe = args[0] if isinstance(args, (list, tuple)) and args else ""
            if os.path.basename(str(exe)) == "docker":
                found = shutil.which(str(exe), path=(k.get("env") or os.environ).get("PATH"))
                if not (found and found.startswith(tmp_root)):
                    raise FileNotFoundError(2, "test không được chạy docker thật", "docker")
            super().__init__(args, *a, **k)

    monkeypatch.setattr(subprocess, "Popen", _Popen)
