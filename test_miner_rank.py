"""tools/miner_rank.size_stats: đếm kênh PAID ở đúng cỡ escrow trong cửa sổ, agent khác, kết cục gần nhất."""
import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location("miner_rank", Path(__file__).parent / "tools" / "miner_rank.py")
mr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mr)

P = 10 ** 18
NOW = 1_796_000_000
A1 = "5Hmtfq6pvbGLQnjmrcTuQX87anHmXKsS464Y7vAUBBJmhj9y"
A2 = "5Fs8Yr6E34egZvC2j8kVzwnWxQzKVpP4QBEXYWDfQBi6oms2"


def _ch(ago_s, escrow, status, agent=A1):
    return {"openedAt": (NOW - ago_s) * 1000, "escrow": str(int(escrow * P)), "paymentStatus": status, "agent": agent}


def test_counts_only_the_wallet_size_inside_the_window():
    rows = [_ch(600, 0.5, "PAID"), _ch(1200, 0.45, "PAID", A2), _ch(1800, 0.5, "REFUNDED"),
            _ch(900, 5, "PAID"), _ch(90_000, 0.5, "PAID"), _ch(300, 0.1, "PAID")]
    s = mr.size_stats(rows, NOW, 0.5, 86400)
    assert (s["paid"], s["decided"], s["agents"], s["all"], s["all_paid"]) == (2, 3, 2, 5, 4)
    assert s["latest"] is True and abs(s["ratio"] - 2 / 3) < 1e-9


def test_own_wallet_is_not_an_other_agent_and_open_channels_are_undecided():
    me = mr.ms.ss58_pubkey(A1)
    rows = [_ch(600, 0.5, "PAID", A1), _ch(60, 0.5, "LOCKED", A2)]
    s = mr.size_stats(rows, NOW, 0.5, 86400, self_pub=me)
    assert s["agents"] == 0 and s["paid"] == 1 and s["decided"] == 1


def test_bad_rows_are_ignored():
    assert mr.size_stats([{"openedAt": "x"}, None and {}, {}], NOW, 0.5, 86400)["all"] == 0
