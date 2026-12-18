"""Xếp hạng miner theo bảng công khai của SilkNodes (flop.silknodes.io/miners) — CHỈ ĐỌC trang HTML.

API của SilkNodes ghi rõ "this API is for Hotspot's own pages" nên không gọi API; chỉ đọc trang công khai, mỗi
SILK_EVERY_SEC một lần (không phải trước mỗi phiên). Trang chỉ hiển thị 10 miner mỗi cách sắp xếp, nên đọc vài cách
(theo tiền được trả, theo Gₙ/giờ, theo số agent) rồi gộp lại.

Số liệu đọc được: Gₙ/giờ (khối lượng tính toán, đại diện tốc độ), FLOP được trả 24h, số agent đã trả, số phiên 24h.
Trang KHÔNG có tỉ lệ settle / timeout / độ trễ / cọc tối thiểu -> không suy diễn những số đó.
Agent chỉ mở phiên trực tiếp với miner có endpoint trong FLOP_DIRECT_MINERS, nên chỉ chọn trong danh sách đó.
"""
import html as _html
import re

SILK_BASE = "https://flop.silknodes.io/miners"
SILK_SORTS = ("gn", "paid", "agents")
SILK_EVERY_SEC = 4 * 3600
SILK_RETRY_SEC = 1800          # đọc lỗi: thử lại sau chừng này, giữ danh sách cũ
SILK_MIN_SESSIONS = 1000       # phiên 24h tối thiểu để coi là ổn định
SILK_MIN_AGENT_SHARE = 0.80    # agent khác nhau / phiên: thấp = ít người dùng lặp lại nhiều lần
SILK_TOP = 20

_ADDR = r"5[1-9A-HJ-NP-Za-km-z]{47}"


def _text(cell: str) -> str:
    return re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", cell))).strip()


def _num(s: str):
    """'217M' -> 217e6, '39,200' -> 39200, '9.1' -> 9.1; không đọc được -> None."""
    m = re.match(r"([\d.,]+)\s*([KMBkmb])?", s or "")
    if not m:
        return None
    try:
        v = float(m.group(1).replace(",", ""))
    except ValueError:
        return None
    return v * {"k": 1e3, "m": 1e6, "b": 1e9}.get((m.group(2) or "").lower(), 1)


def parse_rows(page: str) -> list:
    """Các hàng bảng miner -> [{"miner", "gn_h", "paid", "agents", "sessions"}]. Cột tìm theo tiêu đề, thiếu -> None."""
    heads = [_text(x) for x in re.findall(r"<th[^>]*>(.*?)</th>", page or "", re.S)]

    def col(prefix):
        return next((i for i, h in enumerate(heads) if h.lower().startswith(prefix)), None)
    i_gn, i_paid, i_ag = col("gₙ per hour"), col("paid 24h"), col("agents")
    out = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", page or "", re.S):
        ad = re.search(r'href="/miners/(' + _ADDR + ')"', tr)
        cells = [_text(c) for c in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
        if not ad or not cells:
            continue
        def cell(i):
            return cells[i] if i is not None and 0 <= i < len(cells) else ""
        ag = re.match(r"([\d,]+)\s+([\d,]+)\s+sessions", cell(i_ag))
        out.append({"miner": ad.group(1), "gn_h": _num(cell(i_gn)), "paid": _num(cell(i_paid)),
                    "agents": _num(ag.group(1)) if ag else None, "sessions": _num(ag.group(2)) if ag else None})
    return out


def merge(pages: list) -> dict:
    """Gộp hàng của nhiều cách sắp xếp -> {miner: hàng} (giữ số liệu đầy đủ nhất)."""
    rows = {}
    for page in pages:
        for r in parse_rows(page):
            cur = rows.get(r["miner"])
            if cur is None or sum(v is not None for v in r.values()) > sum(v is not None for v in cur.values()):
                rows[r["miner"]] = r
    return rows


def select(rows: dict, configured: list, fallback: list, top: int = SILK_TOP) -> list:
    """Tối đa `top` tiền tố miner (8 ký tự): miner SilkNodes CÓ trong danh sách cấu hình (có endpoint), đủ ổn định
    (>= SILK_MIN_SESSIONS phiên 24h, agent/phiên >= SILK_MIN_AGENT_SHARE), xếp theo Gₙ/giờ; thiếu thì thêm từ
    `fallback` (danh sách tay) theo thứ tự. Không hạ tiêu chuẩn để ép đủ — fallback là danh sách người đã duyệt."""
    conf = {a[:8]: a for a in configured}
    ok = []
    for r in rows.values():
        k = r["miner"][:8]
        if k not in conf or not r.get("sessions") or not r.get("gn_h"):
            continue
        if r["sessions"] < SILK_MIN_SESSIONS or (r.get("agents") or 0) / r["sessions"] < SILK_MIN_AGENT_SHARE:
            continue
        ok.append(r)
    ok.sort(key=lambda r: (-r["gn_h"], -(r.get("paid") or 0)))
    out = [r["miner"][:8] for r in ok][:top]
    for f in fallback:
        if len(out) >= top:
            break
        if f[:8] not in out:
            out.append(f[:8])
    return out
