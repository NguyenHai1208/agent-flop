#!/usr/bin/env node
// "Agent" giả cho `flop launch claude --pay wallet`: CLI mở MỘT kênh trực tiếp (LongSession của SDK) tới miner đã
// chọn, dựng proxy cục bộ rồi chạy lệnh `claude` với ANTHROPIC_BASE_URL/ANTHROPIC_AUTH_TOKEN trỏ vào proxy đó.
// Script này đứng tên `claude` trên PATH: gửi N lượt /v1/chat/completions nối tiếp (ngữ cảnh liên tục) qua proxy,
// rồi thoát để CLI đóng kênh và settle. Không đọc bí mật nào ngoài token proxy cục bộ CLI cấp cho tiến trình con.
import fs from "node:fs";
import http from "node:http";

// `flop launch` chỉ chuyển cho tiến trình con các biến trong danh sách cho phép (FLOP_MT_* bị bỏ): agent Python ghi
// cấu hình vào $HOME/mt.json. Biến môi trường chỉ còn là dự phòng (chạy tay).
let cfg = {};
try {
  cfg = JSON.parse(fs.readFileSync(`${process.env.HOME || "."}/mt.json`, "utf8")) || {};
} catch (e) {
  cfg = {};
}
const pick = (key, envName, dflt) => String(cfg[key] ?? process.env[envName] ?? dflt);
const base = (process.env.ANTHROPIC_BASE_URL || "").replace(/\/$/, "");
const token = process.env.ANTHROPIC_AUTH_TOKEN || "";
const model = process.env.ANTHROPIC_MODEL || "";
const turns = Math.max(1, Math.min(200, parseInt(pick("turns", "FLOP_MT_TURNS", "10"), 10) || 10));
// CLI tự đặt CLAUDE_CODE_MAX_OUTPUT_TOKENS = mức model/kênh cho phép: không xin quá mức đó (proxy từ chối HTTP 400).
const capTokens = parseInt(process.env.CLAUDE_CODE_MAX_OUTPUT_TOKENS || "0", 10) || 8192;
const maxTokens = Math.max(16, Math.min(8192, capTokens, parseInt(pick("max_tokens", "FLOP_MT_MAX_TOKENS", "1024"), 10) || 1024));
const ctxChars = Math.max(4000, Math.min(200000, parseInt(pick("ctx_chars", "FLOP_MT_CTX_CHARS", "16000"), 10) || 16000));
// Số lượt trước (câu trả lời) tối đa giữ trong đề: lượt 5 mang cả 4 lượt trước -> miner prefill lâu, dễ quá hạn (19/12).
const keepTurns = Math.max(1, Math.min(50, parseInt(pick("keep_turns", "FLOP_MT_KEEP_TURNS", "2"), 10) || 2));
const turnMs = Math.max(30000, Math.min(2700000, parseInt(pick("turn_ms", "FLOP_MT_TURN_MS", "600000"), 10) || 600000));
const promptsFile = pick("prompts", "FLOP_MT_PROMPTS", "");
// Không bắt đầu lượt mới sau chừng này giây: quá hạn kênh (offer ~1200 block) thì SDK mở kênh MỚI để chạy tiếp.
const maxSec = Math.max(60, Math.min(7200, parseInt(pick("max_sec", "FLOP_MT_MAX_SEC", "1200"), 10) || 1200));
// Phiên kéo dài ít nhất chừng này giây: lượt i không bắt đầu trước started + i/turns của khoảng đó, xong sớm thì chờ nốt
// rồi mới thoát (thoát = CLI đóng kênh). Miner chậm hơn nhịp này thì không chờ gì.
const minSec = Math.min(maxSec, Math.max(0, parseInt(pick("min_sec", "FLOP_MT_MIN_SEC", "0"), 10) || 0));
// Miner chậm dần thì dễ cắt lượt kế tiếp, mà một lượt bị cắt là cả kênh không được trả: thôi nhận lượt để CLI đóng kênh, lấy
// phần đã chạy. Thôi khi một lượt quá slowMax giây, hoặc lượt thứ HAI quá slowSec. Lượt 1 gồm cả lúc mở kênh nên không xét.
const slowSec = Math.max(0, parseInt(pick("slow_sec", "FLOP_MT_SLOW_SEC", "0"), 10) || 0);
const slowMax = Math.max(slowSec, parseInt(pick("slow_max_sec", "FLOP_MT_SLOW_MAX_SEC", "0"), 10) || 0);
// Khởi động dần: vài lượt đầu chỉ gửi phần đầu của đề (cỡ ký tự tăng dần), rồi mới gửi cả đề. 30/12: miner đang đông quá giờ
// ngay lượt 1 với đề 120 KB -> 0 lượt, kẹt 4,97 FLOP. Có một lượt xong thì kênh mới đóng và quyết toán được. Lượt vừa rồi quá
// slowMax/2 giây thì giữ nguyên cỡ đề, chưa tăng (lượt 1 gồm cả lúc mở kênh nên không xét).
const warmup = (Array.isArray(cfg.warmup) ? cfg.warmup : []).map(Number).filter((n) => n >= 1000);
const started = Date.now();
const until = (sec) => new Promise((r) => setTimeout(r, Math.max(0, started + sec * 1000 - Date.now())));

function out(obj) {
  process.stdout.write(JSON.stringify({ mt: 1, ...obj }) + "\n");
}

let prompts = [];
try {
  if (promptsFile) prompts = JSON.parse(fs.readFileSync(promptsFile, "utf8"));
} catch (e) {
  out({ ev: "warn", msg: `prompts file: ${e.message}` });
}
if (!Array.isArray(prompts) || prompts.length === 0) {
  prompts = ["Write a detailed technical report on distributed inference networks: architecture, verification, payments, and failure modes."];
}

const FOLLOW = [
  "Continue the report. Expand the next section in much more depth, with concrete examples, numbers and edge cases.",
  "Go deeper on the weakest part of your previous answer. Add a worked example step by step.",
  "Now write the next section. Include a comparison table in prose form and discuss trade-offs carefully.",
  "Critique your own analysis so far, list its gaps, then fill each gap with a thorough explanation.",
  "Continue with the following section. Add implementation details, pseudo-code described in words, and testing strategy.",
  "Summarize everything so far in a long structured recap, then extend it with three new detailed scenarios.",
];

function trim(history) {
  // Luôn giữ: tin đầu (đề bài), câu trả lời GẦN NHẤT (cắt bớt nếu cần) và câu hỏi MỚI; rồi thêm các cặp cũ hơn nếu còn
  // chỗ trong ctxChars. Bản cũ bỏ cả câu hỏi mới khi đề + câu trả lời đã vượt ctxChars -> mọi lượt sau gửi lại y hệt
  // lượt 1, proxy trả bản cũ trong 0 giây (18/12: "10 lượt" mà miner chỉ chạy 1).
  if (history.length <= 2) return history;
  const first = history[0];
  const last = history[history.length - 1];
  const mid = history.slice(1, -1);                 // a1, u2, a2, ..., a_cuối (bắt đầu và kết thúc bằng assistant)
  let budget = ctxChars - first.content.length - last.content.length;
  const keep = [];
  let j = mid.length - 1;
  if (j >= 0) {
    const a = mid[j];
    const n = Math.min(a.content.length, Math.max(1500, budget));
    keep.unshift({ role: a.role, content: a.content.slice(0, n) });
    budget -= n;
    j -= 1;
  }
  let kept = 1;
  while (j >= 1 && kept < keepTurns) {
    const u = mid[j];
    const a = mid[j - 1];
    const need = u.content.length + a.content.length;
    if (need > budget) break;
    keep.unshift(u);
    keep.unshift(a);
    budget -= need;
    j -= 2;
    kept += 1;
  }
  return [first, ...keep, last];
}

// node:http thay fetch: fetch của Node tự cắt khi chờ header quá 300 s ("TypeError: fetch failed"), không đủ cho lượt mà
// SDK đang kết nối lại với miner. Proxy luôn là http cục bộ của CLI.
function post(url, payload) {
  return new Promise((resolve, reject) => {
    const req = http.request(url, {
      method: "POST",
      agent: false,                              // các lượt cách nhau hàng phút: không dùng lại kết nối proxy có thể đã đóng
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json", "content-length": Buffer.byteLength(payload) },
      signal: AbortSignal.timeout(turnMs),
    }, (r) => {
      const parts = [];
      r.on("data", (c) => parts.push(c));
      r.on("error", reject);
      r.on("end", () => resolve({ ok: r.statusCode >= 200 && r.statusCode < 300, status: r.statusCode,
                                  body: Buffer.concat(parts).toString("utf8") }));
    });
    req.on("error", reject);
    req.end(payload);
  });
}

const PART = "\n\n[Only the first part of the material is included in this message.] Answer the main question briefly, using only what is shown above.";
function shorten(msgs, level) {
  const n = warmup[level];
  if (!n || msgs[0].content.length <= n) return msgs;
  return [{ role: msgs[0].role, content: msgs[0].content.slice(0, n) + PART }, ...msgs.slice(1)];
}

async function main() {
  if (!base || !token) {
    out({ ev: "done", turns: 0, error: "missing proxy env" });
    return;
  }
  const history = [{ role: "user", content: prompts[0] }];
  let ok = 0;
  let error = null;
  let slow = 0;
  let early = false;
  let level = 0;                                    // cỡ đề đang dùng: warmup[level], hết danh sách = cả đề
  for (let i = 0; i < turns; i++) {
    if (i > 0) await until((minSec * i) / turns);
    if (i > 0 && (Date.now() - started) / 1000 > maxSec) {
      out({ ev: "stop", reason: `time ${maxSec}s` });
      break;
    }
    if (i > 0) {
      const extra = prompts.length > i ? `\n\nAlso address: ${prompts[i].slice(0, 600)}` : "";
      history.push({ role: "user", content: FOLLOW[(i - 1) % FOLLOW.length] + extra });
    }
    const msgs = shorten(trim(history), level);
    const inChars = msgs.reduce((n, m) => n + m.content.length, 0);
    const t0 = Date.now();
    let res, body;
    try {
      res = await post(`${base}/v1/chat/completions`,
        JSON.stringify({ model, messages: msgs, max_tokens: maxTokens, stream: false }));
      body = res.body;
    } catch (e) {
      error = `turn ${i + 1}: ${e.name}: ${e.message}`;
      break;
    }
    const secs = Math.round((Date.now() - t0) / 100) / 10;
    if (!res.ok && body.includes("enough work for this session")) {      // hook SDK: kênh đã đủ việc, không phải lỗi
      out({ ev: "stop", reason: body.slice(body.indexOf("enough work"), body.indexOf("enough work") + 160) });
      early = body.includes("miner timed out");                          // miner đang hỏng: đóng kênh ngay, không chờ đủ minSec
      break;
    }
    if (!res.ok) {
      error = `turn ${i + 1}: HTTP ${res.status} ${body.slice(0, 300)}`;
      break;
    }
    let text = "";
    let usage = null;
    try {
      const j = JSON.parse(body);
      text = j.choices?.[0]?.message?.content ?? "";
      usage = j.usage ?? null;
    } catch {
      error = `turn ${i + 1}: bad JSON ${body.slice(0, 200)}`;
      break;
    }
    history.push({ role: "assistant", content: text || "(empty)" });
    ok += 1;
    out({ ev: "turn", i: i + 1, in_chars: inChars, out_chars: text.length, secs,
          prompt_tokens: usage?.prompt_tokens ?? null, completion_tokens: usage?.completion_tokens ?? null });
    if (level < warmup.length && (i === 0 || slowMax === 0 || secs <= slowMax / 2)) level += 1;
    if (slowSec > 0 && i > 0 && secs > slowSec) slow += 1;
    if (slowSec > 0 && i > 0 && i + 1 < turns && (secs > slowMax || slow >= 2)) {
      out({ ev: "stop", reason: `slow miner: turn ${i + 1} took ${secs}s, closing to get the finished work paid` });
      early = true;
      break;
    }
  }
  if (!error && !early) await until(minSec);        // lượt hỏng / miner chậm thì đóng kênh ngay
  out({ ev: "done", turns: ok, error, open_sec: Math.round((Date.now() - started) / 1000) });
}

main().catch((e) => {
  out({ ev: "done", turns: 0, error: `${e.name}: ${e.message}` });
});
