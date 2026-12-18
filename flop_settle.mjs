// flop_settle.mjs — CHỐT phần lượt ĐÃ XONG của kênh nhiều lượt bị SDK bỏ dở sau một lượt hỏng.
//
// LongSession của SDK: một lượt hỏng (miner quá hạn, ...) -> kênh "orphaned", để chờ hoàn cọc khi hết hạn — các lượt đã
// xác minh trước đó KHÔNG được trả, không tính voucher. Nhưng journal vẫn giữ biên nhận chốt (`claim` =
// session.forceSettlement()) cho đúng các lượt đã xác minh: SDK tự dùng nó trong session.close() (force_settle đơn phương
// của agent). Script này gửi đúng biên nhận đó: computeChannel.forceSettle -> kênh vào cửa sổ tranh chấp, sau đó luồng
// finalize sẵn có của agent gọi computeChannel.finalize: miner được trả phần đã làm, phần cọc còn lại về ví.
//
// Chạy BÊN TRONG image CLI chính thức (như flop_recover.mjs), thư mục tạm của lượt gắn ở /work:
//   docker run -w /app -v <work>:/work --entrypoint node -e FLOP_SETTLE_SECRET ... <image> --input-type=module -e "<file>"
// Biên nhận chỉ đọc từ journal TRONG container và chỉ đi vào giao dịch: không in, không trả về.
//
// Env: FLOP_SETTLE_RPC (wss), FLOP_SETTLE_DIR (thư mục journal của lượt), FLOP_SETTLE_CHANNELS (id cho phép, ngăn dấu
//      phẩy), FLOP_SETTLE_ADDR (ví agent), FLOP_SETTLE_SECRET (seed ed25519 0x…64 hex; không cần khi FLOP_SETTLE_DRY=1),
//      FLOP_SETTLE_MIN_TURNS (mặc định 1), FLOP_SETTLE_RPC_TIMEOUT_MS.
// Ra: mỗi kênh một dòng JSON {channel, turns, state, action, payable?, ok?, tx?, challengeEnd?, error?}; cuối {"done": true}.
import { connectFlopApi, computeChannel } from "@flop-labs/sdk";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, decodeAddress } from "@polkadot/util-crypto";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

const env = process.env;
const out = (o) => console.log(JSON.stringify(o));
const hex = (u8) => Buffer.from(u8).toString("hex");
const same = (a, b) => { try { return hex(decodeAddress(a)) === hex(decodeAddress(b)); } catch { return false; } };
const allow = new Set((env.FLOP_SETTLE_CHANNELS || "").split(",").map((s) => s.trim().toLowerCase())
  .filter((s) => /^0x[0-9a-f]{64}$/.test(s)));
const dry = env.FLOP_SETTLE_DRY === "1";
const want = env.FLOP_SETTLE_ADDR || "";
const minTurns = Math.max(1, Number(env.FLOP_SETTLE_MIN_TURNS || 1) || 1);

// Ngược của encodeJournalValue (SDK spend-journal-contract): {$n} -> BigInt, {$b} -> bytes.
function dec(v) {
  if (Array.isArray(v)) return v.map(dec);
  if (v && typeof v === "object") {
    const k = Object.keys(v);
    if (k.length === 1 && typeof v.$n === "string") return BigInt(v.$n);
    if (k.length === 1 && typeof v.$b === "string") return Uint8Array.from(Buffer.from(v.$b, "hex"));
    return Object.fromEntries(Object.entries(v).map(([a, b]) => [a, dec(b)]));
  }
  return v;
}

// Kênh ứng viên trong journal: orphaned, đủ lượt đã xác minh, có biên nhận, nằm trong danh sách cho phép.
const cands = new Map();
try {
  for (const f of readdirSync(env.FLOP_SETTLE_DIR || "/nonexistent")) {
    if (!/^spend-.*\.json$/.test(f)) continue;
    let st;
    try { st = JSON.parse(readFileSync(join(env.FLOP_SETTLE_DIR, f), "utf8")); } catch { continue; }
    for (const c of st?.channels || []) {
      const id = String(c?.channel || "").toLowerCase();
      if (!allow.has(id) || c.state !== "orphaned" || !c.claim) continue;
      if (Number(c.turns || 0) < minTurns) { out({ channel: id, turns: Number(c.turns || 0), action: "few_turns" }); continue; }
      cands.set(id, c);
    }
  }
} catch (e) {
  out({ ok: false, error: `journal: ${String(e?.message || e).slice(0, 200)}` });
}
if (cands.size === 0) { out({ done: true }); process.exit(0); }

await cryptoWaitReady();
let pair = null;
if (!dry) {
  const seed = env.FLOP_SETTLE_SECRET || "";
  if (!/^0x[0-9a-fA-F]{64}$/.test(seed)) { out({ ok: false, error: "secret missing" }); process.exit(2); }
  pair = new Keyring({ type: "ed25519", ss58Format: 42 }).addFromSeed(Uint8Array.from(Buffer.from(seed.slice(2), "hex")));
  if (!want || !same(pair.address, want)) { out({ ok: false, error: "secret is not the agent wallet" }); process.exit(2); }
}
const api = await connectFlopApi(env.FLOP_SETTLE_RPC || "wss://testnet.flop.network", undefined,
  { timeoutMs: Number(env.FLOP_SETTLE_RPC_TIMEOUT_MS || 60000) });
try {
  const head = await api.rpc.chain.getFinalizedHead();
  const at = await api.at(head);
  const block = BigInt((await api.rpc.chain.getHeader(head)).number.toString());
  const client = pair ? new computeChannel.ComputeChannelChainClient(new computeChannel.FlopChainSubmitter(api, pair)) : null;
  for (const [id, c] of cands) {
    const r = { channel: id, turns: Number(c.turns || 0), block: block.toString() };
    try {
      const claim = dec(c.claim);
      if (!(claim?.channelId instanceof Uint8Array) || "0x" + hex(claim.channelId) !== id) {
        out({ ...r, action: "bad_claim" }); continue;
      }
      if (claim.payable !== undefined) r.payable = claim.payable.toString();
      r.verified = Array.isArray(claim.verifiedTurns) ? claim.verifiedTurns.length : null;
      const raw = await at.query.computeChannel.channels(id);
      if (!raw.isSome) { out({ ...r, state: "none", action: "none" }); continue; }
      const j = raw.unwrap().toJSON();
      r.state = Object.keys(j.state || {})[0] || "";
      r.keys = Object.keys(j).slice(0, 30);                 // chẩn đoán (dữ liệu công khai của kênh)
      if (!want || !same(String(j.agent || ""), want)) { out({ ...r, action: "foreign" }); continue; }
      if (r.state !== "open") { out({ ...r, action: r.state === "closed" ? "closed" : "busy" }); continue; }
      r.deadline = (BigInt(j.openedAt) + BigInt(j.sla?.maxDuration ?? 0)).toString();
      r.action = "settle";
      if (dry) { out(r); continue; }
      const res = await client.forceSettle(claim);
      out({ ...r, ok: true, tx: res.txHash, challengeEnd: res.challengeEnd.toString(),
            aggregateGn: res.aggregateGn.toString() });
    } catch (e) {
      const cause = e?.cause ? ` | ${String(e.cause?.message || e.cause)}` : "";
      out({ ...r, ok: false, error: (String(e?.message || e) + cause).slice(0, 400) });
    }
  }
} finally {
  await api.disconnect().catch(() => {});
}
out({ done: true });
process.exit(0);
