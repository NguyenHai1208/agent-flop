// chain_peek.mjs — CHỈ ĐỌC chain testnet (không seed, không ký): số dư ví agent (free/reserved/frozen), trạng thái các
// kênh compute và PHÍ ước tính của lệnh hoàn tiền (timeout / expireForceOpen) nếu ví agent gửi.
// Chạy trong image CLI chính thức: docker run -w /app --entrypoint node -e ... <image> --input-type=module -e "<file>"
// Env: PEEK_RPC (wss), PEEK_ADDR (ví agent), PEEK_CHANNELS (id 0x…64, ngăn dấu phẩy), PEEK_ERRORS (mã lỗi
// "module:lỗi", ngăn dấu phẩy, vd. 103:132 -> tên lỗi theo metadata của chain).
import { connectFlopApi } from "@flop-labs/sdk";
const env = process.env;
const out = (o) => console.log("[chain] " + JSON.stringify(o));
const flop = (v) => (Number(BigInt(v.toString()) / 10n ** 12n) / 1e6).toFixed(6);
const api = await connectFlopApi(env.PEEK_RPC || "wss://testnet.flop.network", undefined, { timeoutMs: 60000 });
try {
  const addr = env.PEEK_ADDR;
  const acc = (await api.query.system.account(addr)).toJSON();
  const d = acc.data || {};
  out({ addr, nonce: acc.nonce, free: flop(BigInt(d.free ?? 0)), reserved: flop(BigInt(d.reserved ?? 0)),
        frozen: flop(BigInt(d.frozen ?? d.miscFrozen ?? 0)), ed: flop(api.consts.balances.existentialDeposit) });
  for (const pair of (env.PEEK_ERRORS || "").split(",").map((s) => s.trim()).filter((s) => /^\d+:\d+$/.test(s))) {
    const [index, error] = pair.split(":").map(Number);
    try {
      const e = api.registry.findMetaError({ index: api.createType("u8", index), error: api.createType("u8", error) });
      out({ error: pair, section: e.section, name: e.name, docs: e.docs.join(" ").slice(0, 600) });
    } catch (e) { out({ error: pair, name: "?", why: String(e.message).slice(0, 120) }); }
  }
  const head = await api.rpc.chain.getFinalizedHead();
  const block = (await api.rpc.chain.getHeader(head)).number.toString();
  for (const id of (env.PEEK_CHANNELS || "").split(",").map((s) => s.trim()).filter(Boolean)) {
    const raw = await api.query.computeChannel.channels(id);
    if (!raw.isSome) { out({ id, state: "none", block }); continue; }
    const j = raw.unwrap().toJSON();
    const state = Object.keys(j.state || {})[0];
    const r = { id, block, state, agent: j.agent, miner: j.miner, escrow: flop(BigInt(j.escrow)), openedAt: j.openedAt,
                maxDuration: j.sla?.maxDuration, ackDeadline: j.state?.pendingAck?.ackDeadline };
    for (const [name, tx] of [["timeout", api.tx.computeChannel.timeout(id)],
                              ["expireForceOpen", api.tx.computeChannel.expireForceOpen(id)]]) {
      try { r[`fee_${name}`] = flop((await tx.paymentInfo(addr)).partialFee); } catch (e) { r[`fee_${name}`] = String(e.message).slice(0, 80); }
    }
    out(r);
  }
} finally { await api.disconnect().catch(() => {}); }
process.exit(0);
