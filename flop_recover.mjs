// flop_recover.mjs — lấy lại escrow của kênh compute ĐỨNG TÊN VÍ AGENT khi CLI không tự khôi phục được.
//
// Chạy BÊN TRONG image CLI chính thức (ghim digest) bằng SDK của chính image:
//   docker run -w /app --entrypoint node -e FLOP_RECOVER_SECRET ... <image> --input-type=module -e "<nội dung file>"
// (cwd /app để `@flop-labs/sdk` và `@polkadot/*` của image được resolve.)
//
// Chỉ gọi hai lệnh hoàn tiền của pallet computeChannel, đúng như SDK tự gọi trong `session run`:
//   - PendingAck quá ackDeadline           -> expireForceOpen(id)  (hoàn đủ escrow, ai gọi cũng được)
//   - Open quá openedAt + sla.maxDuration -> timeout(id)          (hoàn escrow chưa dùng)
// Trạng thái đọc ở block ĐÃ CHỐT; kênh không đứng tên ví (agent khác ví) -> không đụng tới.
//
// Env: FLOP_RECOVER_RPC (wss), FLOP_RECOVER_CHANNELS (id 0x…64 hex, ngăn dấu phẩy), FLOP_RECOVER_ADDR (ví agent),
//      FLOP_RECOVER_SECRET (seed ed25519 0x…64 hex; không cần khi FLOP_RECOVER_DRY=1), FLOP_RECOVER_RPC_TIMEOUT_MS.
// Ra: mỗi kênh một dòng JSON {channel, state, action, ok?, tx?, refunded?, error?}; dòng cuối {"done": true}.
import { connectFlopApi, computeChannel } from "@flop-labs/sdk";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, decodeAddress } from "@polkadot/util-crypto";

const env = process.env;
const out = (o) => console.log(JSON.stringify(o));
const hex = (u8) => Buffer.from(u8).toString("hex");
const same = (a, b) => { try { return hex(decodeAddress(a)) === hex(decodeAddress(b)); } catch { return false; } };
const ids = [...new Set((env.FLOP_RECOVER_CHANNELS || "").split(",").map((s) => s.trim().toLowerCase())
  .filter((s) => /^0x[0-9a-f]{64}$/.test(s)))].slice(0, 8);
const dry = env.FLOP_RECOVER_DRY === "1";
const want = env.FLOP_RECOVER_ADDR || "";
// Phí ưu tiên (atoms, cho MỖI kênh trong lệnh: chain xếp theo phí chia độ nặng nên lô 2 kênh phải trả gấp đôi): chain nghẽn không lấy giao dịch phí ưu tiên 0 (31/12: lệnh timeout chờ hết giờ, block lấy từ ~0,011 FLOP). Có đặt thì
// các kênh Open quá hạn đi CHUNG một batchTimeout (rẻ hơn, kênh nào không đủ điều kiện chain chỉ bỏ kênh đó) và phải dưới trần phí.
const atoms = (v) => (/^[0-9]{1,24}$/.test(v || "") ? BigInt(v) : 0n);
const tip = atoms(env.FLOP_RECOVER_TIP_ATOMS), maxFee = atoms(env.FLOP_RECOVER_MAX_FEE_ATOMS);

await cryptoWaitReady();
let pair = null;
if (!dry) {
  const seed = env.FLOP_RECOVER_SECRET || "";
  if (!/^0x[0-9a-fA-F]{64}$/.test(seed)) { out({ ok: false, error: "secret missing" }); process.exit(2); }
  pair = new Keyring({ type: "ed25519", ss58Format: 42 }).addFromSeed(Uint8Array.from(Buffer.from(seed.slice(2), "hex")));
  if (!want || !same(pair.address, want)) { out({ ok: false, error: "secret is not the agent wallet" }); process.exit(2); }
}
const api = await connectFlopApi(env.FLOP_RECOVER_RPC || "wss://testnet.flop.network", undefined,
  { timeoutMs: Number(env.FLOP_RECOVER_RPC_TIMEOUT_MS || 60000) });
try {
  const head = await api.rpc.chain.getFinalizedHead();
  const at = await api.at(head);
  const block = BigInt((await api.rpc.chain.getHeader(head)).number.toString());
  const ERA = 64;                                             // ~100 s: SDK chờ 120 s nên hết giờ chờ là lệnh đã hết hiệu lực
  const signWith = (n) => async (tx) => {
    const [h, next, acc] = await Promise.all([api.rpc.chain.getHeader(await api.rpc.chain.getFinalizedHead()),
      api.rpc.system.accountNextIndex(pair.address), api.query.system.account(pair.address)]);
    let nonce = BigInt(next.toString());
    const used = BigInt(acc.nonce.toString());
    if (nonce > used) {
      // Lệnh hoàn cọc cũ của ví còn kẹt trong hàng chờ: ký ĐÈ (cùng nonce, phí ưu tiên cao hơn) thay vì xếp sau nó. Lệnh loại khác: không đụng.
      const mine = (await api.rpc.author.pendingExtrinsics()).filter((x) => x.isSigned && same(x.signer.toString(), pair.address));
      const old = mine.find((x) => BigInt(x.nonce.toString()) === used);
      if (old && old.method.section === "computeChannel" && ["timeout", "batchTimeout"].includes(old.method.method)) nonce = used;
    }
    const era = api.registry.createType("ExtrinsicEra", { current: h.number.toNumber(), period: ERA });
    return tx.signAsync(pair, { nonce: nonce.toString(), blockHash: h.hash, era, tip: tip * BigInt(n) });
  };
  const late = [];
  const client = pair ? new computeChannel.ComputeChannelChainClient(new computeChannel.FlopChainSubmitter(api, pair, false, tip > 0n ? signWith(1) : undefined)) : null;
  for (const id of ids) {
    const r = { channel: id, block: block.toString() };
    try {
      const raw = await at.query.computeChannel.channels(id);
      if (!raw.isSome) { out({ ...r, state: "none", action: "none" }); continue; }
      const j = raw.unwrap().toJSON();
      const state = Object.keys(j.state || {})[0] || "";
      r.state = state;
      if (!want || !same(String(j.agent || ""), want)) { out({ ...r, action: "foreign" }); continue; }
      const openedAt = BigInt(j.openedAt), end = openedAt + BigInt(j.sla?.maxDuration ?? 0);
      let action = "wait";
      if (state === "pendingAck") {
        const ack = BigInt(j.state.pendingAck?.ackDeadline ?? end);
        r.deadline = ack.toString();
        if (block > ack) action = "expire";
      } else if (state === "open") {
        r.deadline = end.toString();
        if (block > end) action = "timeout";
      } else if (state === "closed") action = "closed";
      else action = "busy";                                   // đang settle / tranh chấp: để luồng finalize lo
      r.action = action;
      if (dry || (action !== "expire" && action !== "timeout")) { out(r); continue; }
      if (action === "timeout" && tip > 0n) { late.push(r); continue; }
      const res = action === "timeout" ? await client.timeout(id) : await client.expireForceOpen(id);
      out({ ...r, ok: true, tx: res.txHash, refunded: res.refunded.toString() });
    } catch (e) {
      // Lý do gốc (vd. "1010: Invalid Transaction: Inability to pay some fees") nằm ở e.cause của SubmissionError.
      const cause = e?.cause ? ` | ${String(e.cause?.message || e.cause)}` : "";
      out({ ...r, ok: false, error: (String(e?.message || e) + cause).slice(0, 400) });
    }
  }
  if (late.length) {
    try {
      const args = [late.map((r) => r.channel)];
      const fee = BigInt((await api.tx.computeChannel.batchTimeout(...args).paymentInfo(pair.address)).partialFee.toString()) + tip * BigInt(late.length);
      if (fee > maxFee) throw new Error(`not sent: fee ${Number(fee) / 1e18} FLOP is above the limit ${Number(maxFee) / 1e18}`);
      // Chờ block CHỐT: block thường còn có thể bị thay, ghi "đã hoàn" sớm thì kênh không bao giờ được thử lại.
      const res = await new computeChannel.FlopChainSubmitter(api, pair, true, signWith(late.length)).submit("computeChannel", "batchTimeout", args);
      const back = new Map(res.events.filter((e) => /TimedOutRefunded$/.test(String(e.name ?? e.method)))
        .map((e) => [String(e.data.channelId).toLowerCase(), String(e.data.refunded)]));
      for (const r of late) out(back.has(r.channel) ? { ...r, ok: true, tx: res.txHash, refunded: back.get(r.channel), fee: fee.toString() }
        : { ...r, ok: false, error: `batch ${res.txHash} did not refund this channel` });
    } catch (e) {
      const cause = e?.cause ? ` | ${String(e.cause?.message || e.cause)}` : "";
      for (const r of late) out({ ...r, ok: false, error: (String(e?.message || e) + cause).slice(0, 400) });
    }
  }
} finally {
  await api.disconnect().catch(() => {});
}
out({ done: true });
process.exit(0);
