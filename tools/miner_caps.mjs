// miner_caps.mjs — CHỈ ĐỌC chain (không seed, không ký): công suất hiệu chuẩn của từng miner lưu on-chain
// (hwCalibration.benchmarkBurstCaps: capGflopsPerSec + acceptedAt, còn hạn trong calibrationLeaseBlocks), mức giữ chỗ
// mỗi kênh (computeChannel.minerCapacityReservationRate; trống = cả cap) và phần các kênh đang giữ
// (computeChannel.minerCapacityReservations). Không cần explorer. Mở kênh mới chỉ vừa khi free >= rate (như SDK).
// Chạy trong image CLI: docker run --rm -w /app --entrypoint node -e CAPS_RPCS -e CAPS_MINERS <image> --input-type=module -e "<file>"
// CAPS_RPCS: các wss:// ngăn dấu phẩy, thử lần lượt (URL có thể chứa khoá — không in ra).
// In mỗi miner một dòng: [cap] {"miner","cap","accepted","live","rate","reserved","free","n","fits"}; miner trong CAPS_KEYS có thêm
// "key","model" = khoá enclave và model của kênh mở gần nhất (để mở thẳng khi miner không có đường xin offer).
import { connectFlopApi } from "@flop-labs/sdk";
const env = process.env;
const big = (v) => { try { return BigInt((v ?? 0).toString()); } catch { return 0n; } };
const pick = (o, ...ks) => { for (const k of ks) if (o && o[k] !== undefined) return o[k]; return undefined; };
const miners = [...new Set((env.CAPS_MINERS || "").split(/[\s,;]+/).map((s) => s.trim())
  .filter((s) => /^5[1-9A-HJ-NP-Za-km-z]{47}$/.test(s)))];
const wantKey = new Set((env.CAPS_KEYS || "").split(/[\s,;]+/).filter(Boolean));
miners.sort((a, b) => wantKey.has(b) - wantKey.has(a));      // nhóm đang dùng đọc trước: phần cuối danh sách hay bị thiếu
const rpcs = (env.CAPS_RPCS || env.CAPS_RPC || "wss://flop-testnet-rpc.publicnode.com").split(",").map((s) => s.trim())
  .filter((s) => s.startsWith("wss://"));
let api = null, used = -1;
for (let i = 0; i < rpcs.length && !api; i++) {
  try { api = await connectFlopApi(rpcs[i], undefined, { timeoutMs: 30000 }); used = i; } catch (e) { api = null; }
}
if (!api) { console.log("[cap-meta] " + JSON.stringify({ error: "rpc_unreachable", tried: rpcs.length })); process.exit(0); }
try {
  const head = await api.rpc.chain.getFinalizedHead();
  const at = await api.at(head);
  const block = big((await api.rpc.chain.getHeader(head)).number);
  const calib = at.query.hwCalibration;
  const cc = at.query.computeChannel;
  const prices = {};                      // giá mỗi Gn (planck) của từng model trong CAPS_MODELS, như readModelPricePerGn của SDK
  for (const h of new Set((env.CAPS_MODELS || "").split(/[\s,;]+/).filter((x) => /^0x[0-9a-fA-F]{64}$/.test(x)))) {
    try {
      const ms = await at.query.modelRegistry.marketStates(h);
      if (ms?.isSome) prices[h.toLowerCase()] = big(ms.unwrap().epochPricePerGflop).toString();
    } catch (e) { /* không đọc được giá: agent dùng giá đã lưu */ }
  }
  const lease = big(api.consts.hwCalibration?.calibrationLeaseBlocks);
  console.log("[cap-meta] " + JSON.stringify({ block: block.toString(), lease: lease.toString(), n: miners.length, rpc: used,
    has_caps: typeof calib?.benchmarkBurstCaps === "function", has_res: typeof cc?.minerCapacityReservations === "function", prices }));
  const newestKey = async (ids) => {      // kênh mở gần nhất trong vài kênh cuối danh sách; lỗi đọc -> không có khoá
    let best = null;
    try {
      for (const raw of await Promise.all(ids.slice(-4).map((id) => cc.channels(id)))) {
        if (!raw?.isSome) continue;
        const c = raw.unwrap();
        if (!best || big(c.openedAt) > best.at) best = { at: big(c.openedAt), key: c.enclaveKey.toHex(), model: c.modelHash.toHex() };
      }
    } catch (e) { best = null; }
    return best ? { key: best.key, model: best.model } : {};
  };
  const one = async (m) => {
    try {
      const raw = await calib.benchmarkBurstCaps(m);
      const j = raw?.isSome ? raw.unwrap().toJSON() : null;
      const cap = j ? big(pick(j, "capGflopsPerSec", "cap_gflops_per_sec")) : 0n;
      const acc = j ? big(pick(j, "acceptedAt", "accepted_at")) : 0n;
      const live = !!j && cap > 0n && (lease === 0n || block - acc < lease);
      let reserved = 0n, n = 0, rate = cap, ids = [];
      if (cc?.minerCapacityReservations) {
        const [rr, list] = await Promise.all([cc.minerCapacityReservationRate ? cc.minerCapacityReservationRate(m) : null,
                                              cc.minerCapacityReservations(m)]);
        if (rr?.isSome) rate = big(rr.unwrap());
        for (const r of list.toJSON() || []) {
          ids.push(pick(r, "channelId", "channel_id"));
          if (big(pick(r, "lapsesAt", "lapses_at")) > block) { reserved += big(pick(r, "rateGnPerSec", "rate_gn_per_sec")); n += 1; }
        }
      }
      const capLive = live ? cap : 0n;
      const free = capLive > reserved ? capLive - reserved : 0n;
      return { miner: m, cap: cap.toString(), accepted: acc.toString(), live, rate: rate.toString(),
               reserved: reserved.toString(), free: free.toString(), n, fits: live && rate > 0n && free >= rate,
               ...(wantKey.has(m) ? await newestKey(ids) : {}) };
    } catch (e) {
      return { miner: m, error: String(e?.message || e).slice(0, 160) };
    }
  };
  for (let i = 0; i < miners.length; i += 16) {
    for (const r of await Promise.all(miners.slice(i, i + 16).map(one))) console.log("[cap] " + JSON.stringify(r));
  }
} finally { await api.disconnect().catch(() => {}); }
// Chờ ghi hết ra ống rồi mới thoát. 02/01: 71-96/504 miner cuối danh sách mất kết quả mỗi lượt.
await new Promise((r) => process.stdout.write("", r));
process.exit(0);
