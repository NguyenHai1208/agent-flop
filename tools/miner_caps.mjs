// miner_caps.mjs — CHỈ ĐỌC chain (không seed, không ký): công suất hiệu chuẩn của từng miner lưu on-chain
// (hwCalibration.benchmarkBurstCaps: capGflopsPerSec + acceptedAt, còn hạn trong calibrationLeaseBlocks) và phần đang
// bị các kênh giữ chỗ (computeChannel.minerCapacityReservations). Không cần explorer.
// Chạy trong image CLI: docker run --rm -w /app --entrypoint node -e CAPS_RPC -e CAPS_MINERS <image> --input-type=module -e "<file>"
// In mỗi miner một dòng: [cap] {"miner","cap","accepted","live","reserved","free","n"}.
import { connectFlopApi } from "@flop-labs/sdk";
const env = process.env;
const big = (v) => { try { return BigInt((v ?? 0).toString()); } catch { return 0n; } };
const pick = (o, ...ks) => { for (const k of ks) if (o && o[k] !== undefined) return o[k]; return undefined; };
const miners = (env.CAPS_MINERS || "").split(/[\s,;]+/).map((s) => s.trim()).filter((s) => /^5[1-9A-HJ-NP-Za-km-z]{47}$/.test(s));
const api = await connectFlopApi(env.CAPS_RPC || "wss://testnet.flop.network", undefined, { timeoutMs: 60000 });
try {
  const head = await api.rpc.chain.getFinalizedHead();
  const at = await api.at(head);
  const block = big((await api.rpc.chain.getHeader(head)).number);
  const calib = at.query.hwCalibration;
  const lease = big(api.consts.hwCalibration?.calibrationLeaseBlocks);
  console.log("[cap-meta] " + JSON.stringify({ block: block.toString(), lease: lease.toString(), n: miners.length,
    has_caps: typeof calib?.benchmarkBurstCaps === "function",
    has_res: typeof at.query.computeChannel?.minerCapacityReservations === "function" }));
  for (const m of miners) {
    try {
      const raw = await calib.benchmarkBurstCaps(m);
      const j = raw?.isSome ? raw.unwrap().toJSON() : null;
      const cap = j ? big(pick(j, "capGflopsPerSec", "cap_gflops_per_sec")) : 0n;
      const acc = j ? big(pick(j, "acceptedAt", "accepted_at")) : 0n;
      const live = !!j && (lease === 0n || block - acc < lease);
      let reserved = 0n, n = 0;
      if (at.query.computeChannel?.minerCapacityReservations) {
        const list = (await at.query.computeChannel.minerCapacityReservations(m)).toJSON() || [];
        for (const r of list) {
          if (big(pick(r, "lapsesAt", "lapses_at")) > block) { reserved += big(pick(r, "rateGnPerSec", "rate_gn_per_sec")); n += 1; }
        }
      }
      const capLive = live ? cap : 0n;
      console.log("[cap] " + JSON.stringify({ miner: m, cap: cap.toString(), accepted: acc.toString(), live,
        reserved: reserved.toString(), free: (capLive > reserved ? capLive - reserved : 0n).toString(), n }));
    } catch (e) {
      console.log("[cap] " + JSON.stringify({ miner: m, error: String(e?.message || e).slice(0, 160) }));
    }
  }
} finally { await api.disconnect().catch(() => {}); }
process.exit(0);
