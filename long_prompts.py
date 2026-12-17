"""Đề DÀI cho phiên mua trực tiếp (16/12): voucher giờ tính theo compute thật dùng (token đề + token trả lời), không theo
escrow. Mỗi đề ~3 000 từ = câu hỏi chính + tài liệu nền (các đoạn ghép theo thứ tự xoay vòng, khác nhau giữa các đề) +
yêu cầu trả lời dài, nhiều phần, để miner sinh gần đủ FLOP_DIRECT_MAX_TOKENS token.

Không chứa bí mật. Mỗi đề kèm mốc giờ UTC + số thứ tự -> prompt_hash không trùng giữa các phiên.
FLOP_DIRECT_LONG_PROMPTS=off -> dùng đề ngắn như cũ. FLOP_DIRECT_LONG_PROMPT_WORDS (mặc định 3000, kẹp 300..6000)."""
import os
import time

DEFAULT_WORDS = 1500

TOPICS = [
    "How should an autonomous agent that pays per inference session decide which compute provider to use, how much "
    "to deposit per session, and when to stop trusting a provider?",
    "Explain how payment channels between an agent and a compute provider can fail at each stage (open, serve, settle, "
    "dispute, timeout), and what each side should do to avoid losing funds.",
    "Compare spot-led and perpetual-futures-led crypto rallies: which signals distinguish them, and what risks does each "
    "pose for leveraged traders and for lending protocols?",
    "Describe how a stablecoin depeg propagates through decentralized exchanges, lending markets and bridges in the "
    "first hours, and which monitoring signals give the earliest warning.",
    "Design a robust price-oracle strategy for a lending protocol that lists long-tail assets, covering data sources, "
    "aggregation, manipulation resistance and emergency procedures.",
    "Explain how rollup fees relate to base-layer gas prices, data availability costs and sequencer behaviour, and how "
    "users and applications adapt when fees spike.",
    "How can one detect wash trading and other artificial volume in on-chain markets using only public data, and what "
    "are the false-positive risks of each heuristic?",
    "Analyse the economics of a decentralized compute marketplace where miners stake, publish offers and get paid per "
    "verified unit of work: incentives, attacks and pricing dynamics.",
    "Explain how proof-of-stake finality, block production and RPC infrastructure interact, and why an application "
    "might see stale or inconsistent data from different RPC endpoints.",
    "Write a field guide for operating a long-running autonomous agent on a blockchain testnet: wallets, fees, retries, "
    "monitoring, failure recovery and safe defaults.",
    "Discuss how liquidity fragmentation across many chains and layer-2 networks affects price discovery, arbitrage "
    "and the user experience, and which designs reduce it.",
    "Explain the trade-offs between optimistic and validity (zero-knowledge) proofs for verifying off-chain computation, "
    "including latency, cost, trust assumptions and failure handling.",
]

PARAGRAPHS = [
    "Background on payment channels: a channel locks a deposit on-chain so that two parties can exchange many signed "
    "updates off-chain and settle only the final balance. The deposit bounds the maximum loss, the channel lifetime "
    "bounds how long funds can be stuck, and the dispute window gives the honest party time to publish a newer state. "
    "Every design choice trades capital efficiency against safety: a larger deposit allows more work per channel but "
    "raises the cost of a provider that disappears mid-session.",
    "Background on offers: a provider that publishes a signed offer commits in advance to its price, minimum deposit, "
    "maximum duration and model. Because the offer is signed, the buyer can prove what was promised, and the deposit "
    "only moves after the provider has accepted. Without an offer, a buyer can force-open a channel, but if the provider "
    "never acknowledges it, the deposit stays locked until the timeout and the buyer pays transaction fees twice.",
    "Background on verification: when payment depends on verified work, the protocol needs a way to measure that work. "
    "Common approaches count tokens processed, estimate floating-point operations from the model size, or replay a "
    "sample of the computation. Each approach has blind spots. Token counts ignore model size, FLOP estimates depend on "
    "calibration, and sampling can miss rare cheating. Robust systems combine several measurements and penalise "
    "providers whose claims diverge from independent checks.",
    "Background on provider reliability: the most useful predictor of whether a provider will complete the next session "
    "is how many of its recent sessions completed and were paid, across all buyers, not just one's own history. A "
    "provider that was reliable yesterday but has had several timeouts in the last hour is probably overloaded or "
    "misconfigured. Recency-weighted completion rates, minimum sample sizes and explicit exclusion rules for recent "
    "timeouts make selection far more stable than simple round-robin.",
    "Background on fees: transaction fees on many proof-of-stake chains scale with a multiplier that rises when blocks "
    "are full. An agent that opens many small channels pays the opening fee each time, so the fee can be a large share "
    "of a small deposit. Batching, reusing channels, and opening sessions when the multiplier is low all reduce the fee "
    "burden. Keeping a fixed reserve in the wallet ensures the agent can always pay the fee to recover a stuck deposit.",
    "Background on timeouts: a timeout is the safety valve that returns a deposit when the counterparty stops "
    "responding. Timeouts must be long enough for honest providers to finish heavy work and short enough that capital "
    "is not frozen for hours. Clients should distinguish between a provider that is slow, one that is offline, and an "
    "RPC endpoint that dropped the connection, because each calls for a different reaction: wait, switch provider, or "
    "reconnect and re-check the on-chain state before doing anything else.",
    "Background on RPC infrastructure: applications read chain state through RPC nodes that may lag behind the network, "
    "drop long-lived WebSocket connections, or rate-limit clients. A safe client verifies the genesis hash to make sure "
    "it is on the right chain, checks that the finalized block is recent, measures latency, and keeps a ranked list of "
    "fallback endpoints. It never resubmits a transaction blindly after a timeout; it first checks the account nonce "
    "and the state of the channel to learn whether the earlier submission landed.",
    "Background on idempotency: in distributed systems, retries are only safe when operations are idempotent or when the "
    "client can determine the outcome of the previous attempt. For on-chain actions, the account nonce provides a "
    "natural guard: a transaction with a given nonce can be included at most once. Agents should record the nonce "
    "before each attempt and compare it afterwards, so that an ambiguous failure does not lead to opening the same "
    "channel twice or paying twice for the same work.",
    "Background on stablecoins: fiat-backed stablecoins depend on redemption at par through an issuer, crypto-backed "
    "stablecoins rely on over-collateralisation and liquidations, and algorithmic designs depend on market incentives. "
    "A depeg usually starts with doubt about redemption or collateral, spreads through automated market makers as "
    "arbitrageurs drain the stronger asset from pools, and then reaches lending markets where the stablecoin is used as "
    "collateral, triggering liquidations and further selling.",
    "Background on lending protocols: over-collateralised lending lets users borrow against deposits, with liquidation "
    "thresholds that protect lenders when collateral prices fall. The safety of the system depends on accurate prices, "
    "enough liquidation incentive for keepers, and enough market depth to sell seized collateral without crashing the "
    "price. Long-tail assets with thin liquidity are the most dangerous, because a small trade can move the oracle "
    "price and trigger cascading liquidations.",
    "Background on oracles: a price oracle reports an off-chain or cross-market price to a smart contract. Single-source "
    "oracles can be manipulated or can fail silently. Medians of independent sources, time-weighted averages, deviation "
    "thresholds, heartbeat updates and circuit breakers all reduce risk. Each mechanism adds latency, and latency itself "
    "creates risk during fast markets, so protocol designers must balance freshness against resistance to manipulation.",
    "Background on derivatives: perpetual futures track spot prices through a funding rate that transfers payments "
    "between longs and shorts. Rising open interest with positive funding suggests leveraged demand for longs, while "
    "spot-led rallies show strong buying on exchanges with modest funding. Leverage-driven moves are more fragile, "
    "because liquidations of crowded positions can reverse them quickly, creating long wicks and sudden volatility.",
    "Background on rollups: layer-2 rollups execute transactions off the base chain and post compressed data or proofs "
    "back to it. Their fees have two parts: the cost of execution on the rollup and the cost of publishing data to the "
    "base layer. When base-layer gas spikes, rollup fees rise too, though dedicated data availability space can soften "
    "the impact. Sequencers order transactions and can introduce delays or censorship risks if they are centralised.",
    "Background on wash trading: artificial volume inflates rankings and attracts liquidity. Heuristics for detecting it "
    "include repeated trades between the same small set of addresses, round-trip flows that return funds to the origin, "
    "trades with zero net position change, and volume that is unusually high relative to unique traders or liquidity "
    "depth. Each heuristic can misfire on market makers, aggregators or arbitrage bots, so evidence should be combined.",
    "Background on finality: proof-of-stake networks often separate block production from finality. Blocks are produced "
    "quickly, while a finality gadget periodically confirms a chain prefix that cannot be reverted without slashing a "
    "large share of stake. Applications that move money should act on finalized state, and clients that compare the "
    "local clock with the timestamp of the finalized block can detect RPC nodes that are stuck or still syncing.",
    "Background on decentralized compute markets: providers advertise capacity and prices, buyers deposit funds and "
    "request work, and a settlement layer pays providers for verified output. Incentive problems include providers "
    "overstating capacity, buyers abandoning sessions, and collusion to fake demand. Staking, reputation scores, "
    "verifiable metering and penalties for unresponsive providers help align incentives, but they also raise barriers "
    "for new providers who have no history yet.",
    "Background on capacity calibration: a compute provider's advertised throughput determines how much work it can "
    "finish before a channel expires. If a buyer requests more work than the provider can complete in the channel "
    "lifetime, the session cannot settle and the deposit is refunded after the timeout, wasting time and fees. Buyers "
    "should size requests from the provider's measured throughput, the model's cost per token, and the remaining "
    "lifetime of the channel, with a safety margin for queueing and network delays.",
    "Background on model cost: the compute needed to process a token grows roughly with the number of model parameters, "
    "so a fourteen-billion-parameter model needs about twice the work per token of a seven-billion-parameter model. "
    "Prompt tokens and generated tokens both consume compute, but generation is sequential and therefore slower. Long "
    "prompts raise the cost of prefill, while long outputs raise the wall-clock time and the risk of hitting a timeout.",
    "Background on monitoring: a production agent should log, for every session, the provider, deposit, requested and "
    "delivered tokens, latency, outcome and fees. Aggregating these logs reveals which providers are reliable, which RPC "
    "endpoints are slow, and whether failures cluster in time. Alerts should fire on patterns rather than single "
    "events: several consecutive failures, a wallet balance approaching the reserve, or a provider whose completion "
    "rate drops sharply.",
    "Background on wallet hygiene: an autonomous agent's signing key should live only in a secrets store, never in code, "
    "logs or chat. The wallet should keep a reserve for fees, track funds committed to open channels, and reconcile its "
    "local ledger with the chain regularly. Recovery procedures for stuck deposits should be automatic, because manual "
    "intervention is slow and error-prone when the agent runs around the clock.",
    "Background on rate limits: free RPC tiers often cap requests per second and per day. A client that subscribes to "
    "new blocks consumes quota continuously, and bursts during transaction submission can trigger temporary bans. "
    "Clients should measure their own consumption, back off on rate-limit responses, and avoid using a rate-limited "
    "endpoint for critical steps such as closing a channel, where a rejected request can leave the outcome ambiguous.",
    "Background on liquidity fragmentation: when the same asset trades on many chains and pools, each venue holds only a "
    "fraction of total liquidity. Prices diverge, arbitrageurs profit from closing the gaps, and users pay more slippage. "
    "Shared sequencing, intent-based routing, and cross-chain messaging can reduce fragmentation, but each introduces "
    "new trust assumptions and new failure modes when bridges or relayers go down.",
    "Background on validity proofs: zero-knowledge proofs let a verifier check that a computation was performed "
    "correctly without re-executing it. They provide strong guarantees with fast finality, but generating proofs is "
    "expensive and specialised hardware may be needed. Optimistic systems assume correctness and allow challenges "
    "during a dispute window, which is cheaper but slower to finalise and depends on at least one honest watcher.",
    "Background on dispute windows: optimistic settlement gives the counterparty time to contest a claimed outcome. "
    "Longer windows increase security, because watchers have more time to react, but they also delay payment and tie up "
    "capital. Systems that pay providers for compute must choose windows that are long enough to catch fraud yet short "
    "enough that honest providers are not discouraged by slow payouts.",
    "Background on reputation: reputation systems summarise past behaviour into a score that predicts future "
    "reliability. Good scores are hard to fake, decay over time so that old behaviour matters less, and are computed "
    "from data that many independent participants can observe. Scores based only on self-reported data or only on one "
    "buyer's experience are easy to game or too noisy to be useful.",
    "Background on market signals: sentiment indices, funding rates, exchange flows and stablecoin supply changes each "
    "capture a different aspect of market behaviour. None of them is reliable alone. Analysts usually look for "
    "agreement between independent signals, and they treat extreme readings as context rather than as trading "
    "instructions, because similar readings have been followed by very different outcomes in different regimes.",
    "Background on testnets: testnets let developers exercise contracts, clients and economic mechanisms without real "
    "money, but they differ from mainnets in important ways. Faucets distribute tokens with rate limits, validators may "
    "be fewer and less reliable, and network upgrades happen more often. Agents designed for testnets should tolerate "
    "resets, changing runtime versions, and sudden changes in faucet rules.",
    "Background on runtime upgrades: chains with on-chain governance can upgrade their runtime without a hard fork. "
    "Clients must keep their transaction encoding and metadata in sync with the runtime, or their transactions will be "
    "rejected. A careful client checks the runtime version before signing and refuses to proceed if it does not "
    "recognise it, rather than risking malformed transactions that waste fees.",
    "Background on parallelism: running several independent sessions at the same time increases throughput, but it "
    "also multiplies the risks: nonces must be managed so that transactions from the same account do not conflict, the "
    "wallet must reserve fees for every concurrent session, and failures in one session should not cascade into others. "
    "A small, fixed degree of parallelism with careful bookkeeping is usually safer than unbounded concurrency.",
    "Background on cost accounting: an agent that buys compute should track total spend, fees, refunds and the value it "
    "receives per unit of spend. When rewards depend on the amount of verified compute rather than the size of the "
    "deposit, the optimal strategy shifts towards sessions that maximise useful work per fee paid: long inputs, long "
    "outputs, and providers that reliably complete heavy requests within the channel lifetime.",
    "Background on queueing: providers that accept many concurrent sessions can become overloaded, causing latency to "
    "spike and timeouts to multiply. Signals of overload include slower responses to readiness probes, refusals to sign "
    "new offers, and a rising share of recent sessions that ended without payment. Buyers can protect themselves by "
    "checking readiness immediately before opening a session and by preferring providers with spare capacity.",
    "Background on audit trails: every financial action an agent takes should leave a durable record that links the "
    "decision, the inputs that justified it, and the on-chain transaction it produced. Audit trails make it possible to "
    "explain unexpected losses, to prove correct behaviour to counterparties, and to improve the decision rules over "
    "time with evidence rather than intuition.",
    "Background on risk limits: daily spending caps, per-session caps and minimum reserves bound the damage a bug or a "
    "malicious counterparty can do. Limits should be enforced in code, close to the point where funds move, and should "
    "fail closed: if the agent cannot compute how much it has already spent today, it should not spend more until it "
    "can.",
    "Background on clock skew: distributed systems rely on timestamps from many machines whose clocks may differ. Clients "
    "that compare their own clock with block timestamps can detect both local clock drift and lagging nodes, but they "
    "need tolerances wide enough to avoid false alarms and narrow enough to catch real problems before money moves.",
    "Background on graceful degradation: when an external dependency such as an explorer, an RPC node or a provider "
    "fails, a well-designed agent continues with reduced functionality instead of stopping entirely or acting on stale "
    "data. Cached results with explicit expiry times, conservative defaults and clear log messages make degraded "
    "operation safe and visible to the operator.",
    "Background on evaluation: to know whether a strategy works, an agent must compare outcomes before and after a change "
    "using the same metrics over comparable periods. Changes in network conditions, faucet rules or provider behaviour "
    "can mask or mimic the effect of the strategy, so experiments should be small, reversible and measured with enough "
    "samples to distinguish signal from noise.",
]

INSTRUCTIONS = (
    "Instructions for your answer. Write a thorough, well-structured report of at least 5,000 words. Use the background "
    "material above where it is relevant, but add your own reasoning, concrete numbers, worked examples and "
    "counter-arguments. Organise the report into twelve numbered sections with descriptive headings: (1) executive "
    "summary; (2) key concepts and definitions; (3) how the system works step by step; (4) incentives of each "
    "participant; (5) failure modes, with a table of cause, symptom, detection and mitigation; (6) quantitative example "
    "with explicit assumptions and calculations; (7) monitoring metrics and alert thresholds; (8) decision rules an "
    "autonomous agent could implement, written as numbered rules; (9) edge cases and how to handle them; (10) common "
    "mistakes and misconceptions; (11) open questions and areas of uncertainty; (12) a final checklist. Within each "
    "section write several full paragraphs, not just bullet points. Do not stop early: continue until every section is "
    "complete and detailed."
)


def target_words() -> int:
    try:
        n = int(os.environ.get("FLOP_DIRECT_LONG_PROMPT_WORDS") or DEFAULT_WORDS)
    except ValueError:
        n = DEFAULT_WORDS
    return max(300, min(6000, n))


def enabled() -> bool:
    return os.environ.get("FLOP_DIRECT_LONG_PROMPTS", "").strip().lower() not in ("off", "0", "false", "no")


def build(i: int, now: int, words: int = None, extra: str = "") -> str:
    """Đề dài thứ `i`: chủ đề TOPICS[i], tài liệu nền là các đoạn bắt đầu ở vị trí khác nhau theo `i` (bước 7, nguyên tố
    cùng nhau với số đoạn -> thứ tự khác nhau), lặp lại vòng nếu cần cho đủ `words` từ."""
    words = words or target_words()
    n = len(PARAGRAPHS)
    stamp = time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(now))
    head = (f"Research request #{i + 1} ({stamp}).\n\nMain question: {TOPICS[i % len(TOPICS)]}\n"
            + (f"\nAdditional focus: {extra}\n" if extra else "") + "\nBackground material:\n")
    tail = "\n\n" + INSTRUCTIONS
    budget = words - len(head.split()) - len(tail.split())
    parts, used, k = [], 0, 0
    step = 7 if n % 7 else 5
    start = (i * 11) % n
    while used < budget and k < 4 * n:
        p = PARAGRAPHS[(start + k * step) % n]
        k += 1
        parts.append(f"[{len(parts) + 1}] {p}")
        used += len(p.split()) + 1
    return head + "\n\n".join(parts) + tail


def build_all(now: int, extras=None, count: int = None) -> list:
    """Danh sách đề dài (mỗi phiên một đề, flop_direct xoay theo prompt_idx). `extras`: câu hỏi ngắn của operator
    (FLOP_GATEWAY_PROMPTS) ghép làm "trọng tâm thêm" cho đa dạng."""
    extras = [e for e in (extras or []) if e]
    count = count or max(len(TOPICS), len(extras))
    return [build(i, now, extra=(extras[i % len(extras)] if extras else "")) for i in range(count)]
