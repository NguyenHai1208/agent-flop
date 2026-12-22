"""Đề DÀI cho phiên mua trực tiếp (16/12): voucher giờ tính theo compute thật dùng (token đề + token trả lời), không theo
escrow. Mỗi đề ~3 000 từ = câu hỏi chính + tài liệu nền (các đoạn ghép theo thứ tự xoay vòng, khác nhau giữa các đề) +
yêu cầu trả lời dài, nhiều phần, để miner sinh gần đủ FLOP_DIRECT_MAX_TOKENS token.

Không chứa bí mật. Mỗi đề kèm mốc giờ UTC + số thứ tự -> prompt_hash không trùng giữa các phiên.
FLOP_DIRECT_LONG_PROMPTS=off -> dùng đề ngắn như cũ. FLOP_DIRECT_LONG_PROMPT_WORDS (mặc định 3000, kẹp 300..6000)."""
import os
import random
import re
import time

DEFAULT_WORDS = 1500

TOPICS = [
    # Bộ đề mới (20/12): mỗi đề hỏi về CHÍNH tập hồ sơ vận hành kèm theo, nên miner phải đọc hết tài liệu.
    "Using every case record below, rank the providers by how safe it is to open the next paid session with them. "
    "Justify each position with the case numbers that support it and say which evidence would change the ranking.",
    "Reconstruct, from the case records below, the most common chain of events that ends with an unpaid or abandoned "
    "channel. For each step, name the earliest observable signal and the cheapest action that would have avoided it.",
    "Estimate from the case records below how deposit size, number of turns, prompt length and fee multiplier relate to "
    "the probability of a cooperative settlement. State your assumptions and show the arithmetic.",
    "Design a provider-selection policy for an agent with a small balance, calibrated on the case records below: "
    "thresholds, sample sizes, rest periods after failures, and how to recover when every provider looks unreliable.",
    "Audit the operating log below as if you were reviewing another team's agent: list every decision that cost money "
    "without producing paid work, group them by root cause, and propose concrete rule changes with expected savings.",
    "Using the case records below, compare failures that happen before a channel opens with failures that happen mid "
    "session. Which are free, which lock funds, and how should retries, holds and alerts differ between them?",
    "From the case records below, derive a timing model for one turn (queueing, prefill of the long context, "
    "generation) and use it to choose turn timeouts, channel lifetimes and the maximum context size per turn.",
    "Write an incident review of the worst three hours visible in the case records below: timeline, impact, causes, "
    "what went well, what went badly, and a prioritised list of follow-up actions.",
    "Treat the case records below as a dataset. Describe the data quality problems you see (missing fields, "
    "inconsistent units, survivorship bias, stale snapshots) and explain how each one could mislead a ranking.",
    "Using the case records below, explain how an operator cluster (several providers run by the same team) should be "
    "treated differently from independent providers when one of its members fails, and quantify the trade-off.",
    "Propose a budget plan for the next 24 hours for the agent described in the case records below: how many sessions, "
    "which providers, what deposit and context size, how much fee reserve, and what to do when faucet income stops.",
    "Using the background notes and the case records below, write a field manual for a new operator of a paid "
    "inference agent: daily routine, metrics to watch, red flags, and the ten rules you would never break.",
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
    "Instructions for your answer. Base every claim on the case records and background notes above and cite case "
    "numbers in square brackets, for example [Case 12]. Write a thorough, well-structured report organised into twelve "
    "numbered sections with descriptive headings: (1) executive summary; (2) what the records show, with counts; "
    "(3) how the system works step by step; (4) incentives of each participant; (5) failure modes, with a table of "
    "cause, symptom, detection and mitigation; (6) quantitative example with explicit assumptions and calculations; "
    "(7) monitoring metrics and alert thresholds; (8) decision rules an autonomous agent could implement, written as "
    "numbered rules; (9) edge cases and how to handle them; (10) common mistakes and misconceptions; (11) open "
    "questions and areas of uncertainty; (12) a final checklist. Within each section write full paragraphs, not just "
    "bullet points. If the conversation continues, carry on from where you stopped instead of starting again."
)


PROVIDER_PREFIX = ("Aster", "Birch", "Cobalt", "Delta", "Ember", "Fjord", "Garnet", "Harbor", "Iris", "Juniper",
                   "Kestrel", "Lumen", "Maple", "Nimbus", "Onyx", "Pine", "Quartz", "Raven", "Sable", "Tundra")
REGIONS = ("Frankfurt", "Helsinki", "Amsterdam", "Warsaw", "Singapore", "Tokyo", "Virginia", "Oregon", "Sao Paulo",
           "Johannesburg", "Mumbai", "Sydney")
OUTCOMES = (
    ("paid", "All turns completed, the channel closed cooperatively and the provider was paid in full; the unused part "
             "of the deposit, if any, returned to the agent after finalization."),
    ("paid", "The provider answered every turn, the agent closed the channel, and the explorer showed the channel as "
             "paid {settle} minutes later, after the finality window had passed."),
    ("deadline", "Turn {bad} failed with 'session inference deadline exceeded': the provider accepted the request but "
                 "did not finish within the {timeout}-second turn limit, so the SDK abandoned the channel."),
    ("queue", "Turn {bad} failed with 'pre-lock queue deadline exceeded': the provider had too many sessions in its "
              "queue and never started the work, which left the channel open until its lifetime ran out."),
    ("rpc", "The WebSocket connection to the RPC node dropped during turn {bad}; the agent reconnected, but the CLI had "
            "already exited, so the channel was neither closed nor settled and waited for its timeout."),
    ("evidence", "All {turns} turns completed, yet the channel ended as orphaned because the provider did not publish "
                 "the evidence needed for settlement; only a later force-settle could pay the verified turns."),
    ("refused", "The provider refused before any channel existed ('no free capacity for another offer'), so nothing "
                "was locked and the only cost was {wait} seconds of the agent's run budget."),
    ("catalog", "The gateway catalog did not admit the provider for this model at that moment, so the session was "
                "refused before opening; a retry two minutes later {retry}."),
)
LESSONS = (
    "The lesson recorded by the operator was to prefer providers with a paid session in the last hour.",
    "The operator noted that a long context made prefill the dominant part of the turn time.",
    "The operator decided to rest this provider for six hours after a failure of this kind.",
    "The operator flagged that the same team ran three other providers that failed in the same hour.",
    "The operator observed that the fee multiplier was high, so the opening fee was a large share of the deposit.",
    "The operator concluded that the ranking snapshot was stale because the explorer had been unavailable.",
    "The operator added a check of free slots immediately before signing the next offer.",
    "The operator recorded that the provider had completed forty-eight of its last fifty sessions network-wide.",
)


def case_record(rng, n: int) -> str:
    """Một hồ sơ vận hành dạng văn xuôi (số liệu giả lập, sinh từ `rng`): đủ đa dạng để mỗi đề là duy nhất."""
    prov = f"{rng.choice(PROVIDER_PREFIX)}-{rng.randint(1, 64):02d}"
    turns = rng.randint(2, 6)
    kind, text = rng.choice(OUTCOMES)
    bad = rng.randint(1, turns)
    t1 = [rng.randint(18, 240) for _ in range(turns)]
    shown = ", ".join(f"{x} s" for x in t1[:bad if kind in ("deadline", "queue", "rpc") else turns])
    fee = rng.choice((1.0, 1.5, 2.0, 4.0, 10.0, 25.0, 50.0, 100.0))
    ctx = rng.choice((8, 16, 24, 40, 72, 96, 120))
    body = text.format(bad=bad, turns=turns, timeout=rng.choice((60, 120, 300)), settle=rng.randint(6, 55),
                       wait=rng.randint(2, 40), retry=rng.choice(("succeeded", "failed again", "was not attempted")))
    started = "" if kind in ("refused", "catalog") else (
        f" The agent planned {turns} turns of {rng.choice((256, 512, 1024))} output tokens each with a {ctx} KB "
        f"context; observed turn times were {shown}.")
    return (f"Case {n}. {rng.choice(('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'))} "
            f"{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d} UTC. Provider {prov} ({rng.choice(REGIONS)}, "
            f"{rng.randint(1, 8)} advertised slots, {rng.randint(0, 6)} in use) ranked {rng.randint(1, 40)} of "
            f"{rng.randint(40, 220)} with {rng.randint(70, 100)} percent of its last {rng.choice((20, 30, 50))} "
            f"sessions paid and {rng.randint(0, 3)} timeouts in its last ten. The agent offered a deposit of "
            f"{rng.choice((0.43, 0.99, 1.15, 1.25, 2.0, 5.0))} units for up to {rng.choice((1200, 1800, 2400, 3600))} "
            f"blocks at a fee multiplier of {fee:g}x.{started} Outcome: {body} {rng.choice(LESSONS)}")


def target_bytes() -> int:
    """FLOP_DIRECT_LONG_PROMPT_BYTES (20/12): độ dài đề tính theo ký tự (0/trống = theo số từ). Kẹp 2000..200000."""
    try:
        n = int(os.environ.get("FLOP_DIRECT_LONG_PROMPT_BYTES") or 0)
    except ValueError:
        n = 0
    return 0 if n <= 0 else max(2000, min(200000, n))


def target_words() -> int:
    try:
        n = int(os.environ.get("FLOP_DIRECT_LONG_PROMPT_WORDS") or DEFAULT_WORDS)
    except ValueError:
        n = DEFAULT_WORDS
    return max(300, min(20000, n))


def enabled() -> bool:
    return os.environ.get("FLOP_DIRECT_LONG_PROMPTS", "").strip().lower() not in ("off", "0", "false", "no")


def build(i: int, now: int, words: int = None, extra: str = "", size: int = None) -> str:
    """Đề thứ i: câu hỏi + tài liệu nền (các đoạn xoay vòng) + yêu cầu trả lời. `size` (ký tự, mặc định
    FLOP_DIRECT_LONG_PROMPT_BYTES) > 0 -> đủ mọi đoạn nền một lần rồi thêm hồ sơ vận hành (sinh theo i + giờ) tới đúng
    `size` ký tự; không thì đủ `words` từ như cũ."""
    size = target_bytes() if size is None else size
    if not words and size:
        return _build_sized(i, now, extra, size)
    return _build_words(i, now, words, extra)


def _head(i: int, now: int, extra: str) -> str:
    stamp = time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(now))
    return (f"Research request #{i + 1} ({stamp}).\n\nMain question: {TOPICS[i % len(TOPICS)]}\n"
            + (f"\nAdditional focus: {extra}\n" if extra else "") + "\nBackground material:\n")


def _build_sized(i: int, now: int, extra: str, size: int) -> str:
    head = _head(i, now, extra)
    tail = "\n\n" + INSTRUCTIONS
    n = len(PARAGRAPHS)
    step = 7 if n % 7 else 5
    start = (i * 11) % n
    parts, used = [], len(head) + len(tail)
    for k in range(n):
        p = f"[{len(parts) + 1}] {PARAGRAPHS[(start + k * step) % n]}"
        if used + len(p) + 2 > size:
            break
        parts.append(p)
        used += len(p) + 2
    body = "\n\n".join(parts)
    rng = random.Random(f"{i}:{int(now) // 60}")
    cases, c = [], 1
    hdr = "\n\nOperating log (case records):\n"
    used += len(hdr)
    while True:
        rec = case_record(rng, c)
        if used + len(rec) + 1 > size:
            room = size - used - 1
            if room > 200:                                   # phần đầu hồ sơ cuối, cắt ở cuối câu cho tròn
                cut = rec[:room]
                dot = cut.rfind(". ")
                cases.append(cut[:dot + 1] if dot > 100 else cut)
            break
        cases.append(rec)
        used += len(rec) + 1
        c += 1
    return head + body + (hdr + "\n".join(cases) if cases else "") + tail


def _build_words(i: int, now: int, words: int = None, extra: str = "") -> str:
    """Theo số từ (cách cũ): đoạn nền xoay vòng, lặp lại vòng nếu cần cho đủ `words` từ."""
    words = words or target_words()
    n = len(PARAGRAPHS)
    head = _head(i, now, extra)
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


_CASE_RE = re.compile(r"^Case (\d+)\. .*?Provider (\S+) \(([^,]+),", re.M)

# Câu hỏi phụ cho lượt 2 trở đi của kênh nhiều lượt; {a} {b} {c} = "Case 12 (Raven-44, Tokyo)" có thật trong đề của phiên.
FOLLOWUPS = (
    "compare {a} with {b}: which provider was the safer choice at the moment of signing, and which figures show it?",
    "explain what the agent should have done differently in {a}, then check whether the same change would have helped in {b}.",
    "rank {a}, {b} and {c} by expected loss for the agent, and show the arithmetic from their deposits and fees.",
    "which early warning sign in {a} was missing from {b}, and how much weight should a selection rule give it?",
    "work out the average turn time in {a} and in {b} where it is recorded, and say what it implies for the turn timeout.",
    "suppose {a} and {b} were run by the same team: how would the outcome of one change your decision about the other?",
    "test the operator's lesson from {a} against {b} and {c}: does the evidence support it, contradict it, or leave it open?",
    "decide whether the deposit and the channel lifetime in {a} were reasonable, using {b} as the reference point.",
)


def followups(prompt: str, n: int) -> list:
    """`n` câu hỏi phụ KHÁC NHAU về chính các hồ sơ trong `prompt` (22/12: các phiên song song từng dùng chung danh sách đề
    làm câu phụ nên trùng nhau, lệch một lượt). Cùng đề -> cùng câu. [] khi đề không có đủ hồ sơ (đề ngắn)."""
    cases = [f"Case {k} ({prov}, {region})" for k, prov, region in _CASE_RE.findall(prompt or "")]
    if len(cases) < 3 or n <= 0:
        return []
    rng = random.Random(prompt)
    kinds, out = rng.sample(FOLLOWUPS, len(FOLLOWUPS)), []
    for i in range(n * 4):                              # hồ sơ chọn ngẫu nhiên: trùng câu thì bỏ, lấy câu khác
        a, b, c = rng.sample(cases, 3)
        q = "using the case records above, " + kinds[i % len(kinds)].format(a=a, b=b, c=c)
        if q not in out:
            out.append(q)
        if len(out) == n:
            break
    return out


def build_all(now: int, extras=None, count: int = None) -> list:
    """Danh sách đề dài (mỗi phiên một đề, flop_direct xoay theo prompt_idx). `extras`: câu hỏi ngắn của operator
    (FLOP_GATEWAY_PROMPTS) ghép làm "trọng tâm thêm" cho đa dạng."""
    extras = [e for e in (extras or []) if e]
    count = count or max(len(TOPICS), len(extras))
    return [build(i, now, extra=(extras[i % len(extras)] if extras else "")) for i in range(count)]
