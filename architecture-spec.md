# Architecture Specification — Solana Nexus Infra

## 1. System Overview

Solana Nexus Infra is an enterprise-grade, event-driven transaction pipeline that ingests Solana transaction data via **Yellowstone gRPC Geyser** streams, processes them through a bounded-memory pipeline, and submits atomic **Jito MEV bundles** to an Agave validator for L1 inclusion. The system incorporates a **bifurcated AI reasoning layer** that splits error classification into a synchronous hot-path (microsecond-gated regex matchers) and an asynchronous out-of-band path (LLM-powered root-cause analysis).

## 2. Data Flow

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Yellowstone gRPC Geyser                          │
│                 (SubscribeUpdate stream, typed protobuf)                 │
└───────────────────────────┬─────────────────────────────────────────────┘
                            │ on("data")
                            ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     GeyserStreamPipeline (Pillar 1)                      │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  Internal Message Buffer (SubscribeUpdate[])                     │  │
│  │  - Pushes updates from onStreamData()                            │  │
│  │  - Backpressure: stream.pause() at highWaterMark (default 1000)  │  │
│  │  - Event-driven dequeueLoop()  (not a busy-loop)                 │  │
│  │  - stream.resume() when buffer ≤ 50% of highWaterMark            │  │
│  │  - Reconnection: exponential backoff, base 1s, cap 60s           │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└───────────────────────────┬─────────────────────────────────────────────┘
                            │ emit("update", SubscribeUpdate)
                            ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                      TransactionDeduplicator                             │
│                                                                         │
│  Internal Map<string, bigint>  (signature → registeredSlot)             │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  isDuplicate(sig, slot)  → boolean                               │  │
│  │  register(sig, slot)     → Map.set + purgeStale(slot)            │  │
│  │  purgeStale: evicts entries where slot - registeredSlot > 151n   │  │
│  │  Clear on circuit-breaker flush                                  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│  Memory bound: ~2.3s window at mainnet throughput                      │
└───────────────────────────┬─────────────────────────────────────────────┘
                            │ (non-duplicate updates)
                            ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     SmartTransactionQueue                                │
│                                                                         │
│  Shared deque of SubscribeUpdate objects                                │
│  Round-robin dispatch to LaneWorkers                                    │
│  Dispatch freezes when SmartCircuitBreaker is OPEN                      │
│  flush() on circuit open — drops queued updates                         │
└───────────┬─────────────────────────────────────────────────────────┬───┘
            │ push to Worker 0          push to Worker 1               │
            ▼                           ▼                              │
┌──────────────────────┐  ┌──────────────────────┐                    │
│    LaneWorker #0     │  │    LaneWorker #1-3    │  ...               │
│                      │  │                      │                    │
│  receiveUpdate()     │  │  receiveUpdate()      │                    │
│  acquire account     │  │  acquire account      │                    │
│  locks via           │  │  locks via            │                    │
│  AccountLockRegistry │  │  AccountLockRegistry  │                    │
└───────────┬──────────┘  └───────────┬──────────┘                    │
            │                         │                               │
            ▼                         ▼                               │
┌──────────────────────────────────────────────────────────────────────┘
│
│  Lane workers assemble bundles:
│  1. Collect pending VersionedTransactions
│  2. Calculate tip via JitoTipEstimator
│  3. Build Jito bundle via JitoBundleBuilder (capacity ≤ 4 tx)
│  4. Submit to Agave Validator (Jito block engine)
│
│  On execution failure:
│  ── Route to FastExecutionGate (hot path)
│  ── If unclassified → AsyncDiagnosticAgent (cold path)
│
▼
┌─────────────────────────────────────────────────────────────────────────┐
│                  Jito Bundle Assembly Engine                             │
│                                                                         │
│  ┌──────────────────────┐    ┌────────────────────────────────────┐    │
│  │   JitoTipEstimator   │    │     JitoBundleBuilder              │    │
│  │                      │    │                                    │    │
│  │   SCALE = 1_000_000n │    │  Capacity gate: length >= 5 → throw│    │
│  │   Gamma tiers:       │    │  Builds SystemProgram.transfer     │    │
│  │     >0.85  → 2.5     │    │  tip instruction                   │    │
│  │     >0.60  → 1.6     │    │  Compiles V0 message               │    │
│  │     ≤0.60  → 1.0     │    │  Signs with payer Keypair          │    │
│  │                      │    │  Appends tip tx at trailing index  │    │
│  │   T_dynamic = max(    │    └────────────────────────────────────┘    │
│  │     1_000,            │                                              │
│  │     min(P_99*γ,       │                                              │
│  │       NP*BC))         │                                              │
│  │                      │                                              │
│  │   Absolute cap:      │                                              │
│  │   100_000_000n        │                                              │
│  │   (0.1 SOL)          │                                              │
│  └──────────────────────┘                                              │
└──────────────────────────┬──────────────────────────────────────────────┘
                           │ bundle → Agave Validator
                           ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                          Agave Validator                                 │
│                   (Jito block engine endpoint)                           │
└─────────────────────────────────────────────────────────────────────────┘
```

## 3. Bifurcated AI Reasoning Layer

The error recovery pipeline splits classification into two distinct paths to balance latency and depth:

```
Transaction Execution Failure
            │
            ▼
┌───────────────────────────────────────────┐
│  FastExecutionGate  (SYNCHRONOUS HOT PATH) │
│  Returns ErrorClassification | null        │
│  Execution: < 1ms, no async, no I/O       │
│                                           │
│  Internal matchers:                       │
│  ┌─────────────────────────────────────┐  │
│  │ Pattern              → Root Cause  │  │
│  ├─────────────────────────────────────┤  │
│  │ 0x1 (Custom)         → Slippage    │  │
│  │ BlockhashNotFound    → Stale       │  │
│  │ 0x1771 (Custom)      → Compute     │  │
│  │ Jito/auction timeout → Jito        │  │
│  └─────────────────────────────────────┘  │
│                                           │
│  Returns: priorityFeeBump +               │
│           tipPercentileBump               │
└────────────────┬──────────────────────────┘
                 │
        ┌────────┴────────┐
        ▼                  ▼
   Classification    null (unclassified)
   (returned to          │
    lane worker)         ▼
                   ┌─────────────────────────────────────────────┐
                   │  AsyncDiagnosticAgent  (ASYNC COLD PATH)     │
                   │                                              │
                   │  Internal queue (max 500 records)            │
                   │  Non-blocking enqueue                        │
                   │  Processed out-of-band via:                  │
                   │    "gpt-4o-mini-blockchain-reasoner" (mock)  │
                   │                                              │
                   │  Output: InferredRule[]                      │
                   │    pattern → regex string                    │
                   │    rootCause → string                        │
                   │    priorityFeeBump → number                  │
                   │                                              │
                   │  Callback: onRulesGenerated()                │
                   │    → Appends new patterns to hot-path        │
                   │      at runtime (no restart)                 │
                   └─────────────────────────────────────────────┘
```

### 3.1 Synchronous Hot Path (`FastExecutionGate`)

- **Execution guarantee**: completes in under 1ms by using pre-compiled `RegExp` objects and pure synchronous iteration.
- **Contract**: `evaluate(logs: string[]): ErrorClassification | null`
  - Returns a typed object with `rootCause`, `priorityFeeBump`, and `tipPercentileBump` when a known error pattern is matched.
  - Returns `null` when no pattern matches — triggering the cold path.
- **Matchers**: 4 built-in patterns targeting the most common Solana execution failures (slippage revert, stale blockhash, compute budget exhaustion, Jito auction timeout).
- **Runtime extensibility**: The `onRulesGenerated` callback from the diagnostic agent can inject new `MatcherDescriptor` entries at runtime, allowing the hot path to learn new failure modes without deployment.

### 3.2 Asynchronous Cold Path (`AsyncDiagnosticAgent`)

- **Queue**: Bounded at 500 records to prevent heap exhaustion under burst failure scenarios.
- **Processing**: A mock LLM endpoint (`gpt-4o-mini-blockchain-reasoner`) is called with the failed signature and raw log payload. In production, this would be a real OpenAI-compatible endpoint.
- **Output**: Structural JSON (`InferredRule[]`) containing regex patterns, root cause labels, and suggested priority fee bumps.
- **Non-blocking**: The active transaction loop is never stalled — enqueue returns immediately, and LLM processing happens in the background via a microtask-scheduled drain.
- **Dynamic updates**: Newly inferred rules are fed back to the hot-path `FastExecutionGate` via the `onRulesGenerated` callback, closing the learning loop.

## 4. Concurrency Lock Strategy

The `AccountLockRegistry` provides **atomic write-lock acquisition** across all lane workers:

1. **Phase 1 (Validation)**: Iterates all requested account public keys. If ANY is already locked, the entire batch is rejected — **no partial locks**.
2. **Phase 2 (Commit)**: Only executes when Phase 1 passes for every account. All accounts are added to the `Set<string>` in a single synchronous tick.
3. **Release**: `releaseLocks()` iterates and deletes. Silently ignores accounts not currently held.
4. **Flush**: `clear()` empties the entire set (used during circuit-breaker OPEN events).

This two-phase approach **guarantees deadlock freedom** — there is no scenario where one worker holds a subset of locks while waiting for another, because the allocation is all-or-nothing.

## 5. Circuit Breaker State Machine

```
                  ┌──────────────────┐
                  │     CLOSED       │
                  │ (normal ops)     │
                  └────────┬─────────┘
                           │ 3 consecutive failures
                           ▼
                  ┌──────────────────┐
           ┌──────│      OPEN        │
           │      │ (pipeline frozen)│
           │      │ (queue flushed)  │
           │      └────────┬─────────┘
           │               │ 15s cooldown timer
           │               ▼
           │      ┌──────────────────┐
           │      │   HALF_OPEN      │
           │      │ (1 test tx)      │
           │      └────────┬─────────┘
           │               │
           │    ┌──────────┴──────────┐
           │    ▼                     ▼
           │ success              failure
           │    │                     │
           └────┘                     │
                  (→ CLOSED)          │
                                      ▼
                             ┌──────────────────┐
                             │      OPEN        │
                             │ (fresh cooldown)  │
                             └──────────────────┘
```

| Transition | Trigger | Effects |
|---|---|---|
| CLOSED → OPEN | `failureCount >= threshold` (default 3) | Emit `"opened"` with `flushQueue: true`; start 15s cooldown timer |
| OPEN → HALF_OPEN | 15s cooldown expires | Emit `"halfOpen"`; allow 1 test transaction |
| HALF_OPEN → CLOSED | Test transaction succeeds | Reset `failureCount = 0`; emit `"closed"` |
| HALF_OPEN → OPEN | Test transaction fails | Trip immediately (no cooldown); emit `"opened"` |

## 6. Fixed-Point Tip Math

The `JitoTipEstimator` uses **1,000,000-scale fixed-point arithmetic** to eliminate floating-point precision loss:

```
SCALE = 1_000_000

gamma = blockUtilizationRate > 0.85 ? 2.5
      : blockUtilizationRate > 0.60 ? 1.6
      : 1.0

gammaScaled   = round(gamma × SCALE)
bribeScaled   = round(bribeCoefficient × SCALE)

candidateA = (P_99 × gammaScaled) / SCALE       // bigint division
candidateB = (netProfit × bribeScaled) / SCALE

T_dynamic = max(ABSOLUTE_MIN_FLOOR, min(candidateA, candidateB))
           where ABSOLUTE_MIN_FLOOR = 1_000n

T_final    = min(T_dynamic, ABSOLUTE_CAP)
           where ABSOLUTE_CAP = 100_000_000n  // 0.1 SOL
```

## 7. Bundle Capacity Constraint

The `JitoBundleBuilder` enforces a strict capacity gate:

- **Input validation**: If `transactions.length >= 5`, throws `"Bundle capacity maximized"`.
- **Tip transaction**: Constructed via `SystemProgram.transfer` targeting the Jito tip account, compiled as a V0 `TransactionMessage`, signed with the payer `Keypair`, and appended at the **trailing index** of the transaction array.
- **Atomic layout**: `[tx₁, tx₂, …, txₙ, tip_tx]`

## 8. Backpressure Strategy

The `GeyserStreamPipeline` uses a **high-water-mark buffer** to absorb burst traffic:

1. Incoming `SubscribeUpdate` objects are pushed into an internal `SubscribeUpdate[]` queue array.
2. When the queue length reaches `highWaterMark`, the gRPC stream is paused at the transport layer via `stream.pause()`.
3. An event-driven dequeue loop (not a busy-loop — awakened by `onStreamData()`) processes items from the buffer, emitting them as typed `"update"` events.
4. When the queue drains below 50% of `highWaterMark`, the stream is resumed via `stream.resume()`.

This prevents V8 heap fragmentation and GC spikes under load.

## 9. Resilience Patterns

- **Reconnection**: Exponential backoff reconnection loop (base: 1 second, cap: 60 seconds) on network drops. Typed `"reconnecting"` event emitted with attempt number and delay.
- **Circuit Breaker**: Opens after 3 consecutive failures; 15-second cooldown; half-open probing for recovery; flushes in-memory queues on open.
- **Graceful Shutdown**: SIGINT/SIGTERM handlers drain in-flight work, stop lane workers, cancel circuit-breaker timers, and clear diagnostic queues before exit.

## 10. Security Considerations

- gRPC connections support x-token authentication for Geyser endpoints.
- Environment variables are validated at startup via Zod schema; invalid config prevents boot.
- No secrets are logged; telemetry redacts sensitive fields.
- Tip accounts are validated against the frozen `JITO_TIP_ACCOUNTS` array.
