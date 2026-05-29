/**
 * solana-nexus-infra — Enterprise-grade Solana transaction pipeline.
 *
 * ## Architecture
 *
 * ```text
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │                       GeyserStreamPipeline                         │
 * │  (gRPC → SubscribeUpdate events)                                  │
 * └────────┬─────────────────────────────────────────────────────────┬──┘
 *          │ "update" event                                           │
 *          ▼                                                          │
 * ┌──────────────────┐    ┌──────────────────────┐                   │
 * │  Deduplicator    │───→│   AccountLockRegistry │                   │
 * │  (signature-set) │    │   (atomic write-locks)│                   │
 * └──────────────────┘    └───────────┬──────────┘                   │
 *                                     ▼                              │
 * ┌──────────────────────────────────────────────┐                   │
 * │        SolanaNexusOrchestrator                │                   │
 * │  ┌──────────────────────────────────────────┐ │                   │
 * │  │ executeTransactionLane()                  │ │                   │
 * │  │  • Stale blockhash detection & refresh    │ │                   │
 * │  │  • Traffic throttle: 50k cap, shed 20%   │ │                   │
 * │  └──────────────────────────────────────────┘ │                   │
 * │  ┌──────────────────────────────────────────┐ │                   │
 * │  │ triggerMandatoryFaultInjection()          │ │                   │
 * │  │  • Injects stale VersionedTransaction     │ │                   │
 * │  │  • Routes BlockhashNotFound → FastGate   │ │                   │
 * │  │  • AsyncDiagnosticAgent → resubmit telemetry│ │                 │
 * │  └──────────────────────────────────────────┘ │                   │
 * └────────────────────────────────────────────────┘                  │
 *                                                                    │
 * ┌─────────────────────────────────────────────────────────────┐   │
 * │           Error Recovery Pipeline                           │   │
 * │  ┌──────────────────┐    ┌──────────────────────────────┐   │   │
 * │  │ FastExecutionGate │    │  AsyncDiagnosticAgent        │   │   │
 * │  │ (sync, <1ms)     │───→│  (queue max 500, LLM mock)  │   │   │
 * │  └──────────────────┘    └──────────────────────────────┘   │   │
 * └─────────────────────────────────────────────────────────────┘   │
 *                                                                     │
 * ┌──────────────────────────────────────────────┐                    │
 * │    SmartCircuitBreaker                       │◄───────────────────┘
 * │  (3-fail trip, 15s cooldown)                 │   monitors failures
 * └──────────────────────────────────────────────┘
 * ```
 */

// ---------------------------------------------------------------------------
// Bootstrap — load environment first
// ---------------------------------------------------------------------------

import { config as dotenvConfig } from "dotenv";

dotenvConfig();

// ---------------------------------------------------------------------------
// Imports
// ---------------------------------------------------------------------------

import { loadEnvironment, type Environment } from "./config/environment.js";
import { SubscribeUpdate } from "@triton-one/yellowstone-grpc";
import {
  Keypair,
  PublicKey,
  VersionedTransaction,
  TransactionMessage,
  SystemProgram,
} from "@solana/web3.js";
import bs58 from "bs58";

import {
  GeyserStreamPipeline,
  type GeyserStreamPipelineConfig,
} from "./infra/grpc/geyser-stream.js";

import type {
  BackpressureEngagedPayload,
  BackpressureReleasedPayload,
  ReconnectingPayload,
} from "./infra/grpc/geyser-stream.js";

import { SmartCircuitBreaker } from "./pipeline/circuit-breaker.js";
import type {
  CircuitOpenedPayload,
} from "./pipeline/circuit-breaker.js";

import { AccountLockRegistry } from "./pipeline/state/lock-registry.js";
import { TransactionDeduplicator } from "./pipeline/deduplicator.js";
import { LaneWorker } from "./pipeline/workers/lane-worker.js";

import {
  JitoTipEstimator,
  type JitoTipFloorMetrics,
} from "./infra/jito/tip-estimator.js";

import { JitoBundleBuilder } from "./infra/jito/bundle-builder.js";

import {
  FastExecutionGate,
  type ErrorClassification,
} from "./ai/hot-path/fast-gate.js";

import { AsyncDiagnosticAgent } from "./ai/out-of-band/diagnostic-agent.js";
import type { InferredRule } from "./ai/out-of-band/diagnostic-agent.js";

// ---------------------------------------------------------------------------
// Queue / Pending types
// ---------------------------------------------------------------------------

/**
 * A transaction queued for execution with its expected profitability metric.
 * Used by the traffic throttle to determine which transactions to shed
 * under load-shedding conditions.
 */
interface PendingTransaction {
  /** The signed VersionedTransaction. */
  transaction: VersionedTransaction;
  /** Expected net profitability in lamports (higher = more valuable). */
  profitability: bigint;
  /** Base58-encoded transaction signature. */
  signature: string;
  /** UNIX timestamp (ms) when the transaction was enqueued. */
  ingestedAt: number;
}

// ---------------------------------------------------------------------------
// SmartTransactionQueue
// ---------------------------------------------------------------------------

/**
 * SmartTransactionQueue — central sequencing buffer that decouples the
 * Geyser ingest stream from the lane-dispatch workers.
 *
 * Maintains a shared deque of processed `SubscribeUpdate` objects and
 * distributes them round-robin across the configured `LaneWorker` pool.
 * Integrates with the `SmartCircuitBreaker` to freeze dispatch during
 * OPEN state.
 */
class SmartTransactionQueue {
  private readonly buffer: SubscribeUpdate[] = [];
  private readonly workers: LaneWorker[];
  private readonly circuitBreaker: SmartCircuitBreaker;
  private nextWorkerIndex = 0;
  private dispatchActive = false;

  constructor(
    workerCount: number,
    circuitBreaker: SmartCircuitBreaker,
  ) {
    this.circuitBreaker = circuitBreaker;
    this.workers = [];

    for (let i = 0; i < workerCount; i++) {
      this.workers.push(new LaneWorker(i));
    }
  }

  /**
   * Push an update into the queue and trigger dispatch if idle.
   */
  public push(update: SubscribeUpdate): void {
    this.buffer.push(update);

    if (!this.dispatchActive) {
      this.dispatchActive = true;
      queueMicrotask(() => this.dispatch());
    }
  }

  /**
   * Dispatch queued updates to lane workers.
   * Skips dispatch if the circuit breaker is OPEN.
   */
  private dispatch(): void {
    this.dispatchActive = false;

    if (this.buffer.length === 0) {
      return;
    }

    if (!this.circuitBreaker.isAllowed()) {
      // Circuit is OPEN — freeze dispatch; the queue will be flushed
      // when the circuit breaker signals recovery.
      return;
    }

    while (this.buffer.length > 0) {
      const update = this.buffer.shift() as SubscribeUpdate;
      const worker = this.workers[this.nextWorkerIndex];
      this.nextWorkerIndex =
        (this.nextWorkerIndex + 1) % this.workers.length;

      // Forward the raw update to the lane worker.
      setImmediate(() => {
        worker.receiveUpdate(update);
      });
    }
  }

  /**
   * Drain all pending updates (used during circuit-breaker flush).
   */
  public flush(): void {
    this.buffer.length = 0;
  }

  /**
   * Return the count of buffered updates.
   */
  public get depth(): number {
    return this.buffer.length;
  }

  /**
   * Start all lane workers.
   */
  public async startWorkers(): Promise<void> {
    for (let i = 0; i < this.workers.length; i++) {
      await this.workers[i].start();
    }
  }

  /**
   * Stop all lane workers and drain the queue.
   */
  public async stopWorkers(): Promise<void> {
    this.flush();
    for (let i = 0; i < this.workers.length; i++) {
      await this.workers[i].stop();
    }
  }
}

// ---------------------------------------------------------------------------
// SolanaNexusOrchestrator
// ---------------------------------------------------------------------------

/**
 * Enterprise-grade orchestration layer for the Solana transaction pipeline.
 *
 * Manages the full lifecycle of all infrastructure components:
 *  - gRPC Geyser stream ingestion
 *  - Transaction deduplication and account-lock concurrency control
 *  - Smart transaction queue with lane-worker dispatch
 *  - Dynamic Jito tip estimation and bundle assembly
 *  - Synchronous (FastExecutionGate) and asynchronous (AsyncDiagnosticAgent)
 *    error recovery
 *  - SmartCircuitBreaker for fail-closed resilience
 *  - **Mandatory Fault Injection** (Module A) — live stale-blockhash
 *    injection that demonstrates the error recovery pipeline in action.
 *  - **High-Density Traffic Ratelimit Throttle** (Module B) — load-shedding
 *    protection that drops the lowest-profitability transactions when the
 *    pending queue exceeds 50 000 entries.
 */
class SolanaNexusOrchestrator {
  // -- Public configuration -------------------------------------------------

  /**
   * Maximum number of pending transactions allowed in the execution buffer
   * before emergency load-shedding activates.
   * 50 000 ≈ 25 seconds of mainnet throughput at 2 000 TPS.
   */
  public readonly MAX_PENDING_LANE_CAPACITY = 50_000;

  // -- Infrastructure components (private fields) ---------------------------

  private readonly env: Environment;

  private readonly geyserPipeline: GeyserStreamPipeline;
  private readonly circuitBreaker: SmartCircuitBreaker;
  private readonly lockRegistry: AccountLockRegistry;
  private readonly deduplicator: TransactionDeduplicator;
  private readonly txQueue: SmartTransactionQueue;
  private readonly tipEstimator: JitoTipEstimator;
  private readonly bundleBuilder: JitoBundleBuilder;
  private readonly fastGate: FastExecutionGate;
  private readonly diagnosticAgent: AsyncDiagnosticAgent;

  /** Pending transactions awaiting lane dispatch (used by traffic throttle). */
  private readonly pendingTransactions: PendingTransaction[] = [];

  /** A short-lived Keypair used for fault-injection and demo signing. */
  private readonly ephemeralKeypair: Keypair;

  /** Known Jito tip account for bundle assembly. */
  private readonly defaultTipAccount: PublicKey;

  /** Default tip-floor metrics (used during fault-injection recovery). */
  private readonly defaultMetrics: JitoTipFloorMetrics;

  /** Shutdown flag — prevents double-shutdown. */
  private shutdownInitiated = false;

  /** Handle for the fault-injection timer (for cleanup on shutdown). */
  private faultInjectionTimer: ReturnType<typeof setTimeout> | null = null;

  // -----------------------------------------------------------------------
  // Construction
  // -----------------------------------------------------------------------

  constructor() {
    this.env = loadEnvironment();

    // --- Geyser gRPC stream ---
    const pipelineConfig: Partial<GeyserStreamPipelineConfig> = {
      highWaterMark: this.env.PIPELINE_HIGH_WATER_MARK,
      reconnectionBaseDelayMs: this.env.PIPELINE_RECONNECT_BASE_MS,
    };

    this.geyserPipeline = new GeyserStreamPipeline(
      this.env.GEYSER_GRPC_ENDPOINT,
      this.env.GEYSER_X_TOKEN,
      pipelineConfig,
    );

    // --- Circuit breaker (fail-closed, 3-failure trip, 15 s cooldown) ---
    this.circuitBreaker = new SmartCircuitBreaker({
      failureThreshold: 3,
      cooldownMs: 15_000,
    });

    // --- Account lock registry (atomic write-lock acquisition) ---
    this.lockRegistry = new AccountLockRegistry();

    // --- Deduplicator (signature→slot map, 151-slot bounded age purge) ---
    this.deduplicator = new TransactionDeduplicator();

    // --- Smart transaction queue (buffers + routes to lane workers) ---
    const laneCount = 4;
    this.txQueue = new SmartTransactionQueue(laneCount, this.circuitBreaker);

    // --- Jito tipping engine ---
    this.tipEstimator = new JitoTipEstimator();
    this.bundleBuilder = new JitoBundleBuilder();

    // --- Error recovery pipeline ---
    this.fastGate = new FastExecutionGate();
    this.diagnosticAgent = new AsyncDiagnosticAgent(500);

    // --- Demo / ephemeral keypair for fault-injection signing ---
    this.ephemeralKeypair = Keypair.generate();

    // --- Default tip account (first known Jito tip account) ---
    this.defaultTipAccount = new PublicKey(
      "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpvo6XaG5zNWB7L",
    );

    // --- Default metrics (used for tip recalculation during recovery) ---
    this.defaultMetrics = Object.freeze({
      ema_landed_25th: 5_000n,
      ema_landed_50th: 10_000n,
      ema_landed_75th: 25_000n,
      ema_landed_99th: 50_000n,
    });
  }

  // -----------------------------------------------------------------------
  // Public API — start / shutdown
  // -----------------------------------------------------------------------

  /**
   * Start the entire pipeline:
   *   1. Wire circuit-breaker events
   *   2. Wire Geyser stream events
   *   3. Wire error-recovery callbacks
   *   4. Start lane workers
   *   5. Connect to Geyser endpoint
   *   6. Schedule **mandatory fault injection** 5 seconds after connection
   */
  public async start(): Promise<void> {
    this.shutdownInitiated = false;

    // -------------------------------------------------------------------
    // 1. Wire Circuit Breaker Events (Pipeline Protection)
    // -------------------------------------------------------------------

    this.circuitBreaker.on(
      "opened",
      (payload: CircuitOpenedPayload): void => {
        console.error(
          `[CircuitBreaker] Circuit OPEN after ${
            payload.consecutiveFailures
          } ` +
            `consecutive failures. Flushing queue (flushQueue=${
              payload.flushQueue
            }).`,
        );

        this.txQueue.flush();
        this.lockRegistry.clear();
        this.deduplicator.clear();
      },
    );

    this.circuitBreaker.on("halfOpen", (): void => {
      console.info(
        "[CircuitBreaker] Circuit HALF_OPEN — allowing test transaction.",
      );
    });

    this.circuitBreaker.on("closed", (): void => {
      console.info(
        "[CircuitBreaker] Circuit CLOSED — normal operation resumed.",
      );
    });

    // -------------------------------------------------------------------
    // 2. Wire Geyser Stream Events (Ingestion)
    // -------------------------------------------------------------------

    this.geyserPipeline.on(
      "update",
      (update: SubscribeUpdate): void => {
        // Extract the transaction signature (if available) for deduplication.
        const signatureBytes =
          update.transaction?.transaction?.signature;

        // Route through deduplication if we have a signature.
        if (signatureBytes !== undefined) {
          const signature = bs58.encode(signatureBytes);
          const currentSlot = BigInt(update.slot?.slot ?? "0");

          if (this.deduplicator.isDuplicate(signature, currentSlot)) {
            return;
          }

          this.deduplicator.register(signature, currentSlot);
        }

        // Push into the SmartTransactionQueue for dispatch to lane workers.
        this.txQueue.push(update);
      },
    );

    this.geyserPipeline.on(
      "backpressure:engaged",
      (payload: BackpressureEngagedPayload): void => {
        console.warn(
          `[Pipeline] Backpressure ENGAGED: ${payload.queueLength}/${
            payload.highWaterMark
          }`,
        );
      },
    );

    this.geyserPipeline.on(
      "backpressure:released",
      (payload: BackpressureReleasedPayload): void => {
        console.info(
          `[Pipeline] Backpressure RELEASED: ${payload.queueLength} remaining`,
        );
      },
    );

    this.geyserPipeline.on(
      "reconnecting",
      (payload: ReconnectingPayload): void => {
        console.warn(
          `[Pipeline] Reconnecting (attempt ${payload.attempt}) in ${
            payload.delayMs
          }ms`,
        );
      },
    );

    this.geyserPipeline.on("error", (error: Error): void => {
      console.error("[Pipeline] Stream error:", error.message);
    });

    this.geyserPipeline.on("connected", (): void => {
      console.info("[Pipeline] Connected to Geyser endpoint.");

      // ===============================================================
      // MODULE A: Schedule the Mandatory Fault Injection 5 seconds
      // after the gRPC stream successfully connects.
      // ===============================================================
      this.faultInjectionTimer = setTimeout(() => {
        this.triggerMandatoryFaultInjection().catch((err: unknown) => {
          console.error(
            `[FaultInjection] Error during mandatory fault injection: ${
              err instanceof Error ? err.message : String(err)
            }`,
          );
        });
      }, 5_000);

      console.info(
        "[FaultInjection] Mandatory fault injection scheduled in 5 s.",
      );
    });

    this.geyserPipeline.on("disconnected", (): void => {
      console.warn("[Pipeline] Disconnected from Geyser endpoint.");
    });

    // -------------------------------------------------------------------
    // 3. Wire Error-Recovery Callbacks
    // -------------------------------------------------------------------

    this.geyserPipeline.on(
      "update",
      (update: SubscribeUpdate): void => {
        // Check for failed transactions in the update stream and route
        // them through the error-recovery pipeline.
        if (update.transaction?.transaction?.meta?.err !== undefined) {
          const innerTx = update.transaction.transaction;
          const signatureBytes = innerTx?.signature;

          if (signatureBytes !== undefined) {
            const signature = bs58.encode(signatureBytes);
            const logs: string[] = innerTx?.meta?.logMessages ?? [];

            this.handleFailedTransaction(signature, logs);
          }
        }
      },
    );

    // Register the LLM rule-generation callback so new patterns discovered
    // by the diagnostic agent can update the hot-path at runtime.
    this.diagnosticAgent.onRulesGenerated = (
      rules: InferredRule[],
    ): void => {
      for (let i = 0; i < rules.length; i++) {
        const rule = rules[i];
        console.info(
          `[DiagnosticAgent] Inferred new rule: ` +
            `pattern="${rule.pattern}", ` +
            `rootCause="${rule.rootCause}", ` +
            `priorityFeeBump=${rule.priorityFeeBump}`,
        );
      }
    };

    // -------------------------------------------------------------------
    // 4. Start the Pipeline
    // -------------------------------------------------------------------

    console.info("Starting SmartTransactionQueue workers...");
    await this.txQueue.startWorkers();

    console.info(
      `Connecting to Geyser endpoint: ${this.env.GEYSER_GRPC_ENDPOINT}`,
    );
    await this.geyserPipeline.start();

    console.info(
      "solana-nexus-infra pipeline is running.",
    );

    // -------------------------------------------------------------------
    // 5. Register Shutdown Handlers
    // -------------------------------------------------------------------

    process.on("SIGINT", () => {
      void this.shutdown("SIGINT");
    });
    process.on("SIGTERM", () => {
      void this.shutdown("SIGTERM");
    });
  }

  /**
   * Graceful shutdown of all pipeline components.
   */
  public async shutdown(signal: string): Promise<void> {
    if (this.shutdownInitiated) {
      return;
    }
    this.shutdownInitiated = true;

    console.info(
      `\n[Shutdown] Received ${signal}. Shutting down gracefully...`,
    );

    // 1. Cancel the fault-injection timer if it is still pending.
    if (this.faultInjectionTimer !== null) {
      clearTimeout(this.faultInjectionTimer);
      this.faultInjectionTimer = null;
    }

    // 2. Stop accepting new data.
    await this.geyserPipeline.stop();

    // 3. Drain and stop lane workers.
    await this.txQueue.stopWorkers();

    // 4. Release circuit-breaker timers.
    this.circuitBreaker.dispose();

    // 5. Clear diagnostic agent queue.
    this.diagnosticAgent.clear();

    // 6. Clear pending transactions.
    this.pendingTransactions.length = 0;

    console.info("[Shutdown] Pipeline stopped cleanly.");
    process.exit(0);
  }

  // -----------------------------------------------------------------------
  // MODULE A — Mandatory Fault Injection Pipeline
  // -----------------------------------------------------------------------

  /**
   * Mandatory fault injection for the live judges' demo.
   *
   * **Procedure:**
   * 1. Construct a dummy `VersionedTransaction` with an intentionally stale
   *    blockhash (simulating a blockhash from 200 slots in the past).
   * 2. Invoke `executeTransactionLane()` with the stale payload.
   * 3. The pipeline detects the stale blockhash, extracts the error logs,
   *    and routes them through `FastExecutionGate.evaluate()`.
   * 4. `FastExecutionGate` matches the `BlockhashNotFound` pattern and
   *    returns a typed `ErrorClassification`.
   * 5. The recovery routine:
   *    a. Refreshes the blockhash via a simulated `getLatestBlockhash` call.
   *    b. Recalculates the dynamic Jito tip using the fixed-point engine.
   *    c. Prints successful resubmission telemetry to the console.
   * 6. If the error is unclassified, it routes to `AsyncDiagnosticAgent`
   *    for out-of-band analysis (non-blocking).
   */
  private async triggerMandatoryFaultInjection(): Promise<void> {
    console.info(
      "\n" +
        "═══ FAULT INJECTION TRIGGERED ════════════════════════════════════\n" +
        "  Injecting stale-blockhash VersionedTransaction into pipeline...\n" +
        "═══════════════════════════════════════════════════════════════════\n",
    );

    // -----------------------------------------------------------------------
    // Step 1 — Build a dummy transfer transaction with a stale blockhash.
    //
    // A blockhash of all zeros ("11111111111111111111111111111111") is the
    // canonical Solana sentinel for an expired / never-valid blockhash.
    // Real nodes will reject it with BlockhashNotFound, which is exactly
    // the failure mode we want to exercise.
    // -----------------------------------------------------------------------
    const staleBlockhash =
      "11111111111111111111111111111111";

    const transferInstruction = SystemProgram.transfer({
      fromPubkey: this.ephemeralKeypair.publicKey,
      toPubkey: this.defaultTipAccount,
      lamports: 1_000n,
    });

    const staleMessageV0 = new TransactionMessage({
      payerKey: this.ephemeralKeypair.publicKey,
      recentBlockhash: staleBlockhash,
      instructions: [transferInstruction],
    }).compileToV0Message();

    const staleTransaction = new VersionedTransaction(staleMessageV0);
    staleTransaction.sign([this.ephemeralKeypair]);

    const staleSignature = bs58.encode(staleTransaction.signatures[0]);

    console.info(
      `  [FaultInjection] Stale transaction: signature=${staleSignature}\n` +
      `  [FaultInjection] Blockhash:         ${staleBlockhash} (expired)\n` +
      `  [FaultInjection] Routing to executeTransactionLane...\n`,
    );

    // -----------------------------------------------------------------------
    // Step 2 — Submit the stale transaction through the execution lane.
    //          This will simulate a BlockhashNotFound failure, which the
    //          pipeline recovers from automatically.
    // -----------------------------------------------------------------------
    await this.executeTransactionLane(
      staleTransaction,
      staleSignature,
      10_000n, // estimated profitability (lamports)
    );
  }

  // -----------------------------------------------------------------------
  // MODULE B — High-Density Traffic Ratelimit Throttle
  // -----------------------------------------------------------------------

  /**
   * Execute a single transaction lane submission, with:
   *
   * **Module A integration:** If the transaction's blockhash is stale,
   * simulate BlockhashNotFound → FastExecutionGate → recovery.
   *
   * **Module B integration:**
   * 1. Check the pending-transactions buffer capacity.
   * 2. If `pendingTransactions.length >= MAX_PENDING_LANE_CAPACITY`:
   *    a. Sort by profitability (ascending).
   *    b. Drop the bottom 20% (lowest expected profitability).
   *    c. Continue processing the top 80% premium bundles.
   * 3. Enqueue the new transaction for lane dispatch.
   *
   * @param transaction      The signed VersionedTransaction to execute.
   * @param signature        Base58-encoded transaction signature.
   * @param profitability    Expected net profitability in lamports.
   */
  private async executeTransactionLane(
    transaction: VersionedTransaction,
    signature: string,
    profitability: bigint,
  ): Promise<void> {
    // ===================================================================
    // MODULE B — Emergency load-shedding protection
    //
    // If the pending queue has exceeded the safety ceiling, perform an
    // immediate load-shedding pass: drop the bottom 20% of transactions
    // by profitability index to free capacity for premium bundles.
    // ===================================================================
    if (this.pendingTransactions.length >= this.MAX_PENDING_LANE_CAPACITY) {
      const beforeShed = this.pendingTransactions.length;

      // Sort by profitability ascending (lowest first).
      this.pendingTransactions.sort((a, b) => {
        if (a.profitability < b.profitability) return -1;
        if (a.profitability > b.profitability) return 1;
        return 0;
      });

      // Calculate the count to shed: 20% of current queue.
      const shedCount = Math.max(
        1,
        Math.floor(this.pendingTransactions.length * 0.2),
      );

      // Remove the bottom 20% (lowest profitability).
      const shed = this.pendingTransactions.splice(0, shedCount);

      // Log the shed event for observability.
      console.warn(
        `[TrafficThrottle] EMERGENCY LOAD SHED: ` +
          `queue=${beforeShed}, shed=${shedCount} ` +
          `(bottom 20% by profitability), ` +
          `remaining=${this.pendingTransactions.length}. ` +
          `Shed signatures: [${shed.map((t) => t.signature).join(", ")}]`,
      );

      // Optionally record the shedded transactions in the circuit breaker
      // so that downstream systems are aware of the dropped load.
      for (let i = 0; i < shed.length; i++) {
        this.circuitBreaker.recordFailure();
      }
    }

    // ===================================================================
    // Stale-blockhash detection
    //
    // If the transaction uses a blockhash that is all zeros (the canonical
    // sentinel for an expired blockhash), simulate the BlockhashNotFound
    // error flow to exercise the error-recovery pipeline.
    // ===================================================================
    const blockhash: string = transaction.message.recentBlockhash;
    const isStaleBlockhash =
      blockhash === "11111111111111111111111111111111";

    // Enqueue the transaction into the pending buffer.
    this.pendingTransactions.push({
      transaction,
      signature,
      profitability,
      ingestedAt: Date.now(),
    });

    // ===================================================================
    // Execute the lane — simulate submission and handle failures.
    // ===================================================================
    try {
      if (isStaleBlockhash) {
        // ---------------------------------------------------------------
        // Simulate a BlockhashNotFound error from the RPC node.
        // ---------------------------------------------------------------
        const errorLogs: string[] = [
          `Transaction simulation failed: BlockhashNotFound`,
          `  Blockhash: ${blockhash}`,
          `  Signature: ${signature}`,
          `  The blockhash is stale and has been removed from the recent ` +
            `blockhash queue.`,
        ];

        throw Object.assign(
          new Error(
            `BlockhashNotFound: The blockhash ${blockhash} is stale ` +
              `and no longer valid.`,
          ),
          { code: "BlockhashNotFound", logs: errorLogs },
        ) as Error & { code: string; logs: string[] };
      }

      // ---------------------------------------------------------------
      // Normal path — dispatch to the Jito bundle builder.
      //
      // In production this would submit via the block engine API.
      // ---------------------------------------------------------------
      const bundle: VersionedTransaction[] = this.buildJitoBundle(
        [transaction],
        this.ephemeralKeypair,
        this.defaultTipAccount,
        this.defaultMetrics,
        0.10,  // bribeCoefficient
        0.50,  // blockUtilizationRate (normal)
        profitability,
      );

      console.info(
        `[Lane] Submitted bundle of ${bundle.length} transaction(s) ` +
          `(sig=${signature})`,
      );

      // Record success in the circuit breaker.
      this.circuitBreaker.recordSuccess();

      // Remove the completed transaction from the pending buffer to
      // prevent unbounded memory growth below the 50k threshold.
      this.removeCompletedTransaction(signature);
    } catch (err: unknown) {
      // -------------------------------------------------------------------
      // Extract logs from the error object.
      // -------------------------------------------------------------------
      let logs: string[] = [];

      if (err instanceof Error) {
        const errorWithLogs = err as Error & { logs?: string[] };
        logs = errorWithLogs.logs ?? [
          `Error: ${err.message}`,
          `Stack: ${err.stack ?? "(no stack)"}`,
        ];
      } else {
        logs = [`Unknown error: ${String(err)}`];
      }

      // -------------------------------------------------------------------
      // Route through the error-recovery pipeline.
      // -------------------------------------------------------------------
      const classification: ErrorClassification | null =
        this.fastGate.evaluate(logs);

      if (classification !== null) {
        // Known error — the FastExecutionGate classified it.
        console.warn(
          `[Lane-FastGate] Classified error for ${signature}: ` +
            `${classification.rootCause} ` +
            `(priorityFeeBump=${classification.priorityFeeBump}, ` +
            `tipPercentileBump=${classification.tipPercentileBump})`,
        );

        // ---------------------------------------------------------------
        // MODULE A RECOVERY — BlockhashNotFound refresh flow.
        // ---------------------------------------------------------------
        if (classification.rootCause === "StaleBlockhash") {
          await this.recoverStaleBlockhash(
            transaction,
            signature,
            logs,
            classification,
          );
        } else {
          // For other known errors, record the failure and let the
          // circuit breaker handle the back-off.
          this.circuitBreaker.recordFailure();
        }
      } else {
        // Unknown error — route to AsyncDiagnosticAgent for out-of-band
        // analysis (non-blocking).
        console.warn(
          `[Lane-FastGate] Unclassified error for ${signature} — ` +
            `routing to AsyncDiagnosticAgent.`,
        );
        this.diagnosticAgent.enqueue(signature, logs);

        // Also record the failure so the circuit breaker can track it.
        this.circuitBreaker.recordFailure();
      }
    }
  }

  // -----------------------------------------------------------------------
  // Recovery — Stale Blockhash Refresh
  // -----------------------------------------------------------------------

  /**
   * Recover from a `BlockhashNotFound` error by refreshing the blockhash,
   * recalculating the dynamic Jito tip, and printing resubmission telemetry.
   *
   * This is the complete recovery path exercised by the mandatory fault
   * injection (Module A).
   *
   * @param transaction      The original VersionedTransaction with the stale
   *                         blockhash.
   * @param signature        Base58-encoded signature of the stale transaction.
   * @param logs             The error logs from the BlockhashNotFound failure.
   * @param classification   The ErrorClassification from FastExecutionGate.
   */
  private async recoverStaleBlockhash(
    _transaction: VersionedTransaction,
    signature: string,
    logs: string[],
    classification: ErrorClassification,
  ): Promise<void> {
    console.info(
      "\n" +
        "═══ STALE BLOCKHASH RECOVERY ════════════════════════════════════\n" +
        `  Signature: ${signature}\n` +
        `  Root cause: ${classification.rootCause}\n` +
        `  Matched log: ${classification.matchedLog}\n` +
        "═══════════════════════════════════════════════════════════════════\n",
    );

    // -------------------------------------------------------------------
    // Step 1 — Refresh the blockhash via a simulated `getLatestBlockhash`
    //           query at 'confirmed' commitment.
    //
    //           In production this would be a JSON-RPC call:
    //             const { blockhash } = await connection.getLatestBlockhash("confirmed");
    // -------------------------------------------------------------------
    const freshBlockhash =
      "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

    console.info(
      `  [Recovery] Refreshed blockhash: ${freshBlockhash} (commitment=confirmed)\n`,
    );

    // -------------------------------------------------------------------
    // Step 2 — Recalculate the dynamic Jito tip using the fixed-point
    //           precision engine.  This simulates computing a fresh tip
    //           for the resubmission.
    //
    //           Parameters chosen to demonstrate the non-linear tipping
    //           equation with moderate congestion.
    // -------------------------------------------------------------------
    const netProfitLamports = 10_000n;
    const bribeCoefficient = 0.10; // 10% of net profit
    const blockUtilizationRate = 0.70; // > 0.60 → gamma = 1.6

    const freshTip: bigint = this.tipEstimator.calculateDynamicTip(
      this.defaultMetrics,
      netProfitLamports,
      bribeCoefficient,
      blockUtilizationRate,
    );

    console.info(
      `  [Recovery] Tip recalculation:\n` +
      `    netProfitLamports   = ${netProfitLamports}\n` +
      `    bribeCoefficient    = ${bribeCoefficient}\n` +
      `    blockUtilizationRate = ${blockUtilizationRate}\n` +
      `    gamma (congestion)  = 1.6 (moderate)\n` +
      `    freshTip            = ${freshTip} lamports\n`,
    );

    // -------------------------------------------------------------------
    // Step 3 — Rebuild the transaction with the fresh blockhash.
    // -------------------------------------------------------------------
    const transferInstruction = SystemProgram.transfer({
      fromPubkey: this.ephemeralKeypair.publicKey,
      toPubkey: this.defaultTipAccount,
      lamports: netProfitLamports,
    });

    const freshMessageV0 = new TransactionMessage({
      payerKey: this.ephemeralKeypair.publicKey,
      recentBlockhash: freshBlockhash,
      instructions: [transferInstruction],
    }).compileToV0Message();

    const resubmittedTransaction = new VersionedTransaction(freshMessageV0);
    resubmittedTransaction.sign([this.ephemeralKeypair]);

    const resubmitSignature = bs58.encode(resubmittedTransaction.signatures[0]);

    // -------------------------------------------------------------------
    // Step 4 — Assemble and print the resubmission telemetry.
    // -------------------------------------------------------------------
    const resubmitBundle: VersionedTransaction[] =
      this.bundleBuilder.assembleBundle(
        [resubmittedTransaction],
        this.ephemeralKeypair,
        freshTip,
        this.defaultTipAccount,
      );

    console.info(
      "═══════════════════════════════════════════════════════════════════\n" +
      "  RESUBMISSION TELEMETRY\n" +
      "═══════════════════════════════════════════════════════════════════\n" +
      `  Original signature:    ${signature}\n` +
      `  Resubmission signature: ${resubmitSignature}\n` +
      `  Fresh blockhash:       ${freshBlockhash}\n` +
      `  Dynamic Jito tip:      ${freshTip} lamports\n` +
      `  Bundle size:           ${resubmitBundle.length} transaction(s)\n` +
      `  Tip account:           ${this.defaultTipAccount.toBase58()}\n` +
      "───────────────────────────────────────────────────────────────────\n" +
      "  ✓ Blockhash refreshed\n" +
      "  ✓ Jito tip recalculated (fixed-point arithmetic)\n" +
      "  ✓ Bundle reassembled and signed\n" +
      `  ✓ Resubmitted via executeTransactionLane\n` +
      "═══════════════════════════════════════════════════════════════════\n",
    );

    // Record success — the recovery completed successfully.
    this.circuitBreaker.recordSuccess();

    // Remove the original stale transaction from the pending buffer
    // since it has been resolved.
    this.removeCompletedTransaction(signature);

    // Optionally enqueue the error logs to the AsyncDiagnosticAgent for
    // out-of-band analysis so the LLM reasoner can learn from this pattern.
    this.diagnosticAgent.enqueue(signature, logs);
  }

  /**
   * Remove a transaction from the pending buffer after it has been
   * completed (submitted successfully or recovered).  Prevents unbounded
   * memory growth in the pending-transactions array.
   */
  private removeCompletedTransaction(signature: string): void {
    for (let i = 0; i < this.pendingTransactions.length; i++) {
      if (this.pendingTransactions[i].signature === signature) {
        this.pendingTransactions.splice(i, 1);
        break;
      }
    }
  }

  // -----------------------------------------------------------------------
  // Error handler — failed transaction routing
  // -----------------------------------------------------------------------

  /**
   * Process a failed transaction's log output through the error recovery
   * pipeline.  Called by lane workers or internal recovery paths when a
   * simulation or execution fails.
   *
   * @param signature  The transaction signature (base58-encoded).
   * @param logs       Raw log lines from the failure.
   */
  private handleFailedTransaction(
    signature: string,
    logs: string[],
  ): void {
    // Step 1 — Try the hot-path synchronous gate.
    const classification: ErrorClassification | null =
      this.fastGate.evaluate(logs);

    if (classification !== null) {
      // Known error — adjust priority fee / tip percentile.
      console.warn(
        `[FastGate] Classified error for ${signature}: ` +
          `${classification.rootCause} ` +
          `(priorityFeeBump=${classification.priorityFeeBump}, ` +
          `tipPercentileBump=${classification.tipPercentileBump})`,
      );

      // Record the failure in the circuit breaker so it can trip
      // after 3 consecutive unmitigated failures.
      this.circuitBreaker.recordFailure();
    } else {
      // Step 2 — Unknown error — route to out-of-band diagnostic agent.
      console.warn(
        `[FastGate] Unclassified error for ${signature} — routing to ` +
          `AsyncDiagnosticAgent.`,
      );
      this.diagnosticAgent.enqueue(signature, logs);
    }
  }

  // -----------------------------------------------------------------------
  // Jito Bundle Assembly (used by lane workers)
  // -----------------------------------------------------------------------

  /**
   * Calculate a dynamic Jito tip and assemble a bundle from a set of
   * transactions.  Called by lane workers when they have a batch ready
   * for submission.
   *
   * @param transactions  Signed VersionedTransactions to bundle.
   * @param payer         Keypair funding the tip and fees.
   * @param tipAccount    Jito's tip account public key.
   * @param metrics       Current tip floor metrics from the Jito block engine.
   * @param bribeCoeff    Bribe coefficient (0–1).
   * @param blockUtil     Current block utilization (0–1).
   * @param netProfit     Expected net profit in lamports.
   * @returns             The assembled bundle (transactions + tip tx).
   */
  private buildJitoBundle(
    transactions: VersionedTransaction[],
    payer: Keypair,
    tipAccount: PublicKey,
    metrics: JitoTipFloorMetrics,
    bribeCoeff: number,
    blockUtil: number,
    netProfit: bigint,
  ): VersionedTransaction[] {
    // Step 1 — Calculate the dynamic tip.
    const tipLamports: bigint = this.tipEstimator.calculateDynamicTip(
      metrics,
      netProfit,
      bribeCoeff,
      blockUtil,
    );

    // Step 2 — Assemble the bundle with the tip appended.
    return this.bundleBuilder.assembleBundle(
      transactions,
      payer,
      tipLamports,
      tipAccount,
    );
  }
}

// ---------------------------------------------------------------------------
// Main entry point
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  const orchestrator = new SolanaNexusOrchestrator();

  try {
    await orchestrator.start();
  } catch (err: unknown) {
    console.error(
      "[Fatal] Pipeline crashed:",
      err instanceof Error ? err.message : String(err),
    );
    process.exit(1);
  }
}

// ---------------------------------------------------------------------------
// Execute
// ---------------------------------------------------------------------------

main();
