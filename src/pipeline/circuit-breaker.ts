import { EventEmitter } from "events";

// ---------------------------------------------------------------------------
// State & Types
// ---------------------------------------------------------------------------

/**
 * Circuit-breaker states.
 *
 * - **CLOSED**: Normal operation.  Transactions flow through the pipeline.
 * - **OPEN**:  Circuit tripped.  Pipeline is frozen; queue is flushed.
 *               A cooldown timer is running before a test is allowed.
 * - **HALF_OPEN**: A single test transaction is allowed through.  If it
 *                   succeeds the circuit closes; if it fails the circuit
 *                   re-opens instantly.
 */
export enum CircuitState {
  CLOSED = "CLOSED",
  OPEN = "OPEN",
  HALF_OPEN = "HALF_OPEN",
}

/**
 * Payload delivered with the `"opened"` event.
 */
export interface CircuitOpenedPayload {
  /** Always `true` — signals the pipeline to flush its in-memory queue. */
  flushQueue: true;
  /** Number of consecutive failures that caused the trip. */
  consecutiveFailures: number;
}

/**
 * Configuration for `SmartCircuitBreaker`.
 */
export interface SmartCircuitBreakerConfig {
  /**
   * Number of consecutive failures before the circuit trips from
   * CLOSED → OPEN.  Default: `3`.
   */
  failureThreshold: number;
  /**
   * Milliseconds the circuit stays OPEN before transitioning to
   * HALF_OPEN for a test.  Default: `15_000` (15 s).
   */
  cooldownMs: number;
}

const DEFAULT_CONFIG: SmartCircuitBreakerConfig = {
  failureThreshold: 3,
  cooldownMs: 15_000,
};

// ---------------------------------------------------------------------------
// Events interface
// ---------------------------------------------------------------------------

export interface SmartCircuitBreakerEvents {
  /**
   * Fired when the circuit transitions CLOSED → OPEN.
   * The pipeline MUST flush its in-memory queue upon receipt.
   */
  opened: (payload: CircuitOpenedPayload) => void;

  /**
   * Fired when the circuit transitions OPEN → HALF_OPEN after the
   * cooldown timer expires.  The pipeline may send a single test
   * transaction.
   */
  halfOpen: () => void;

  /**
   * Fired when the circuit transitions HALF_OPEN (or CLOSED) → CLOSED
   * after a successful test or manual reset.
   */
  closed: () => void;
}

// ---------------------------------------------------------------------------
// EventEmitter declaration merging
// ---------------------------------------------------------------------------

export interface SmartCircuitBreaker {
  on: <K extends keyof SmartCircuitBreakerEvents>(
    event: K,
    listener: SmartCircuitBreakerEvents[K],
  ) => this;

  once: <K extends keyof SmartCircuitBreakerEvents>(
    event: K,
    listener: SmartCircuitBreakerEvents[K],
  ) => this;

  emit: <K extends keyof SmartCircuitBreakerEvents>(
    event: K,
    ...args: Parameters<SmartCircuitBreakerEvents[K]>
  ) => boolean;

  addListener: <K extends keyof SmartCircuitBreakerEvents>(
    event: K,
    listener: SmartCircuitBreakerEvents[K],
  ) => this;

  removeListener: <K extends keyof SmartCircuitBreakerEvents>(
    event: K,
    listener: SmartCircuitBreakerEvents[K],
  ) => this;
}

// ---------------------------------------------------------------------------
// SmartCircuitBreaker
// ---------------------------------------------------------------------------

/**
 * Fail-closed circuit breaker that protects the Solana transaction pipeline
 * from cascading failures.
 *
 * **State machine:**
 * ```
 * CLOSED ──(3 consecutive failures)──→ OPEN
 * OPEN    ──(15 s cooldown expires)──→ HALF_OPEN
 * HALF_OPEN ──(test succeeds)─────────→ CLOSED
 * HALF_OPEN ──(test fails)────────────→ OPEN  (instant, no cooldown)
 * ```
 *
 * When the circuit **opens**, it emits an event telling the pipeline to
 * flush its in-memory transactional memory queue, preserving user capital.
 */
export class SmartCircuitBreaker extends EventEmitter {
  private state: CircuitState = CircuitState.CLOSED;
  private consecutiveFailures = 0;

  private readonly config: SmartCircuitBreakerConfig;
  private cooldownTimer: ReturnType<typeof setTimeout> | null = null;

  // -----------------------------------------------------------------------
  // Construction
  // -----------------------------------------------------------------------

  constructor(config: Partial<SmartCircuitBreakerConfig> = {}) {
    super();
    this.config = { ...DEFAULT_CONFIG, ...config };
  }

  // -----------------------------------------------------------------------
  // Public API
  // -----------------------------------------------------------------------

  /**
   * Returns the current state of the circuit.
   */
  public getState(): CircuitState {
    return this.state;
  }

  /**
   * Returns `true` if the circuit is **not** OPEN — i.e. transactions
   * may be processed.  The pipeline should call this before submitting
   * work.
   */
  public isAllowed(): boolean {
    return this.state !== CircuitState.OPEN;
  }

  /**
   * Returns the current consecutive failure count.
   */
  public get failureCount(): number {
    return this.consecutiveFailures;
  }

  /**
   * Record a **successful** transaction execution.
   *
   * - **CLOSED**: resets the failure counter to 0.
   * - **HALF_OPEN**: the test succeeded — resets failures, transitions
   *   to CLOSED, and emits `"closed"`.
   * - **OPEN**: silently ignored (failures in OPEN state are expected
   *   while the queue is being flushed).
   */
  public recordSuccess(): void {
    if (this.state === CircuitState.HALF_OPEN) {
      this.consecutiveFailures = 0;
      this.state = CircuitState.CLOSED;
      this.emit("closed");
    } else if (this.state === CircuitState.CLOSED) {
      this.consecutiveFailures = 0;
    }
    // OPEN → silently ignored; we're waiting for the cooldown.
  }

  /**
   * Record a **failed** transaction execution.
   *
   * - **CLOSED**: increments the failure counter.  If it reaches
   *   `failureThreshold` (default 3), the circuit **trips** to OPEN.
   * - **HALF_OPEN**: the test failed — immediately trips back to OPEN
   *   and starts a fresh cooldown (pessimistic retry).
   * - **OPEN**: silently ignored (failures are expected during flush).
   */
  public recordFailure(): void {
    if (this.state === CircuitState.CLOSED) {
      this.consecutiveFailures++;

      if (this.consecutiveFailures >= this.config.failureThreshold) {
        this.trip();
      }
    } else if (this.state === CircuitState.HALF_OPEN) {
      // The single test transaction failed — trip back immediately.
      this.trip();
    }
    // OPEN → silently ignored.
  }

  /**
   * Manually reset the circuit to CLOSED.  Cancels any pending cooldown
   * timer and clears the failure counter.
   */
  public reset(): void {
    this.cancelCooldown();
    this.consecutiveFailures = 0;
    this.state = CircuitState.CLOSED;
    this.emit("closed");
  }

  /**
   * Release all internal timers.  Call during pipeline shutdown to
   * prevent dangling timers.
   */
  public dispose(): void {
    this.cancelCooldown();
    this.removeAllListeners();
  }

  // -----------------------------------------------------------------------
  // Internal helpers
  // -----------------------------------------------------------------------

  /**
   * Trip the circuit from its current state to OPEN.
   *
   * 1. Flips state to OPEN.
   * 2. Cancels any previous cooldown timer.
   * 3. Emits `"opened"` with the `flushQueue` directive.
   * 4. Starts the cooldown timer that will transition to HALF_OPEN.
   */
  private trip(): void {
    // Guard against double-trip (shouldn't happen, but be defensive).
    if (this.state === CircuitState.OPEN) {
      return;
    }

    this.state = CircuitState.OPEN;

    // Cancel any existing cooldown so we always use the latest timer.
    this.cancelCooldown();

    this.emit("opened", {
      flushQueue: true,
      consecutiveFailures: this.consecutiveFailures,
    });

    // Schedule the cooldown transition → HALF_OPEN.
    this.cooldownTimer = setTimeout(() => {
      this.cooldownTimer = null;

      if (this.state !== CircuitState.OPEN) {
        return; // Was manually reset before the timer fired.
      }

      this.state = CircuitState.HALF_OPEN;
      this.emit("halfOpen");
    }, this.config.cooldownMs);
  }

  /**
   * Cancel the cooldown timer if one is active.
   */
  private cancelCooldown(): void {
    if (this.cooldownTimer !== null) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = null;
    }
  }
}
