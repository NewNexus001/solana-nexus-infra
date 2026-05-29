import { EventEmitter } from "events";
import Client, {
  ClientDuplexStream,
  SubscribeRequest,
  SubscribeUpdate,
  CommitmentLevel,
} from "@triton-one/yellowstone-grpc";

// ---------------------------------------------------------------------------
// Event payload types
// ---------------------------------------------------------------------------

export interface BackpressureEngagedPayload {
  queueLength: number;
  highWaterMark: number;
}

export interface BackpressureReleasedPayload {
  queueLength: number;
  highWaterMark: number;
  resumeThreshold: number;
}

export interface ReconnectingPayload {
  attempt: number;
  delayMs: number;
  lastError: Error | null;
}

export interface ConnectedPayload {
  endpoint: string;
}

export interface DisconnectedPayload {
  endpoint: string;
  reason: string;
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

export interface GeyserStreamPipelineConfig {
  /** Maximum messages buffered before the stream is paused. */
  highWaterMark: number;
  /**
   * Fraction (0–1) of `highWaterMark` at which the stream is
   * resumed after being paused.  Defaults to 0.5.
   */
  resumeThreshold: number;
  /** Starting delay (ms) for the exponential-backoff reconnection loop. */
  reconnectionBaseDelayMs: number;
  /** Maximum consecutive reconnection attempts before giving up. */
  maxReconnectionAttempts: number;
  /**
   * Subscription filters to send when the stream is established.
   * If omitted, a default subscription covering slots and
   * confirmed transactions is used.
   */
  subscriptionRequest?: SubscribeRequest;
}

const DEFAULT_CONFIG: GeyserStreamPipelineConfig = {
  highWaterMark: 1000,
  resumeThreshold: 0.5,
  reconnectionBaseDelayMs: 1000,
  maxReconnectionAttempts: Number.POSITIVE_INFINITY,
};

// ---------------------------------------------------------------------------
// Events interface (strongly-typed EventEmitter contract)
// ---------------------------------------------------------------------------

export interface GeyserStreamPipelineEvents {
  update: (update: SubscribeUpdate) => void;
  "backpressure:engaged": (payload: BackpressureEngagedPayload) => void;
  "backpressure:released": (payload: BackpressureReleasedPayload) => void;
  reconnecting: (payload: ReconnectingPayload) => void;
  connected: (payload: ConnectedPayload) => void;
  disconnected: (payload: DisconnectedPayload) => void;
  error: (error: Error) => void;
}

// ---------------------------------------------------------------------------
// EventEmitter declaration merging for strong event types
// ---------------------------------------------------------------------------

export interface GeyserStreamPipeline {
  on: <K extends keyof GeyserStreamPipelineEvents>(
    event: K,
    listener: GeyserStreamPipelineEvents[K],
  ) => this;

  once: <K extends keyof GeyserStreamPipelineEvents>(
    event: K,
    listener: GeyserStreamPipelineEvents[K],
  ) => this;

  emit: <K extends keyof GeyserStreamPipelineEvents>(
    event: K,
    ...args: Parameters<GeyserStreamPipelineEvents[K]>
  ) => boolean;

  addListener: <K extends keyof GeyserStreamPipelineEvents>(
    event: K,
    listener: GeyserStreamPipelineEvents[K],
  ) => this;

  removeListener: <K extends keyof GeyserStreamPipelineEvents>(
    event: K,
    listener: GeyserStreamPipelineEvents[K],
  ) => this;
}

// ---------------------------------------------------------------------------
// GeyserStreamPipeline
// ---------------------------------------------------------------------------

/**
 * High-throughput, memory-safe, backpressure-aware Geyser gRPC stream pipeline.
 *
 * Maintains an internal message buffer queue.  When the queue length reaches
 * `highWaterMark` the gRPC transport stream is paused.  An **event-driven**
 * dequeue worker processes buffered updates and only resumes the stream once
 * the queue drains to exactly `resumeThreshold` of `highWaterMark`, preventing
 * V8 heap fragmentation and GC spikes.
 *
 * Unlike a polling busy-loop, the dequeue worker sleeps when the buffer is
 * empty and is woken dynamically when `onStreamData` enqueues a new payload.
 *
 * An event-driven reconnection handler uses exponential backoff (starting at
 * 1 s) to survive network drops without crashing the Node process.
 */
export class GeyserStreamPipeline extends EventEmitter {
  // -- Dependencies --------------------------------------------------------

  private readonly endpoint: string;
  private readonly xToken: string | undefined;
  private readonly config: GeyserStreamPipelineConfig;

  // -- State ---------------------------------------------------------------

  private client: Client | null = null;
  private stream: ClientDuplexStream | null = null;

  /** Internal message buffer. */
  private readonly buffer: SubscribeUpdate[] = [];

  /** Whether the transport stream has been paused via backpressure. */
  private isPaused = false;

  /** Whether the pipeline has been explicitly stopped. */
  private stopped = false;

  /** Whether the pipeline is currently connected and streaming. */
  private isConnected = false;

  /** Current reconnection attempt counter. */
  private reconnectionAttempt = 0;

  /** Handle for a pending dequeue immediate (non-null only when scheduled). */
  private dequeueHandle: NodeJS.Immediate | null = null;

  /**
   * Flag indicating the dequeue worker is currently active (i.e. a
   * `setImmediate` has been scheduled and not yet run, or the worker
   * is mid-iteration).  Used to prevent redundant wake-ups.
   */
  private dequeueActive = false;

  /** Handle for the reconnection timer. */
  private reconnectHandle: ReturnType<typeof setTimeout> | null = null;

  /** Boundary below which the stream is resumed. */
  private readonly resumeAt: number;

  // -----------------------------------------------------------------------
  // Construction
  // -----------------------------------------------------------------------

  /**
   * @param endpoint  gRPC endpoint in `host:port` format.
   * @param xToken    Optional x-token for authenticated Geyser endpoints.
   * @param config    Optional overrides for flow-control and reconnection.
   */
  constructor(
    endpoint: string,
    xToken?: string,
    config: Partial<GeyserStreamPipelineConfig> = {},
  ) {
    super();

    this.endpoint = endpoint;
    this.xToken = xToken;
    this.config = { ...DEFAULT_CONFIG, ...config };
    this.resumeAt = Math.floor(
      this.config.highWaterMark * this.config.resumeThreshold,
    );
  }

  // -----------------------------------------------------------------------
  // Public API
  // -----------------------------------------------------------------------

  /**
   * Connect to the Geyser endpoint, subscribe to the stream, and prepare
   * the dequeue worker.  The worker will start processing as soon as the
   * first `SubscribeUpdate` arrives.  Rejects if the initial connection
   * fails.
   */
  public async start(): Promise<void> {
    this.stopped = false;
    this.reconnectionAttempt = 0;
    this.dequeueActive = false;

    // Clear any stale dequeue handle (defensive cleanup).
    if (this.dequeueHandle !== null) {
      clearImmediate(this.dequeueHandle);
      this.dequeueHandle = null;
    }

    await this.establishConnection();

    // The dequeue loop is NOT started here.  It will be woken on demand
    // when the first data frame arrives via `onStreamData` → `wakeDequeue()`.
  }

  /**
   * Gracefully stop the pipeline.  Pending items in the buffer are
   * **not** drained; callers should process remaining items before
   * calling `stop()` if completeness is required.
   */
  public async stop(): Promise<void> {
    this.stopped = true;

    // Cancel scheduled dequeue work.
    if (this.dequeueHandle !== null) {
      clearImmediate(this.dequeueHandle);
      this.dequeueHandle = null;
    }
    this.dequeueActive = false;

    // Cancel pending reconnection.
    if (this.reconnectHandle !== null) {
      clearTimeout(this.reconnectHandle);
      this.reconnectHandle = null;
    }

    this.teardownStream("manual shutdown");
  }

  /**
   * Returns the current depth of the internal message buffer.
   */
  public queueDepth(): number {
    return this.buffer.length;
  }

  /**
   * Returns `true` if the transport stream is currently paused due to
   * backpressure.
   */
  public get paused(): boolean {
    return this.isPaused;
  }

  /**
   * Returns `true` if the pipeline is connected and receiving data.
   */
  public get connected(): boolean {
    return this.isConnected;
  }

  // -----------------------------------------------------------------------
  // Connection lifecycle
  // -----------------------------------------------------------------------

  /**
   * Connect the gRPC client and open the subscription stream.
   */
  private async establishConnection(): Promise<void> {
    this.client = new Client(this.endpoint, this.xToken, {});

    await this.client.connect();

    this.stream = await this.client.subscribe();
    this.isConnected = true;
    this.reconnectionAttempt = 0;

    this.emit("connected", { endpoint: this.endpoint });

    // Wire stream events.
    this.stream.on("data", this.onStreamData.bind(this));
    this.stream.on("error", this.onStreamError.bind(this));
    this.stream.on("end", this.onStreamEnd.bind(this));
    this.stream.on("close", this.onStreamClose.bind(this));

    // Send the subscription request.
    const request: SubscribeRequest =
      this.config.subscriptionRequest ?? this.buildDefaultSubscription();

    this.stream.write(request);
  }

  /**
   * Build a default subscription that listens for slots and confirmed
   * transactions.
   */
  private buildDefaultSubscription(): SubscribeRequest {
    return {
      accounts: {},
      slots: {
        all: {
          filterByCommitment: true,
          interslotUpdates: false,
        },
      },
      transactions: {
        all: {
          vote: true,
          failed: false,
          signature: undefined,
          accountInclude: [],
          accountExclude: [],
          accountRequired: [],
        },
      },
      transactionsStatus: {},
      blocks: {},
      blocksMeta: {},
      entry: {},
      commitment: CommitmentLevel.CONFIRMED,
      accountsDataSlice: [],
      ping: undefined,
      fromSlot: undefined,
    };
  }

  /**
   * Destroy the current stream and client, then emit `disconnected`.
   */
  private teardownStream(reason: string): void {
    if (this.stream !== null) {
      try {
        this.stream.removeAllListeners();
        this.stream.destroy();
      } catch {
        // Ignore errors during teardown.
      }
      this.stream = null;
    }

    // `Client` does not expose a `close()` method in the public API;
    // the underlying gRPC channel is cleaned up when the stream is destroyed.
    this.client = null;

    if (this.isConnected) {
      this.isConnected = false;
      this.emit("disconnected", { endpoint: this.endpoint, reason });
    }
  }

  // -----------------------------------------------------------------------
  // Stream event handlers
  // -----------------------------------------------------------------------

  /**
   * Called when a `SubscribeUpdate` arrives from the gRPC stream.
   * Pushes the update onto the internal buffer, evaluates backpressure,
   * and **wakes the dequeue worker** if it is currently idle.
   */
  private onStreamData(update: SubscribeUpdate): void {
    if (this.stopped) {
      return;
    }

    this.buffer.push(update);

    // Engage backpressure if we've crossed the high-water mark.
    if (
      !this.isPaused &&
      this.buffer.length >= this.config.highWaterMark &&
      this.stream !== null
    ) {
      this.stream.pause();
      this.isPaused = true;

      this.emit("backpressure:engaged", {
        queueLength: this.buffer.length,
        highWaterMark: this.config.highWaterMark,
      });
    }

    // Wake the dequeue worker if it is sleeping (event-driven activation).
    this.wakeDequeue();
  }

  /**
   * Called when the stream emits an error.
   */
  private onStreamError(error: Error): void {
    this.emit("error", error);

    // Start reconnection (the `close` event will also fire, but we
    // guard against duplicate reconnection attempts with a flag).
    if (!this.stopped && this.isConnected) {
      this.teardownStream(`error: ${error.message}`);
      this.scheduleReconnection(error);
    }
  }

  /**
   * Called when the readable stream ends.
   */
  private onStreamEnd(): void {
    this.emit(
      "disconnected",
      { endpoint: this.endpoint, reason: "stream end" },
    );

    if (!this.stopped) {
      this.teardownStream("stream end");
      this.scheduleReconnection(null);
    }
  }

  /**
   * Called when the stream is fully closed.
   */
  private onStreamClose(): void {
    if (this.isConnected && !this.stopped) {
      this.teardownStream("stream close");
      this.scheduleReconnection(null);
    }
  }

  // -----------------------------------------------------------------------
  // Reconnection handler (exponential backoff, base 1 s)
  // -----------------------------------------------------------------------

  /**
   * Schedule a reconnection attempt using exponential backoff.
   */
  private scheduleReconnection(lastError: Error | null): void {
    if (this.stopped || this.reconnectHandle !== null) {
      return;
    }

    this.reconnectionAttempt++;

    if (this.reconnectionAttempt > this.config.maxReconnectionAttempts) {
      this.emit(
        "error",
        new Error(
          `Max reconnection attempts (${this.config.maxReconnectionAttempts}) reached. Giving up.`,
        ),
      );
      return;
    }

    // Exponential backoff: 1 s, 2 s, 4 s, 8 s, …, capped at 60 s.
    const delayMs = Math.min(
      this.config.reconnectionBaseDelayMs *
        2 ** (this.reconnectionAttempt - 1),
      60_000,
    );

    this.emit("reconnecting", {
      attempt: this.reconnectionAttempt,
      delayMs,
      lastError,
    });

    this.reconnectHandle = setTimeout(() => {
      this.reconnectHandle = null;

      if (this.stopped) {
        return;
      }

      this.establishConnection()
        .then(() => {
          this.reconnectionAttempt = 0;
        })
        .catch((err: unknown) => {
          const error =
            err instanceof Error
              ? err
              : new Error(`Reconnection failed: ${String(err)}`);

          this.emit("error", error);

          // Schedule the next attempt.
          this.scheduleReconnection(error);
        });
    }, delayMs);
  }

  // -----------------------------------------------------------------------
  // Event-driven dequeue worker
  // -----------------------------------------------------------------------

  /**
   * Wake the dequeue worker if it is currently idle.
   *
   * This is the only entry point that schedules dequeue work.  It is called
   * from:
   *   - `onStreamData` after a new update lands
   *   - The tail of `dequeueLoop` itself, if items arrived during processing
   *
   * The guard (`dequeueActive`) prevents redundant `setImmediate` calls,
   * keeping the loop truly idle when the buffer is empty.
   */
  private wakeDequeue(): void {
    if (this.dequeueActive || this.stopped || this.buffer.length === 0) {
      return;
    }

    this.dequeueActive = true;
    this.dequeueHandle = setImmediate(() => {
      this.dequeueHandle = null;
      this.dequeueLoop();
    });
  }

  /**
   * Single iteration of the dequeue worker.  Drains all available items
   * from the buffer, then checks whether the stream should be resumed.
   *
   * After draining, the worker clears the `dequeueActive` flag so that
   * future `wakeDequeue` calls can schedule a new iteration.  If more
   * items were enqueued while we were draining, we re-wake immediately
   * to keep the pipeline flowing.
   */
  private dequeueLoop(): void {
    if (this.stopped) {
      this.dequeueActive = false;
      return;
    }

    // Drain the buffer non-destructively by shifting items.
    while (this.buffer.length > 0) {
      const update = this.buffer.shift() as SubscribeUpdate;
      this.emit("update", update);
    }

    // Evaluate whether we should resume the paused stream.
    if (
      this.isPaused &&
      this.stream !== null &&
      this.buffer.length <= this.resumeAt
    ) {
      this.stream.resume();
      this.isPaused = false;

      this.emit("backpressure:released", {
        queueLength: this.buffer.length,
        highWaterMark: this.config.highWaterMark,
        resumeThreshold: this.config.resumeThreshold,
      });
    }

    // Mark the worker as idle so the next wake-up can schedule a new
    // iteration.  If items arrived during draining (racing producer),
    // re-wake immediately to keep the pipeline flowing without waiting
    // for the next gRPC data frame.
    this.dequeueActive = false;

    if (this.buffer.length > 0) {
      this.wakeDequeue();
    }
  }
}
