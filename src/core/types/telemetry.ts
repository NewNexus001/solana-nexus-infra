/**
 * Severity levels for structured log events.
 */
export enum LogLevel {
  Trace = "trace",
  Debug = "debug",
  Info = "info",
  Warn = "warn",
  Error = "error",
  Fatal = "fatal",
}

/**
 * A structured log event emitted by pipeline components.
 */
export interface LogEvent {
  /** ISO-8601 timestamp of the event. */
  timestamp: string;
  /** Severity level. */
  level: LogLevel;
  /** Component or module that emitted the event. */
  module: string;
  /** Short event name (e.g. "stream.connected", "backpressure.engaged"). */
  event: string;
  /** Human-readable message. */
  message: string;
  /** Optional structured metadata. */
  metadata?: Record<string, unknown>;
}

/**
 * Runtime metric snapshot for a pipeline component.
 */
export interface MetricSnapshot {
  /** Component identifier. */
  component: string;
  /** Unix timestamp (ms) of the snapshot. */
  timestamp: number;
  /** Current queue depth (if applicable). */
  queueDepth?: number;
  /** Total items processed since start. */
  processedTotal?: number;
  /** Items processed per second (rolling 60s window). */
  processingRate?: number;
  /** Current memory usage estimate (bytes). */
  memoryEstimateBytes?: number;
  /** Whether the component is currently paused. */
  paused?: boolean;
  /** Reconnection count (for streaming components). */
  reconnectionCount?: number;
  /** Custom gauge values. */
  gauges?: Record<string, number>;
}

/**
 * Health status for a pipeline component.
 */
export enum HealthStatus {
  Healthy = "healthy",
  Degraded = "degraded",
  Unhealthy = "unhealthy",
}

/**
 * Health check result returned by any component implementing
 * the health-check interface.
 */
export interface HealthCheckResult {
  /** Component identifier. */
  component: string;
  /** Overall status. */
  status: HealthStatus;
  /** Human-readable explanation. */
  message: string;
  /** ISO-8601 timestamp of the check. */
  checkedAt: string;
  /** Optional sub-component statuses. */
  details?: Record<string, unknown>;
}

// ---------------------------------------------------------------------------
// Pipeline Telemetry
// ---------------------------------------------------------------------------

/**
 * Per-slot telemetry snapshot captured by the Geyser stream processor.
 */
export interface SlotTelemetry {
  /** The slot number. */
  slot: bigint;
  /** UNIX timestamp (ms) when the slot was observed. */
  observedAt: number;
  /** Number of transactions observed in this slot. */
  transactionCount: number;
  /** Number of vote transactions (filtered out before processing). */
  voteCount: number;
  /** Number of failed transactions observed in this slot. */
  failedCount: number;
  /** Byte size of the slot's entries (approximate). */
  slotSizeBytes: number;
}

/**
 * Rolling latency percentiles for a pipeline component.
 * All values are in milliseconds.
 */
export interface LatencyMetrics {
  /** P50 latency (median). */
  p50Ms: number;
  /** P95 latency. */
  p95Ms: number;
  /** P99 latency. */
  p99Ms: number;
  /** Maximum observed latency within the window. */
  maxMs: number;
  /** Minimum observed latency within the window. */
  minMs: number;
  /** Number of samples in the calculation window. */
  sampleCount: number;
  /** Duration of the measurement window in milliseconds. */
  windowMs: number;
}

/**
 * Log entry for a single Jito bundle submission attempt.
 */
export interface BundleStatusLog {
  /** Bundle UUID assigned by the block engine (if returned). */
  bundleId: string;
  /** UNIX timestamp (ms) when the bundle was submitted. */
  submittedAt: number;
  /** Tip amount in lamports paid to the Jito block engine. */
  tipLamports: bigint;
  /** Slot at which the bundle was submitted. */
  slot: bigint;
  /** Whether the bundle was accepted by the block engine. */
  accepted: boolean;
  /** Human-readable rejection reason (empty on success). */
  rejectionReason: string;
  /** Slot at which the bundle landed on-chain (0n if unknown). */
  landedSlot: bigint;
  /** Number of transactions included in the bundle. */
  transactionCount: number;
}
