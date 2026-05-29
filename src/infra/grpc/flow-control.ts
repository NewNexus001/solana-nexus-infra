/**
 * Configuration parameters for backpressure-aware stream flow control.
 */
export interface FlowControlConfig {
  /**
   * Maximum number of messages buffered in-memory before
   * the stream is paused at the transport layer.
   */
  highWaterMark: number;

  /**
   * Fraction (0–1) of `highWaterMark` at which the stream is
   * resumed after being paused. Defaults to 0.5 (50%).
   */
  resumeThreshold: number;

  /**
   * Interval (ms) at which the dequeue worker checks for
   * pending messages. Defaults to 0 (immediate dispatch).
   */
  drainIntervalMs: number;
}

/**
 * Default flow-control values.
 */
export const DEFAULT_FLOW_CONTROL: FlowControlConfig = {
  highWaterMark: 1000,
  resumeThreshold: 0.5,
  drainIntervalMs: 0,
};

/**
 * Returns the effective resume threshold in absolute message count.
 */
export function resumeAt(config: FlowControlConfig): number {
  return Math.floor(config.highWaterMark * config.resumeThreshold);
}
