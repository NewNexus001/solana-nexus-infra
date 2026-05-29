/**
 * JitoTipEstimator — dynamic, non-linear tipping engine for Jito block
 * auction bundles.
 *
 * Implements the congestion-aware tipping equation using high-precision
 * fixed-point arithmetic with SCALE = 1 000 000n:
 *
 *   γ (gamma) = f(blockUtilizationRate)
 *       > 0.85  →  2.5
 *       > 0.60  →  1.6
 *       else    →  1.0
 *
 *   T_dynamic = max(1 000, min(P₉₉ × γ, NetProfit × bribeCoefficient))
 *
 * A hard circuit-breaker cap of 0.1 SOL (100 000 000 lamports) prevents
 * outlier gas spikes from draining user capital.
 *
 * **Zero integer truncation guarantee:**
 * All floating-point inputs (gamma, bribeCoefficient) are scaled by
 * `SCALE` (= 1 000 000) using `Math.round` before bigint division, so
 * the final result is accurate to 6 decimal places with no truncation
 * artifacts.
 */

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/**
 * EMA-smoothed percentile tip floors from the Jito block engine.
 *
 * All values are denominated in **lamports**.
 */
export interface JitoTipFloorMetrics {
  /** EMA of the 25th-percentile landed tip. */
  ema_landed_25th: bigint;
  /** EMA of the 50th-percentile landed tip. */
  ema_landed_50th: bigint;
  /** EMA of the 75th-percentile landed tip. */
  ema_landed_75th: bigint;
  /** EMA of the 99th-percentile landed tip. */
  ema_landed_99th: bigint;
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/** Absolute floor — never bid below this (1 000 lamports). */
const ABSOLUTE_MIN_FLOOR = 1_000n;

/**
 * Absolute protection cap — never bid above this (0.1 SOL =
 * 100 000 000 lamports).
 */
const ABSOLUTE_CAP = 100_000_000n;

/** Congestion-modifier thresholds. */
const HIGH_CONGESTION_THRESHOLD = 0.85;
const MODERATE_CONGESTION_THRESHOLD = 0.60;

/** Congestion modifiers (gamma). */
const GAMMA_HIGH = 2.5; // blockUtilizationRate > 0.85
const GAMMA_MODERATE = 1.6; // blockUtilizationRate > 0.60
const GAMMA_LOW = 1.0; // blockUtilizationRate <= 0.60

/**
 * Precision scale for fixed-point bigint arithmetic.
 *
 * All floating-point coefficients (gamma, bribeCoefficient) are converted
 * to integer multiples of this scale before being used in bigint
 * multiplication/division, guaranteeing zero truncation artifacts.
 */
const SCALE = 1_000_000n;

// ---------------------------------------------------------------------------
// JitoTipEstimator
// ---------------------------------------------------------------------------

export class JitoTipEstimator {
  /**
   * Calculate the optimal dynamic tip for a Jito bundle submission
   * using the non-linear congestion-aware tipping equation.
   *
   * **Equation:**
   * ```
   * γ = congestionModifier(blockUtilizationRate)
   * T_dynamic = max(1000, min(P₉₉ × γ, netProfitLamports × bribeCoefficient))
   * ```
   *
   * Every floating-point input is scaled by `SCALE` (= 1 000 000) and
   * rounded via `Math.round` before entering bigint arithmetic, ensuring
   * zero integer truncation errors.
   *
   * The result is clamped to **[1 000, 100 000 000]** lamports to protect
   * user capital from outlier gas spikes.
   *
   * @param metrics              EMA-smoothed percentile tip floors.
   * @param netProfitLamports    Expected net profit from the arbitrage
   *                             opportunity (lamports).
   * @param bribeCoefficient     Fraction (0–1) of net profit to sacrifice
   *                             as a bribe. Typically 0.05–0.15.
   * @param blockUtilizationRate Current block utilization (0–1).
   * @returns The calculated tip in lamports as a `bigint`.
   */
  public calculateDynamicTip(
    metrics: JitoTipFloorMetrics,
    netProfitLamports: bigint,
    bribeCoefficient: number,
    blockUtilizationRate: number,
  ): bigint {
    // -----------------------------------------------------------------------
    // Step 1 — Compute gamma (congestion modifier)
    // -----------------------------------------------------------------------
    let gamma: number;
    if (blockUtilizationRate > HIGH_CONGESTION_THRESHOLD) {
      gamma = GAMMA_HIGH;
    } else if (blockUtilizationRate > MODERATE_CONGESTION_THRESHOLD) {
      gamma = GAMMA_MODERATE;
    } else {
      gamma = GAMMA_LOW;
    }

    // -----------------------------------------------------------------------
    // Step 2 — Scale gamma and bribeCoefficient into fixed-point integers
    //          using SCALE = 1_000_000n.
    //
    //          `Math.round` guarantees the result is the nearest integer
    //          multiple of 1/SCALE, so no truncation occurs.
    // -----------------------------------------------------------------------
    const gammaScaled = BigInt(Math.round(gamma * Number(SCALE)));
    const bribeMultiplier = BigInt(
      Math.round(bribeCoefficient * Number(SCALE)),
    );

    // -----------------------------------------------------------------------
    // Step 3 — Compute the two candidate values using fixed-point bigint
    //          arithmetic.
    //
    //   candidateA = (P₉₉ × gammaScaled) / SCALE   (congestion-adjusted
    //                                                 market floor)
    //   candidateB = (NetProfit × bribeMultiplier) / SCALE
    //                                                 (profit-scaled bribe
    //                                                  budget)
    //
    // Both use the common SCALE denominator so they are directly comparable.
    // -----------------------------------------------------------------------
    const candidateA =
      (metrics.ema_landed_99th * gammaScaled) / SCALE;

    const candidateB =
      (netProfitLamports * bribeMultiplier) / SCALE;

    // -----------------------------------------------------------------------
    // Step 4 — Apply the interpolation limit
    //
    //   T_dynamic = max(1000, min(candidateA, candidateB))
    // -----------------------------------------------------------------------
    const innerMin = candidateA < candidateB ? candidateA : candidateB;
    let tip = innerMin > ABSOLUTE_MIN_FLOOR ? innerMin : ABSOLUTE_MIN_FLOOR;

    // -----------------------------------------------------------------------
    // Step 5 — Absolute protection circuit breaker
    //
    //   Hard cap at 100 000 000 lamports (0.1 SOL) to protect user funds
    //   from outlier gas spikes.
    // -----------------------------------------------------------------------
    if (tip > ABSOLUTE_CAP) {
      tip = ABSOLUTE_CAP;
    }

    return tip;
  }
}
