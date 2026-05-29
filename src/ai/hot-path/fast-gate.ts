/**
 * FastExecutionGate — synchronous, sub-millisecond error classification gate
 * for the Solana transaction hot-path.
 *
 * Uses an array of pre-compiled regex matchers to isolate common Solana
 * runtime errors from raw log lines.  Executes entirely on the V8 call-stack
 * with zero heap allocations per classification (beyond the result object),
 * guaranteeing <1 ms wall-clock time.
 *
 * **Classified error types:**
 * | Pattern                          | Root Cause                    |
 * |----------------------------------|-------------------------------|
 * | Custom Program Error: 0x1        | Slippage Revert              |
 * | BlockhashNotFound                | Stale Blockhash Expiry       |
 * | Custom Program Error: 0x1771     | Compute Budget Exhaustion    |
 * | Jito Auction Timeout             | Jito Bundle Auction Timeout  |
 *
 * Each matcher returns a strongly typed `ErrorClassification` with a
 * numeric priority fee and/or tip-percentile offset so the pipeline can
 * react pre-emptively on the next submission.
 */

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/**
 * Classification result produced by `FastExecutionGate.evaluate()`.
 */
export interface ErrorClassification {
  /**
   * Canonical root-cause label.
   * - `"SlippageRevert"`              — Custom Program Error 0x1
   * - `"StaleBlockhash"`              — BlockhashNotFound
   * - `"ComputeBudgetExhaustion"`     — Custom Program Error 0x1771
   * - `"JitoAuctionTimeout"`          — Jito bundle auction timeout
   */
  rootCause:
    | "SlippageRevert"
    | "StaleBlockhash"
    | "ComputeBudgetExhaustion"
    | "JitoAuctionTimeout";

  /**
   * Recommended bump to the priority fee (microLamports per compute unit)
   * for the next submission.  0 means no change advised.
   */
  priorityFeeBump: number;

  /**
   * Recommended Jito tip-percentile offset to use on the next bundle
   * submission (0–100).  A value of 75 means "tip at the 75th percentile
   * of the current EMA distribution."
   */
  tipPercentileBump: number;

  /** The log line that triggered the match (empty string if confidence < 1). */
  matchedLog: string;

  /**
   * Confidence in the classification (0–1).
   * 1.0 = exact regex match; <1.0 = fuzzy or heursitic overlap.
   */
  confidence: number;
}

// ---------------------------------------------------------------------------
// Internal matcher descriptor
// ---------------------------------------------------------------------------

interface MatcherDescriptor {
  /** Human-readable label. */
  label: ErrorClassification["rootCause"];
  /** Compiled regex that matches the error log line. */
  regex: RegExp;
  /**
   * Priority-fee bump (microLamports/CU) recommended when this error
   * is detected.
   */
  priorityFeeBump: number;
  /**
   * Tip-percentile offset recommended when this error is detected.
   */
  tipPercentileBump: number;
}

// ---------------------------------------------------------------------------
// Matchers (ordered by specificity — most specific first)
// ---------------------------------------------------------------------------

const MATCHERS: readonly MatcherDescriptor[] = Object.freeze([
  {
    label: "SlippageRevert",
    regex: /Custom Program Error:?\s*0x1\b/i,
    priorityFeeBump: 5_000,
    tipPercentileBump: 75,
  },
  {
    label: "StaleBlockhash",
    regex: /\bBlockhashNotFound\b/i,
    priorityFeeBump: 0,
    tipPercentileBump: 0,
  },
  {
    label: "ComputeBudgetExhaustion",
    regex: /Custom Program Error:?\s*0x1771\b/i,
    priorityFeeBump: 10_000,
    tipPercentileBump: 90,
  },
  {
    label: "JitoAuctionTimeout",
    // Matches common Jito error patterns: "auction timeout",
    // "bundle auction timed out", "Jito: timeout", etc.
    regex: /(?:Jito|bundle)\s*(?:auction|tip|submission)?\s*timeout|auction\s*timeout/i,
    priorityFeeBump: 0,
    tipPercentileBump: 99,
  },
]);

// ---------------------------------------------------------------------------
// FastExecutionGate
// ---------------------------------------------------------------------------

/**
 * Synchronous, sub-millisecond error classification gate.
 *
 * Usage (hot-path):
 * ```ts
 * const gate = new FastExecutionGate();
 * const classification = gate.evaluate(logLines);
 * if (classification !== null) {
 *   // Adjust priority fee / tip percentile for the next submission.
 * }
 * ```
 */
export class FastExecutionGate {
  /**
   * Evaluate an array of log lines against the pre-compiled regex matchers.
   *
   * The method iterates through **all** log lines and returns the **first**
   * classification match found (matchers are ordered by specificity).
   * If no matcher matches any log line, `null` is returned.
   *
   * **Performance guarantee:** This method runs synchronously in well
   * under 1 ms for realistic log volumes (< 200 lines) because it
   * performs only linear string scanning and regex execution on the
   * V8 call-stack with no I/O, no promises, and no dynamic allocations
   * beyond the single result object.
   *
   * @param logs  Array of raw log lines from a failed transaction
   *              simulation or execution.
   * @returns An `ErrorClassification` if a known error pattern is
   *          detected, or `null` if the error is unclassified.
   */
  public evaluate(logs: string[]): ErrorClassification | null {
    for (let i = 0; i < logs.length; i++) {
      const log = logs[i];

      for (let j = 0; j < MATCHERS.length; j++) {
        const matcher = MATCHERS[j];

        if (matcher.regex.test(log)) {
          return {
            rootCause: matcher.label,
            priorityFeeBump: matcher.priorityFeeBump,
            tipPercentileBump: matcher.tipPercentileBump,
            matchedLog: log,
            confidence: 1.0,
          };
        }
      }
    }

    return null;
  }
}
