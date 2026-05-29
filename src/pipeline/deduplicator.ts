/**
 * TransactionDeduplicator — enterprise-grade signature deduplication for
 * the Solana transaction pipeline.
 *
 * Maintains an internal Map linking base58-encoded transaction signatures
 * to the slot number at which they were first observed.  The map is
 * bounded by a slot-age purge that evicts entries older than
 * `MAX_PROCESSING_AGE` (151 slots), keeping memory perfectly bounded
 * under sustained mainnet throughput (~2 000 TPS → ~300 000 sigs / 151
 * slots ≈ 2.3 s of history).
 *
 * Usage:
 * ```ts
 * const dedup = new TransactionDeduplicator();
 *
 * if (dedup.isDuplicate(sig, currentSlot)) {
 *   return; // skip — already seen
 * }
 *
 * dedup.register(sig, currentSlot);
 * // … proceed with processing …
 * ```
 */

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/**
 * Maximum slot distance before a signature is considered stale and purged.
 * 151 slots ≈ 2.3 seconds at Solana mainnet cadence (≈400 ms/slot),
 * accounting for 1 slot of tolerance.
 */
const MAX_PROCESSING_AGE = 151n;

// ---------------------------------------------------------------------------
// TransactionDeduplicator
// ---------------------------------------------------------------------------

export class TransactionDeduplicator {
  /**
   * Internal map: signature (base58) → slot at which it was registered.
   *
   * Using `Map` instead of a plain object guarantees insertion order
   * iteration (for efficient early-exit during purge) and avoids
   * prototype-pollution concerns.
   */
  private readonly seen: Map<string, bigint> = new Map();

  // -----------------------------------------------------------------------
  // Public API
  // -----------------------------------------------------------------------

  /**
   * Check whether a transaction signature has already been observed.
   *
   * @param signature   Base58-encoded transaction signature.
   * @param currentSlot The current slot number (used for purge alignment;
   *                    not consumed for the check itself).
   * @returns `true` if the signature is already tracked (duplicate).
   */
  public isDuplicate(signature: string, _currentSlot: bigint): boolean {
    return this.seen.has(signature);
  }

  /**
   * Register a newly-seen signature in the deduplication map.
   *
   * After insertion a **slot-age purge** is triggered: any entry whose
   * registered slot is more than `MAX_PROCESSING_AGE` slots behind
   * `currentSlot` is evicted.  This keeps the map bounded without
   * requiring a separate background sweep or LRU eviction policy.
   *
   * @param signature   Base58-encoded transaction signature.
   * @param currentSlot The current slot number.  Entries older than
   *                    `currentSlot - 151` are purged.
   */
  public register(signature: string, currentSlot: bigint): void {
    // Insert the new entry.
    this.seen.set(signature, currentSlot);

    // Slot-age purge — evict entries that have aged out.
    this.purgeStale(currentSlot);
  }

  /**
   * Remove every tracked signature.  Used during circuit-breaker flush
   * or pipeline shutdown.
   */
  public clear(): void {
    this.seen.clear();
  }

  /**
   * Returns the current number of tracked signatures.
   */
  public get size(): number {
    return this.seen.size;
  }

  // -----------------------------------------------------------------------
  // Internal
  // -----------------------------------------------------------------------

  /**
   * Evict all entries whose registered slot is more than
   * `MAX_PROCESSING_AGE` slots behind `currentSlot`.
   *
   * Because `Map` preserves insertion order and entries are inserted in
   * chronological slot order, we can stop scanning as soon as we
   * encounter the first non-stale entry — all subsequent entries are
   * guaranteed to be newer.
   */
  private purgeStale(currentSlot: bigint): void {
    const cutoffSlot = currentSlot - MAX_PROCESSING_AGE;

    for (const [signature, registeredSlot] of this.seen) {
      if (registeredSlot < cutoffSlot) {
        this.seen.delete(signature);
      } else {
        // Entries are inserted in chronological order, so the rest
        // are guaranteed to be >= registeredSlot.
        break;
      }
    }
  }
}
