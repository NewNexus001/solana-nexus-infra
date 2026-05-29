/**
 * AccountLockRegistry — enterprise-grade concurrency lock manager for
 * Solana account write-locks.
 *
 * Prevents the pipeline from submitting conflicting transactions that
 * mutate the same on-chain account concurrently.  Lock acquisition is
 * **all-or-nothing**: if ANY requested account is already write-locked,
 * the entire batch is rejected and no partial locks are allocated,
 * preventing deadlocks.
 */

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/**
 * Describes the outcome of an `acquireLocks` call.
 */
export interface AcquireResult {
  /** `true` iff every account was successfully locked. */
  success: boolean;
  /** The subset of accounts that were already locked (empty on success). */
  conflicting: string[];
}

// ---------------------------------------------------------------------------
// AccountLockRegistry
// ---------------------------------------------------------------------------

export class AccountLockRegistry {
  /** Active write-locked account public keys. */
  private readonly activeLocks: Set<string> = new Set();

  // -----------------------------------------------------------------------
  // Public API
  // -----------------------------------------------------------------------

  /**
   * Atomically acquire write-locks for every account in `accounts`.
   *
   * **All-or-nothing semantics**: if ANY account is already locked, the
   * method returns `false` and NO locks are held.  This guarantees that
   * callers never encounter a partial-lock deadlock.
   *
   * @param accounts  Array of base58-encoded Solana account public keys.
   * @returns `true` if all accounts were successfully locked, `false`
   *          if at least one account was already held (rollback).
   */
  public acquireLocks(accounts: string[]): boolean {
    if (accounts.length === 0) {
      return true;
    }

    // Phase 1 — Validation: check every account before locking any.
    for (let i = 0; i < accounts.length; i++) {
      if (this.activeLocks.has(accounts[i])) {
        return false;
      }
    }

    // Phase 2 — Commit: all accounts are free, lock them atomically.
    for (let i = 0; i < accounts.length; i++) {
      this.activeLocks.add(accounts[i]);
    }

    return true;
  }

  /**
   * Atomically acquire write-locks with detailed diagnostic information.
   *
   * Unlike `acquireLocks`, this variant returns an `AcquireResult` that
   * includes the set of conflicting accounts, enabling callers to log or
   * react to specific conflicts.
   *
   * @param accounts  Array of base58-encoded Solana account public keys.
   */
  public acquireLocksWithDetail(accounts: string[]): AcquireResult {
    if (accounts.length === 0) {
      return { success: true, conflicting: [] };
    }

    // Phase 1 — Validation.
    const conflicting: string[] = [];
    for (let i = 0; i < accounts.length; i++) {
      if (this.activeLocks.has(accounts[i])) {
        conflicting.push(accounts[i]);
      }
    }

    if (conflicting.length > 0) {
      return { success: false, conflicting };
    }

    // Phase 2 — Commit.
    for (let i = 0; i < accounts.length; i++) {
      this.activeLocks.add(accounts[i]);
    }

    return { success: true, conflicting: [] };
  }

  /**
   * Release write-locks for every account in `accounts`.
   *
   * Accounts that are not currently locked are silently ignored (safe to
   * release even if the caller is uncertain about ownership).
   *
   * @param accounts  Array of base58-encoded Solana account public keys.
   */
  public releaseLocks(accounts: string[]): void {
    for (let i = 0; i < accounts.length; i++) {
      this.activeLocks.delete(accounts[i]);
    }
  }

  /**
   * Check whether a specific account is currently write-locked.
   *
   * @param account  Base58-encoded Solana account public key.
   */
  public isLocked(account: string): boolean {
    return this.activeLocks.has(account);
  }

  /**
   * Returns the number of accounts currently write-locked.
   */
  public get lockCount(): number {
    return this.activeLocks.size;
  }

  /**
   * Returns a snapshot of all currently locked account keys.
   */
  public get lockedAccounts(): readonly string[] {
    return Array.from(this.activeLocks);
  }

  /**
   * Release every held lock.  Used during circuit-breaker flush or
   * pipeline shutdown.
   */
  public clear(): void {
    this.activeLocks.clear();
  }
}
