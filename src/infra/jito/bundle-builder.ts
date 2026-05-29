import {
  VersionedTransaction,
  Keypair,
  PublicKey,
  SystemProgram,
  TransactionMessage,
  type TransactionInstruction,
} from "@solana/web3.js";

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/**
 * Maximum number of transactions allowed in a single Jito bundle.
 *
 * Jito enforces a 5-transaction hard limit on bundles.  This guard catches
 * violations at the assembly layer before they reach the block engine,
 * saving a round-trip and preventing a cryptic rejection.
 */
const MAX_BUNDLE_CAPACITY = 5;

// ---------------------------------------------------------------------------
// JitoBundleBuilder
// ---------------------------------------------------------------------------

/**
 * JitoBundleBuilder — compiles an array of standard Solana
 * `VersionedTransaction` objects into a single atomic Jito block
 * auction bundle.
 *
 * The builder enforces a **strict capacity boundary** — bundles with 5
 * or more transactions are rejected immediately with a descriptive error.
 *
 * For valid bundles, the builder programmatically constructs a native
 * `SystemProgram.transfer` instruction that routes the calculated tip
 * from the payer to Jito's designated tip account, converts it into a
 * fresh `VersionedTransaction`, signs it, and appends it at the
 * **trailing index** of the transaction array.
 *
 * **Bundle construction lifecycle:**
 * 1. Validate bundle does not exceed capacity (`>= 5` → throw).
 * 2. Derive the recent blockhash from the last user transaction.
 * 3. Build a `SystemProgram.transfer` instruction → tip account.
 * 4. Compile into a V0 `VersionedTransaction`.
 * 5. Sign with the payer keypair.
 * 6. Return a new array with the tip transaction appended.
 */
export class JitoBundleBuilder {
  /**
   * Assemble a Jito-compatible bundle by appending a tip transaction
   * to the provided transaction array.
   *
   * @param transactions          Array of signed `VersionedTransaction`
   *                              objects to include in the bundle.
   * @param payerKeypair          Keypair of the account that funds the
   *                              tip and pays transaction fees.
   * @param calculatedTipLamports  Tip amount in lamports (`bigint`),
   *                               produced by `JitoTipEstimator`.
   * @param tipAccountPublicKey   Jito's designated tip account public key
   *                              (e.g. `"Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpvo6XaG5zNWB7L"`).
   * @returns A new array containing all user transactions **plus** the
   *          tip transaction appended at the trailing index.
   * @throws {Error} If `transactions` is empty — we cannot derive a
   *                 recent blockhash.
   * @throws {Error} If `transactions.length >= 5` — Jito's hard bundle
   *                 capacity limit would be violated.
   */
  public assembleBundle(
    transactions: VersionedTransaction[],
    payerKeypair: Keypair,
    calculatedTipLamports: bigint,
    tipAccountPublicKey: PublicKey,
  ): VersionedTransaction[] {
    // -----------------------------------------------------------------------
    // Guard 1 — Bundle capacity boundary check.
    //
    // Jito enforces a strict 5-transaction hard limit per bundle.  If the
    // caller provides 5 or more user transactions, the bundle would exceed
    // capacity once the tip transaction is appended.  Reject early.
    // -----------------------------------------------------------------------
    if (transactions.length >= MAX_BUNDLE_CAPACITY) {
      throw new Error(
        "Bundle capacity maximized: Jito enforces a hard limit of 5 " +
          "transactions per bundle.  The supplied array already contains " +
          `${transactions.length} transaction(s); cannot append the required ` +
          "tip transaction without exceeding capacity.  Reduce the number " +
          "of user transactions and retry.",
      );
    }

    // -----------------------------------------------------------------------
    // Guard 2 — Bundle must contain at least one user transaction so we can
    // derive the shared recent blockhash.
    // -----------------------------------------------------------------------
    if (transactions.length === 0) {
      throw new Error(
        "Cannot assemble bundle: at least one transaction is required " +
          "to derive the recent blockhash.  Provide an array with one or " +
          "more signed VersionedTransaction objects.",
      );
    }

    // -----------------------------------------------------------------------
    // Step 1 — Derive the recent blockhash from the last transaction.
    //
    // All VersionedMessage variants (Message | MessageV0) carry a
    // `recentBlockhash` property of type `Blockhash`.
    // -----------------------------------------------------------------------
    const recentBlockhash: string =
      transactions[transactions.length - 1].message.recentBlockhash;

    // -----------------------------------------------------------------------
    // Step 2 — Build the native SOL transfer instruction to Jito's tip
    //          account.
    //
    // SystemProgram.transfer accepts `lamports: number | bigint`.
    // We pass the bigint directly to preserve precision.
    // -----------------------------------------------------------------------
    const tipInstruction: TransactionInstruction =
      SystemProgram.transfer({
        fromPubkey: payerKeypair.publicKey,
        toPubkey: tipAccountPublicKey,
        lamports: calculatedTipLamports,
      });

    // -----------------------------------------------------------------------
    // Step 3 — Compile a V0 message from the tip instruction.
    // -----------------------------------------------------------------------
    const tipMessageV0 = new TransactionMessage({
      payerKey: payerKeypair.publicKey,
      recentBlockhash,
      instructions: [tipInstruction],
    }).compileToV0Message();

    // -----------------------------------------------------------------------
    // Step 4 — Build the tip VersionedTransaction and sign it.
    // -----------------------------------------------------------------------
    const tipTransaction = new VersionedTransaction(tipMessageV0);
    tipTransaction.sign([payerKeypair]);

    // -----------------------------------------------------------------------
    // Step 5 — Append the signed tip transaction to the bundle.
    //
    // Jito block auction rules require the tip transaction to be the
    // **last** element in the bundle array.
    // -----------------------------------------------------------------------
    return [...transactions, tipTransaction];
  }
}
