import { CommitmentLevel } from "@triton-one/yellowstone-grpc";

/**
 * Enumerates the possible states a transaction can be in
 * as it flows through the pipeline.
 */
export enum TransactionLifecycleState {
  /** Transaction has been received from the Geyser stream but not yet processed. */
  Ingested = "ingested",
  /** Transaction has passed deduplication checks. */
  Deduplicated = "deduplicated",
  /** Transaction classification has been assigned. */
  Classified = "classified",
  /** Transaction is being routed to the appropriate lane worker. */
  Routed = "routed",
  /** Transaction has been submitted to the execution engine. */
  Submitted = "submitted",
  /** Transaction has been confirmed on-chain. */
  Confirmed = "confirmed",
  /** Transaction has been finalized. */
  Finalized = "finalized",
  /** Transaction processing failed permanently. */
  Failed = "failed",
}

/**
 * Represents a single transaction flowing through the pipeline.
 * Each stage of the pipeline updates the state and enriches this record.
 */
export interface PipelineTransaction {
  /** Unique pipeline-internal identifier (UUID v4). */
  id: string;
  /** The raw base58-encoded signature. */
  signature: string;
  /** Current lifecycle state within the pipeline. */
  state: TransactionLifecycleState;
  /** Slot number in which the transaction was observed. */
  slot: string;
  /** Index of the transaction within the block. */
  index: string;
  /** Whether the transaction is a vote transaction. */
  isVote: boolean;
  /** Whether the transaction failed during execution. */
  failed: boolean;
  /** Commitment level at which this transaction was observed. */
  commitment: CommitmentLevel;
  /** ISO-8601 timestamp of when the transaction was first ingested. */
  ingestedAt: string;
  /** Human-readable label assigned by the classifier (e.g. "swap", "transfer"). */
  classification?: string;
  /** Arbitrary metadata bag for pipeline extensions. */
  metadata: Record<string, unknown>;
}

/**
 * Data required to submit a transaction bundle to a block engine.
 */
export interface BundleSubmission {
  /** Pipeline-transaction identifiers included in this bundle. */
  transactionIds: string[];
  /** Raw wire-format transactions (base64-encoded). */
  rawTransactions: string[];
  /** Tip amount in lamports paid to the block engine. */
  tipLamports: number;
  /** ISO-8601 submission timestamp. */
  submittedAt: string;
}

/**
 * Outcome of a bundle submission returned by the block engine.
 */
export interface BundleResult {
  /** Unique bundle UUID assigned by the block engine. */
  bundleId: string;
  /** Whether the bundle was accepted. */
  accepted: boolean;
  /** Human-readable rejection reason (if any). */
  rejectionReason?: string;
  /** Slot at which the bundle landed on-chain. */
  landedSlot?: string;
}
