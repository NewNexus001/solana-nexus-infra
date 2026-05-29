/**
 * Describes a single Solana cluster configuration.
 */
export interface NetworkConfig {
  /** Human-readable label (e.g. "Mainnet Beta"). */
  label: string;
  /** Public JSON-RPC URL. */
  rpcUrl: string;
  /** Yellowstone gRPC Geyser endpoint (host:port). */
  geyserEndpoint: string;
  /** Jito block engine URL (empty if not available). */
  jitoBlockEngineUrl: string;
  /** Commitment level to use by default. */
  defaultCommitment: "processed" | "confirmed" | "finalized";
  /** Minimum slot distance before a bundle is considered stale. */
  slotTimeout: number;
}

/**
 * Pre-configured network definitions.
 */
export const NETWORKS: Record<string, NetworkConfig> = {
  mainnet: {
    label: "Mainnet Beta",
    rpcUrl: "https://api.mainnet-beta.solana.com",
    geyserEndpoint: "grpc.mainnet-beta.solana.com:10000",
    jitoBlockEngineUrl: "https://mainnet.block-engine.jito.wtf",
    defaultCommitment: "confirmed",
    slotTimeout: 150,
  },
  testnet: {
    label: "Testnet",
    rpcUrl: "https://api.testnet.solana.com",
    geyserEndpoint: "grpc.testnet.solana.com:10000",
    jitoBlockEngineUrl: "",
    defaultCommitment: "confirmed",
    slotTimeout: 300,
  },
  devnet: {
    label: "Devnet",
    rpcUrl: "https://api.devnet.solana.com",
    geyserEndpoint: "grpc.devnet.solana.com:10000",
    jitoBlockEngineUrl: "",
    defaultCommitment: "processed",
    slotTimeout: 300,
  },
} as const;

export type NetworkName = keyof typeof NETWORKS;

// ---------------------------------------------------------------------------
// Pipeline Constants
// ---------------------------------------------------------------------------

/**
 * Known Jito tip-account public keys (base58-encoded).
 * These accounts collect MEV tips for the Jito block engine validators.
 * Frozen array — do not mutate.
 *
 * @see https://jito-labs.gitbook.io/mev/searcher/bundle-and-tip-lifecycle
 */
export const JITO_TIP_ACCOUNTS: readonly string[] = Object.freeze([
  "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZJyN9r3WNBirPx",
  "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
  "Cw8CFyM9FkoMi7K7Crf6HNQqf4Ck2Tp3C3cFJb6Q6J9o",
  "ADaUMFK9BdoNfc9yfiK6EW24v5A5Vx3N7FjB3D7fH8yK",
  "DttaMuqooL5j7KfcTuP1T8rLoyLqF9VvK9qY8cJ9j0oP",
  "3Hy5rRgMnHeQpLBJX4YFqQ7Vz2yGJKK3K3cQYcT6dNpL",
]);

/**
 * Maximum slot distance before a transaction signature is considered
 * stale and eligible for purging from the deduplication cache.
 *
 * 151 slots ≈ 2.3 s at mainnet cadence (≈400 ms per slot), providing
 * ample headroom for bundle assembly and submission while keeping the
 * dedup map memory-bounded.
 */
export const MAX_PROCESSING_AGE: bigint = 151n;

/**
 * Absolute hardware baseline limits.
 * These constants represent the minimum guaranteed resources the pipeline
 * expects at runtime.  Frozen — do not mutate.
 */
export const HARDWARE_BASELINES: Readonly<{
  /** Minimum available heap memory (bytes) before GC pressure warning. */
  MIN_HEAP_BYTES: number;
  /** Maximum acceptable event-loop lag (ms) before warning. */
  MAX_EVENT_LOOP_LAG_MS: number;
  /** Maximum in-flight gRPC stream messages before backpressure engages. */
  MAX_INFLIGHT_STREAM_MESSAGES: number;
  /** Maximum lane worker latency before dispatch skips (ms). */
  MAX_LANE_LATENCY_MS: number;
  /** Minimum CPU core count for acceptable throughput. */
  MIN_CPU_CORES: number;
  /** Recommended heap size for V8 (bytes). */
  RECOMMENDED_HEAP_SIZE_BYTES: number;
}> = Object.freeze({
  MIN_HEAP_BYTES: 256 * 1024 * 1024, // 256 MB
  MAX_EVENT_LOOP_LAG_MS: 50,
  MAX_INFLIGHT_STREAM_MESSAGES: 2000,
  MAX_LANE_LATENCY_MS: 100,
  MIN_CPU_CORES: 2,
  RECOMMENDED_HEAP_SIZE_BYTES: 2 * 1024 * 1024 * 1024, // 2 GB
});
