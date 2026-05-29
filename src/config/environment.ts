import { z } from "zod";

/**
 * Zod schema for all environment variables consumed by the pipeline.
 */
const environmentSchema = z.object({
  NODE_ENV: z
    .enum(["development", "production", "test"])
    .default("development"),

  SOLANA_RPC_URL: z.string().url().default("https://api.mainnet-beta.solana.com"),

  GEYSER_GRPC_ENDPOINT: z.string().min(1),
  GEYSER_X_TOKEN: z.string().optional(),

  JITO_BLOCK_ENGINE_URL: z.string().url().optional(),
  JITO_TIP_PERCENTILE: z.coerce.number().min(0).max(100).default(50),
  JITO_AUTH_KEYPAIR: z.string().optional(),

  PIPELINE_HIGH_WATER_MARK: z.coerce.number().int().positive().default(1000),
  PIPELINE_MAX_RETRIES: z.coerce.number().int().min(0).default(3),
  PIPELINE_RECONNECT_BASE_MS: z.coerce.number().int().positive().default(1000),

  AI_MODEL_ENDPOINT: z.string().url().default("http://localhost:11434/api/generate"),
  AI_MODEL_NAME: z.string().default("llama3"),
  AI_DIAGNOSTIC_INTERVAL_MS: z.coerce.number().int().positive().default(30000),

  LOG_LEVEL: z
    .enum(["trace", "debug", "info", "warn", "error", "fatal"])
    .default("info"),
});

export type Environment = z.infer<typeof environmentSchema>;

/**
 * Loads and validates environment variables.
 * Throws a descriptive error if validation fails.
 */
export function loadEnvironment(): Environment {
  const parsed = environmentSchema.safeParse(process.env);

  if (!parsed.success) {
    const issues = parsed.error.issues
      .map((issue) => `  - ${issue.path.join(".")}: ${issue.message}`)
      .join("\n");

    throw new Error(
      `Environment validation failed:\n${issues}\n\n` +
        "Ensure all required environment variables are set (see .env.example).",
    );
  }

  return parsed.data;
}
