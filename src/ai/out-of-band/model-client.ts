/**
 * Generic inference request sent to an LLM or model endpoint.
 */
export interface ModelRequest {
  /** Model identifier (e.g. "llama3", "gpt-4"). */
  model: string;
  /** Prompt or system prompt to send. */
  prompt: string;
  /** Optional sampling temperature. */
  temperature?: number;
  /** Optional maximum tokens to generate. */
  maxTokens?: number;
}

/**
 * Response from a model inference call.
 */
export interface ModelResponse {
  /** Generated text. */
  text: string;
  /** Total tokens used (prompt + generation). */
  totalTokens: number;
  /** Elapsed milliseconds for the inference. */
  latencyMs: number;
}

/**
 * HTTP-based client for making inference requests to an
 * LLM model endpoint (e.g. Ollama, OpenAI-compatible API).
 */
export class ModelClient {
  private readonly endpoint: string;
  private readonly defaultModel: string;

  constructor(endpoint: string, defaultModel: string = "llama3") {
    this.endpoint = endpoint;
    this.defaultModel = defaultModel;
  }

  /**
   * Send a completion request to the configured model endpoint.
   */
  public async complete(request: ModelRequest): Promise<ModelResponse> {
    const start = performance.now();
    const body = JSON.stringify({
      model: request.model ?? this.defaultModel,
      prompt: request.prompt,
      temperature: request.temperature ?? 0.7,
      max_tokens: request.maxTokens ?? 512,
      stream: false,
    });

    const response = await fetch(this.endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body,
    });

    if (!response.ok) {
      throw new Error(
        `Model client received HTTP ${response.status}: ${response.statusText}`,
      );
    }

    const data = (await response.json()) as { response?: string };
    const elapsed = Math.ceil(performance.now() - start);

    return {
      text: data.response ?? "",
      totalTokens: 0,
      latencyMs: elapsed,
    };
  }
}
