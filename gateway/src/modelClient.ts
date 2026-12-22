/** Talks to the model service (FastAPI). */
export interface ScoreResult {
  fraud_score: number;
  decision: "BLOCK" | "ALLOW";
  threshold: number;
  model_version: string;
  latency_ms: number;
  missing_features: number;
}

export interface Reason {
  feature: string;
  description: string;
  value: string | number | null;
  impact: number;
}

export interface ModelClient {
  score(transactionId: number, features: Record<string, unknown>): Promise<ScoreResult>;
  explain(transactionId: number, features: Record<string, unknown>): Promise<Reason[]>;
}

/** Worth trying again later: the service is down, restarting, overloaded or slow. */
export class TemporaryError extends Error {}
/** Trying again will not help: the request itself is wrong. */
export class BadRequestError extends Error {}

export class HttpModelClient implements ModelClient {
  constructor(private baseUrl: string, private timeoutMs: number) {}

  private async post<T>(path: string, body: unknown): Promise<T> {
    let res: Response;
    try {
      res = await fetch(`${this.baseUrl}${path}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (e) {
      throw new TemporaryError(`model service unreachable (${(e as Error).message})`);
    }
    if (res.status >= 500 || res.status === 429) throw new TemporaryError(`model service answered ${res.status}`);
    if (!res.ok) throw new BadRequestError(`model service rejected the request: ${res.status} ${await res.text()}`);
    return (await res.json()) as T;
  }

  score(transactionId: number, features: Record<string, unknown>) {
    return this.post<ScoreResult>("/score/transaction", { transaction_id: String(transactionId), features });
  }

  async explain(transactionId: number, features: Record<string, unknown>) {
    const r = await this.post<{ reasons: Reason[] }>("/explain", { transaction_id: String(transactionId), features });
    return r.reasons;
  }

  async health(): Promise<{ model_version: string; n_features: number; threshold: number }> {
    const res = await fetch(`${this.baseUrl}/health`, { signal: AbortSignal.timeout(this.timeoutMs) });
    if (!res.ok) throw new Error(`health check answered ${res.status}`);
    return res.json() as Promise<{ model_version: string; n_features: number; threshold: number }>;
  }
}
