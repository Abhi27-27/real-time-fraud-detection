/**
 * Where the gateway keeps things:
 *   CardStore      the per-customer memory (Redis in real life, a Map in tests)
 *   DecisionStore  the permanent record book (Postgres in real life, arrays in tests)
 */
import { Redis } from "ioredis";
import pg from "pg";
import type { CardState } from "./features.js";

export interface CardStore {
  get(cardId: string): Promise<CardState | null>;
  set(cardId: string, state: CardState): Promise<void>;
}

export class RedisCardStore implements CardStore {
  constructor(private redis: Redis) {}
  async get(cardId: string) {
    const json = await this.redis.get(`card:${cardId}`);
    return json ? (JSON.parse(json) as CardState) : null;
  }
  async set(cardId: string, state: CardState) {
    await this.redis.set(`card:${cardId}`, JSON.stringify(state));
  }
}

export class MemoryCardStore implements CardStore {
  map = new Map<string, CardState>();
  async get(cardId: string) {
    return this.map.get(cardId) ?? null;
  }
  async set(cardId: string, state: CardState) {
    this.map.set(cardId, state);
  }
}

export interface Decision {
  transactionId: number;
  cardId: string;
  eventTimeS: number;
  amount: number;
  fraudScore: number;
  decision: "BLOCK" | "ALLOW";
  threshold: number;
  modelVersion: string;
  latencyMs: number;
}

export interface DecisionStore {
  saveDecision(d: Decision): Promise<void>; // must ignore a second save of the same transaction
  cardOfTransaction(transactionId: number): Promise<string | null>;
  saveLabel(transactionId: number, knownAtS: number): Promise<void>;
  saveReasons(transactionId: number, reasons: unknown): Promise<void>;
}

export class PgDecisionStore implements DecisionStore {
  constructor(private pool: pg.Pool) {}

  async saveDecision(d: Decision) {
    // ON CONFLICT DO NOTHING: if Kafka delivers a payment twice, the first decision stays (idempotent)
    await this.pool.query(
      `INSERT INTO decisions (transaction_id, card_id, event_time_s, amount, fraud_score, decision, threshold,
                              model_version, latency_ms)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (transaction_id) DO NOTHING`,
      [d.transactionId, d.cardId, d.eventTimeS, d.amount, d.fraudScore, d.decision, d.threshold, d.modelVersion, d.latencyMs],
    );
  }

  async cardOfTransaction(transactionId: number) {
    const r = await this.pool.query("SELECT card_id FROM decisions WHERE transaction_id = $1", [transactionId]);
    return r.rows[0]?.card_id ?? null;
  }

  async saveLabel(transactionId: number, knownAtS: number) {
    await this.pool.query(
      "INSERT INTO labels (transaction_id, is_fraud, known_at_s) VALUES ($1, true, $2) ON CONFLICT DO NOTHING",
      [transactionId, knownAtS],
    );
  }

  async saveReasons(transactionId: number, reasons: unknown) {
    await this.pool.query("UPDATE decisions SET reasons = $2 WHERE transaction_id = $1", [transactionId, JSON.stringify(reasons)]);
  }
}

export class MemoryDecisionStore implements DecisionStore {
  decisions = new Map<number, Decision & { reasons?: unknown }>();
  labels = new Map<number, number>();
  async saveDecision(d: Decision) {
    if (!this.decisions.has(d.transactionId)) this.decisions.set(d.transactionId, d);
  }
  async cardOfTransaction(id: number) {
    return this.decisions.get(id)?.cardId ?? null;
  }
  async saveLabel(id: number, knownAtS: number) {
    if (!this.labels.has(id)) this.labels.set(id, knownAtS);
  }
  async saveReasons(id: number, reasons: unknown) {
    const d = this.decisions.get(id);
    if (d) d.reasons = reasons;
  }
}
