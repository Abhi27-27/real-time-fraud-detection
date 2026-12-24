/**
 * What happens to one message from Kafka. index.ts calls this for every message.
 *
 * Payment:
 *   1. card_id (customer fingerprint)          5. save the decision in Postgres
 *   2. load the customer's memory from Redis    6. save the updated memory to Redis
 *   3. compute the live features                7. if BLOCK: ask "why?" in the background
 *   4. ask the model: BLOCK or ALLOW
 * Chargeback:
 *   look up which customer the payment belonged to (Postgres), save the label, add 1 to their known frauds.
 *
 * Kafka may deliver a message twice (after a crash or restart). Every step is safe to repeat:
 * the memory is saved last and remembers the last payment it included, and Postgres ignores a second
 * insert of the same transaction. So a repeated message never double-counts.
 */
import type { Artifacts } from "./artifacts.js";
import type { ExplainQueue } from "./explainQueue.js";
import {
  alreadyProcessed, applyChargeback, cardIdOf, computeFeatures, modelFeatures,
  type ChargebackEvent, type TransactionEvent,
} from "./features.js";
import { BadRequestError, type ModelClient } from "./modelClient.js";
import type { Stats } from "./stats.js";
import type { CardStore, DecisionStore } from "./stores.js";

/** The message itself is broken: send it to the dead-letter topic instead of retrying forever. */
export class BadMessageError extends Error {}

export interface HandlerDeps {
  cards: CardStore;
  decisions: DecisionStore;
  model: ModelClient;
  explain: ExplainQueue | null;
  stats: Stats;
  artifacts: Artifacts;
  maxBackoffMs?: number;
}

export interface MessageInfo {
  kafkaTimestampMs?: number; // when the simulator put the message on Kafka
  heartbeat?: () => Promise<void>; // tells Kafka "still alive" while we wait for a retry
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function parse(value: string): TransactionEvent | ChargebackEvent {
  let ev: any;
  try {
    ev = JSON.parse(value);
  } catch {
    throw new BadMessageError("not valid JSON");
  }
  const needNumbers = (fields: string[]) => {
    for (const f of fields) if (typeof ev[f] !== "number") throw new BadMessageError(`field ${f} missing or not a number`);
  };
  if (ev?.type === "transaction") needNumbers(["TransactionID", "TransactionDT", "TransactionAmt", "card1"]);
  else if (ev?.type === "chargeback") needNumbers(["transaction_id", "known_at_s"]);
  else throw new BadMessageError(`unknown event type: ${ev?.type}`);
  return ev;
}

export function createHandler(deps: HandlerDeps) {
  const { cards, decisions, model, explain, stats, artifacts } = deps;
  const maxBackoff = deps.maxBackoffMs ?? 10_000;

  /** Keep trying a step that failed for a temporary reason (service down, restarting...). */
  async function retry<T>(what: string, fn: () => Promise<T>, info: MessageInfo): Promise<T> {
    let wait = 250;
    let lastLog = 0;
    for (;;) {
      try {
        return await fn();
      } catch (e) {
        if (e instanceof BadMessageError || e instanceof BadRequestError) throw e;
        if (Date.now() - lastLog > 30_000) {
          console.warn(`[retry] ${what} failed: ${(e as Error).message}. Retrying until it works ...`);
          lastLog = Date.now();
        }
        await sleep(wait);
        await info.heartbeat?.();
        wait = Math.min(wait * 2, maxBackoff);
      }
    }
  }

  async function onTransaction(ev: TransactionEvent, info: MessageInfo) {
    const start = performance.now();
    const cardId = cardIdOf(ev, artifacts.ctx);
    const before = await retry("Redis read", () => cards.get(cardId), info);
    if (alreadyProcessed(before, ev)) {
      stats.replays++;
      return;
    }
    const { features: live, after } = computeFeatures(before, ev, cardId, artifacts.ctx);
    const features = modelFeatures(ev, live, artifacts.featureNames);
    const result = await retry("model service", () => model.score(ev.TransactionID, features), info);
    const decisionMs = performance.now() - start; // the payment's answer is known here

    await retry("Postgres write", () => decisions.saveDecision({
      transactionId: ev.TransactionID, cardId, eventTimeS: ev.TransactionDT, amount: ev.TransactionAmt,
      fraudScore: result.fraud_score, decision: result.decision, threshold: result.threshold,
      modelVersion: result.model_version, latencyMs: Math.round(decisionMs * 1000) / 1000,
    }), info);
    await retry("Redis write", () => cards.set(cardId, after), info); // last: makes a replay a no-op

    stats.scored++;
    if (result.decision === "BLOCK") {
      stats.blocked++;
      explain?.push(async () => {
        const reasons = await model.explain(ev.TransactionID, features);
        await decisions.saveReasons(ev.TransactionID, reasons);
      });
    }
    stats.record(decisionMs, info.kafkaTimestampMs ? Date.now() - info.kafkaTimestampMs : null);
  }

  async function onChargeback(ev: ChargebackEvent, info: MessageInfo) {
    stats.chargebacks++;
    const cardId = await retry("Postgres read", () => decisions.cardOfTransaction(ev.transaction_id), info);
    await retry("Postgres write", () => decisions.saveLabel(ev.transaction_id, ev.known_at_s), info);
    if (!cardId) {
      stats.unknownChargebacks++; // the payment was never scored here (e.g. gateway started mid-stream)
      return;
    }
    const state = await retry("Redis read", () => cards.get(cardId), info);
    const next = applyChargeback(state, ev.transaction_id);
    if (next) await retry("Redis write", () => cards.set(cardId, next), info);
    else stats.replays++;
  }

  return async function handle(value: string, info: MessageInfo = {}) {
    const ev = parse(value);
    if (ev.type === "transaction") await onTransaction(ev, info);
    else await onChargeback(ev, info);
  };
}
