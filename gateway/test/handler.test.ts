import { test } from "node:test";
import assert from "node:assert/strict";
import type { Artifacts } from "../src/artifacts.js";
import { ExplainQueue } from "../src/explainQueue.js";
import { BadMessageError, createHandler } from "../src/handler.js";
import { TemporaryError, type ModelClient, type ScoreResult } from "../src/modelClient.js";
import { Stats } from "../src/stats.js";
import { MemoryCardStore, MemoryDecisionStore } from "../src/stores.js";

const artifacts: Artifacts = {
  featureNames: ["TransactionAmt", "card1", "txn_last_24h", "known_fraud_before", "P_emaildomain"],
  threshold: 0.5,
  ctx: { freqMaps: {}, missingToken: "NA", labelDelayS: 60 * 86400 },
};

/** A pretend model: blocks amounts over 1000, can be told to fail a few times. */
class FakeModel implements ModelClient {
  calls: Record<string, unknown>[] = [];
  failNext = 0;
  async score(_id: number, features: Record<string, unknown>): Promise<ScoreResult> {
    if (this.failNext > 0) {
      this.failNext--;
      throw new TemporaryError("down");
    }
    this.calls.push(features);
    const block = (features.TransactionAmt as number) > 1000;
    return { fraud_score: block ? 0.9 : 0.01, decision: block ? "BLOCK" : "ALLOW", threshold: 0.5, model_version: "test", latency_ms: 1, missing_features: 0 };
  }
  async explain() {
    return [{ feature: "TransactionAmt", description: "amount", value: 5000, impact: 2 }];
  }
}

function setup() {
  const cards = new MemoryCardStore();
  const decisions = new MemoryDecisionStore();
  const model = new FakeModel();
  const explain = new ExplainQueue(1, 10);
  const stats = new Stats();
  const handle = createHandler({ cards, decisions, model, explain, stats, artifacts, maxBackoffMs: 5 });
  return { cards, decisions, model, explain, stats, handle };
}

const pay = (id: number, t: number, amt: number, extra: object = {}) =>
  JSON.stringify({ type: "transaction", TransactionID: id, TransactionDT: t, TransactionAmt: amt, card1: 111, addr1: 200, D1: 10, ...extra });
const DAY = 86400;

test("scores a payment, stores the decision and sends every feature the model expects", async () => {
  const { handle, decisions, model } = setup();
  await handle(pay(1, 100 * DAY, 25, { P_emaildomain: "gmail.com" }));
  const d = decisions.decisions.get(1)!;
  assert.equal(d.decision, "ALLOW");
  assert.equal(d.cardId, "111_200.0_90.0");
  assert.deepEqual(Object.keys(model.calls[0]).sort(), [...artifacts.featureNames].sort());
  assert.equal(model.calls[0].P_emaildomain, "gmail.com");
});

test("a message delivered twice is not counted twice", async () => {
  const { handle, cards, decisions, stats } = setup();
  await handle(pay(1, 100 * DAY, 25));
  await handle(pay(2, 100 * DAY + 60, 30));
  await handle(pay(2, 100 * DAY + 60, 30)); // Kafka re-delivery
  assert.equal((await cards.get("111_200.0_90.0"))!.n, 2);
  assert.equal(decisions.decisions.size, 2);
  assert.equal(stats.replays, 1);
});

test("a chargeback raises known_fraud_before for the customer's later payments", async () => {
  const { handle, model, decisions } = setup();
  await handle(pay(1, 100 * DAY, 25));
  await handle(JSON.stringify({ type: "chargeback", transaction_id: 1, card1: 111, known_at_s: 160 * DAY }));
  await handle(JSON.stringify({ type: "chargeback", transaction_id: 1, card1: 111, known_at_s: 160 * DAY })); // replay
  await handle(pay(2, 160 * DAY, 25, { D1: 70 }));
  assert.equal(model.calls[1].known_fraud_before, 1);
  assert.equal(decisions.labels.size, 1);
});

test("a blocked payment gets its reasons in the background", async () => {
  const { handle, decisions, explain } = setup();
  await handle(pay(7, 100 * DAY, 5000));
  await explain.drain(1000);
  assert.equal(decisions.decisions.get(7)!.decision, "BLOCK");
  assert.ok(Array.isArray(decisions.decisions.get(7)!.reasons));
});

test("waits and retries when the model service is temporarily down", async () => {
  const { handle, decisions, model } = setup();
  model.failNext = 3;
  await handle(pay(1, 100 * DAY, 25));
  assert.equal(decisions.decisions.size, 1);
});

test("broken messages are rejected (they go to the dead-letter topic)", async () => {
  const { handle } = setup();
  await assert.rejects(handle("{not json"), BadMessageError);
  await assert.rejects(handle(JSON.stringify({ type: "transaction", TransactionID: 1 })), BadMessageError);
  await assert.rejects(handle(JSON.stringify({ type: "refund" })), BadMessageError);
});
