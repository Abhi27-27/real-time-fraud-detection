/**
 * Parity test: does the gateway compute every live feature exactly like the notebook?
 *
 * 1. In the parity folder:  py -3.13 make_parity_data.py    (writes events.jsonl + expected.csv)
 * 2. Here:                  npm run parity
 *
 * It feeds the same payment + chargeback stream through the gateway's feature code (memory instead of
 * Redis) and compares each feature with the notebook's value. Any difference = training/serving skew,
 * the classic bug where a model behaves differently in production than in the notebook.
 */
import { createReadStream, existsSync } from "node:fs";
import { createInterface } from "node:readline";
import path from "node:path";
import { loadArtifacts } from "../src/artifacts.js";
import {
  alreadyProcessed, applyChargeback, cardIdOf, computeFeatures,
  type CardState, type ChargebackEvent, type TransactionEvent,
} from "../src/features.js";

const parityDir = path.resolve(process.argv[2] ?? "../parity");
const eventsPath = path.join(parityDir, "events.jsonl");
const expectedPath = path.join(parityDir, "expected.csv");
if (!existsSync(eventsPath) || !existsSync(expectedPath)) {
  console.error(`Missing ${eventsPath} or ${expectedPath}. Run  py -3.13 make_parity_data.py  in the parity folder first.`);
  process.exit(1);
}

const { ctx } = loadArtifacts();
console.log(`Missing values written as "${ctx.missingToken}", label delay ${ctx.labelDelayS / 86400} days`);

const lines = (p: string) => createInterface({ input: createReadStream(p), crlfDelay: Infinity })[Symbol.asyncIterator]();
const expectedRows = lines(expectedPath);
const header: string[] = String((await expectedRows.next()).value).split(",");
const featureNames = header.slice(1);

const cards = new Map<string, CardState>();
const cardOfTxn = new Map<number, string>();
const stats = new Map<string, { bad: number; maxDiff: number }>(featureNames.map((f) => [f, { bad: 0, maxDiff: 0 }]));
const examples: string[] = [];
let payments = 0;
let chargebacks = 0;

const same = (a: number | null, b: number | null) =>
  (a === null && b === null) || (a !== null && b !== null && Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(b)));

for await (const line of lines(eventsPath)) {
  const { event } = JSON.parse(line) as { event: TransactionEvent | ChargebackEvent };
  if (event.type === "chargeback") {
    const cardId = cardOfTxn.get(event.transaction_id);
    if (cardId) {
      const next = applyChargeback(cards.get(cardId) ?? null, event.transaction_id);
      if (next) cards.set(cardId, next);
    }
    chargebacks++;
    continue;
  }
  const cardId = cardIdOf(event, ctx);
  const before = cards.get(cardId) ?? null;
  if (alreadyProcessed(before, event)) throw new Error(`Payment ${event.TransactionID} wrongly seen as a replay`);
  const { features, after } = computeFeatures(before, event, cardId, ctx);
  cards.set(cardId, after);
  cardOfTxn.set(event.TransactionID, cardId);

  const row: string[] = String((await expectedRows.next()).value).split(",");
  if (Number(row[0]) !== event.TransactionID) throw new Error(`Order mismatch at payment ${event.TransactionID}`);
  featureNames.forEach((f, i) => {
    const want = row[i + 1] === "" ? null : Number(row[i + 1]);
    const got = features[f] ?? null;
    if (!same(got, want)) {
      const s = stats.get(f)!;
      s.bad++;
      if (got !== null && want !== null) s.maxDiff = Math.max(s.maxDiff, Math.abs(got - want));
      if (examples.length < 10) examples.push(`  payment ${event.TransactionID} card ${cardId}: ${f} gateway=${got} notebook=${want}`);
    } else if (got !== null && want !== null) {
      const s = stats.get(f)!;
      s.maxDiff = Math.max(s.maxDiff, Math.abs(got - want));
    }
  });
  payments++;
  if (payments % 100000 === 0) console.log(`  checked ${payments.toLocaleString()} payments ...`);
}

console.log(`\nChecked ${payments.toLocaleString()} payments and ${chargebacks.toLocaleString()} chargebacks, ${cards.size.toLocaleString()} customers\n`);
console.log("feature".padEnd(22), "mismatches".padStart(10), "  largest difference");
let total = 0;
for (const [f, s] of stats) {
  total += s.bad;
  console.log(f.padEnd(22), String(s.bad).padStart(10), "  " + (s.maxDiff === 0 ? "0 (identical)" : s.maxDiff.toExponential(2)));
}
if (total) {
  console.log("\nFirst differences:\n" + examples.join("\n"));
  console.log(`\nFAIL: ${total} feature values differ from the notebook.`);
  process.exit(1);
}
console.log("\nPASS: every live feature matches the notebook.");
