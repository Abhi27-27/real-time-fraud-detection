/**
 * The live features: the same "facts about this payment" the notebook computed in Step 4,
 * but worked out one payment at a time from a small per-customer memory (CardState).
 *
 * This file is PURE: no Kafka, Redis or network. Given (memory before, payment) it returns
 * (features, memory after). That makes it easy to test against the notebook (scripts/parity.ts).
 *
 * Notebook step  ->  feature(s)
 *   Step 3   hour, day_of_week
 *   Step 4   card_id, amt_log, txn_last_1h, txn_last_24h, secs_since_last, card_txn_so_far, amt_vs_card_avg
 *   Step 4b  amt_zscore, new_email, new_device, new_recipient_email, n_emails_so_far, n_devices_so_far, amt_cents
 *   Step 4c  card1_freq, addr1_freq, P_emaildomain_freq, DeviceInfo_freq, card_id_freq   (fixed tables)
 *   Step 4e  known_fraud_before, known_txn_before, known_fraud_share                       (60-day delay)
 */
import { kahanAdd, npRound, pyFloatStr, type KahanSum } from "./pyformat.js";

export type Raw = string | number | null | undefined;

/** One payment as the simulator sends it. Missing values are simply absent. */
export interface TransactionEvent {
  type: "transaction";
  TransactionID: number;
  TransactionDT: number; // seconds
  TransactionAmt: number;
  card1: number;
  addr1?: number;
  D1?: number;
  P_emaildomain?: string;
  R_emaildomain?: string;
  DeviceInfo?: string;
  [field: string]: Raw;
}

/** A fraud confirmed later (the customer disputed the payment). */
export interface ChargebackEvent {
  type: "chargeback";
  transaction_id: number;
  card1: number;
  known_at_s: number;
}

/** What the gateway remembers about one customer (stored in Redis as JSON under card:<card_id>). */
export interface CardState {
  n: number; // payments seen so far
  amt: KahanSum; // running total of amounts
  amtSq: KahanSum; // running total of amount squared (for the standard deviation)
  lastT: number | null; // time of the previous payment
  lastId: number; // ID of the previous payment: with lastT, tells us if a payment was already processed
  recent: number[]; // times of payments in the last 24 hours (for the 1h / 24h counts)
  emails: (string | null)[]; // email domains used before (null = missing)
  devices: (string | null)[];
  recipientEmails: (string | null)[];
  pending: number[]; // times of payments not yet older than the label delay
  matured: number; // payments older than the label delay (the bank would know if they were fraud)
  frauds: number[]; // payment IDs confirmed as fraud by a chargeback
}

export interface FeatureContext {
  freqMaps: Record<string, Record<string, number>>; // fraud_freq_maps.json from the notebook
  missingToken: string; // how pandas wrote a missing value as text: "NA" (pandas 3) or "nan" (pandas 2)
  labelDelayS: number; // e.g. 60 days in seconds
}

export type FeatureValue = number | null;
export type LiveFeatures = Record<string, FeatureValue>;

const HOUR = 3600;
const DAY = 86400;
const START_WEEKDAY = 4; // the notebook pinned TransactionDT = 0 to Friday 2017-12-01 (Monday = 0)

export function emptyState(): CardState {
  return {
    n: 0, amt: { sum: 0, comp: 0 }, amtSq: { sum: 0, comp: 0 }, lastT: null, lastId: -1,
    recent: [], emails: [], devices: [], recipientEmails: [], pending: [], matured: 0, frauds: [],
  };
}

const present = (v: Raw): v is string | number => v !== null && v !== undefined && !(typeof v === "number" && Number.isNaN(v));

/** The customer fingerprint: card1 + addr1 + the day the account was opened, written exactly like pandas. */
export function cardIdOf(ev: TransactionEvent, ctx: FeatureContext): string {
  const day = Math.floor(ev.TransactionDT / DAY);
  const addr1 = present(ev.addr1) ? pyFloatStr(Number(ev.addr1)) : ctx.missingToken;
  const start = present(ev.D1) ? pyFloatStr(day - Number(ev.D1)) : ctx.missingToken;
  return `${String(ev.card1)}_${addr1}_${start}`;
}

/** True if this payment (or a later one of the same customer) was already processed: a replay. */
export function alreadyProcessed(state: CardState | null, ev: TransactionEvent): boolean {
  if (!state || state.lastT === null) return false;
  return ev.TransactionDT < state.lastT || (ev.TransactionDT === state.lastT && ev.TransactionID <= state.lastId);
}

function freqKey(v: Raw, ctx: FeatureContext, isFloat: boolean): string {
  if (!present(v)) return ctx.missingToken;
  return isFloat ? pyFloatStr(Number(v)) : String(v);
}

function lookup(ctx: FeatureContext, col: string, key: string): number {
  return ctx.freqMaps[col]?.[key] ?? 0; // a value never seen in training counts as 0
}

/** Features for one payment, using only this customer's past. Returns the updated memory too. */
export function computeFeatures(
  before: CardState | null,
  ev: TransactionEvent,
  cardId: string,
  ctx: FeatureContext,
): { features: LiveFeatures; after: CardState } {
  const s = before ?? emptyState();
  const t = ev.TransactionDT;
  const amt = ev.TransactionAmt;
  const n = s.n;

  // --- Step 3: time of day / day of week
  const hour = Math.floor(t / HOUR) % 24;
  const dayOfWeek = (START_WEEKDAY + Math.floor(t / DAY)) % 7;

  // --- Step 4: velocity (payments of this customer in the last 1h / 24h, earlier ones only)
  const recent = s.recent.filter((x) => x >= t - DAY);
  const txnLast1h = recent.filter((x) => x >= t - HOUR).length;
  const txnLast24h = recent.length;
  recent.push(t);

  // Running totals, added in pandas' Kahan way; "past" = total including this payment minus this payment,
  // exactly the notebook's  cumsum() - TransactionAmt
  const amtTotal = kahanAdd(s.amt, amt);
  const sq = amt * amt;
  const sqTotal = kahanAdd(s.amtSq, sq);
  const pastSum = amtTotal.sum - amt;
  const pastSq = sqTotal.sum - sq;
  const pastMean = n > 0 ? pastSum / n : NaN;
  const amtVsCardAvg = n > 0 ? amt / pastMean : NaN;

  // --- Step 4b: behaviour
  const pastVar = Math.max(pastSq / n - pastMean * pastMean, 0); // NaN stays NaN when n = 0
  const pastStd = Math.sqrt(pastVar);
  const amtZscore = pastStd === 0 ? NaN : (amt - pastMean) / pastStd;

  const email = present(ev.P_emaildomain) ? String(ev.P_emaildomain) : null;
  const device = present(ev.DeviceInfo) ? String(ev.DeviceInfo) : null;
  const rEmail = present(ev.R_emaildomain) ? String(ev.R_emaildomain) : null;
  const isNew = (seen: (string | null)[], v: string | null) => (!seen.includes(v) && n > 0 ? 1 : 0);
  const addSeen = (seen: (string | null)[], v: string | null) => (seen.includes(v) ? seen : [...seen, v]);

  // --- Step 4e: fraud history the bank already knows (payments older than the label delay)
  const pending = [...s.pending];
  let matured = s.matured;
  while (pending.length && pending[0] <= t - ctx.labelDelayS) {
    pending.shift();
    matured += 1;
  }
  const knownFraud = s.frauds.length; // chargebacks arrive exactly when a payment becomes "old enough"
  pending.push(t);

  const features: LiveFeatures = {
    amt_log: Math.log1p(amt),
    hour,
    day_of_week: dayOfWeek,
    txn_last_1h: txnLast1h,
    txn_last_24h: txnLast24h,
    secs_since_last: s.lastT === null ? NaN : t - s.lastT,
    card_txn_so_far: n,
    amt_vs_card_avg: amtVsCardAvg,
    amt_zscore: amtZscore,
    new_email: isNew(s.emails, email),
    new_device: isNew(s.devices, device),
    new_recipient_email: isNew(s.recipientEmails, rEmail),
    n_emails_so_far: s.emails.length,
    n_devices_so_far: s.devices.length,
    amt_cents: npRound(amt - Math.floor(amt), 3),
    // --- Step 4c: how common each value was in the training period (fixed tables)
    card1_freq: lookup(ctx, "card1", freqKey(ev.card1, ctx, false)),
    addr1_freq: lookup(ctx, "addr1", freqKey(ev.addr1, ctx, true)),
    P_emaildomain_freq: lookup(ctx, "P_emaildomain", freqKey(ev.P_emaildomain, ctx, false)),
    DeviceInfo_freq: lookup(ctx, "DeviceInfo", freqKey(ev.DeviceInfo, ctx, false)),
    card_id_freq: lookup(ctx, "card_id", cardId),
    known_fraud_before: knownFraud,
    known_txn_before: matured,
    known_fraud_share: matured > 0 ? knownFraud / matured : NaN,
  };
  for (const k of Object.keys(features)) {
    if (Number.isNaN(features[k])) features[k] = null; // NaN -> null ("missing") in JSON
  }

  const after: CardState = {
    n: n + 1, amt: amtTotal, amtSq: sqTotal, lastT: t, lastId: ev.TransactionID, recent,
    emails: addSeen(s.emails, email), devices: addSeen(s.devices, device),
    recipientEmails: addSeen(s.recipientEmails, rEmail), pending, matured, frauds: s.frauds,
  };
  return { features, after };
}

/** A chargeback: remember this payment was fraud. Returns null if it was already counted (a replay). */
export function applyChargeback(state: CardState | null, transactionId: number): CardState | null {
  const s = state ?? emptyState();
  if (s.frauds.includes(transactionId)) return null;
  return { ...s, frauds: [...s.frauds, transactionId] };
}

/** Builds the full request for the model: every feature it expects, in any order, null if missing. */
export function modelFeatures(
  ev: TransactionEvent,
  live: LiveFeatures,
  featureNames: string[],
): Record<string, string | number | null> {
  const out: Record<string, string | number | null> = {};
  for (const f of featureNames) {
    if (f in live) out[f] = live[f];
    else {
      const v = ev[f];
      out[f] = present(v) ? v : null;
    }
  }
  return out;
}
