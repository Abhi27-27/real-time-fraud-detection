/**
 * Loads what the notebook saved (Step 10) that the gateway needs:
 *   fraud_meta.json       the model's feature list and the label delay
 *   fraud_freq_maps.json  the "how common is this value" tables (Step 4c)
 */
import { readFileSync, existsSync } from "node:fs";
import path from "node:path";
import { config } from "./config.js";
import type { FeatureContext } from "./features.js";

/** Features the gateway computes itself (features.ts). Everything else the model needs comes straight from the payment. */
export const LIVE_FEATURES = [
  "amt_log", "hour", "day_of_week", "txn_last_1h", "txn_last_24h", "secs_since_last", "card_txn_so_far",
  "amt_vs_card_avg", "amt_zscore", "new_email", "new_device", "new_recipient_email", "n_emails_so_far",
  "n_devices_so_far", "amt_cents", "card1_freq", "addr1_freq", "P_emaildomain_freq", "DeviceInfo_freq",
  "card_id_freq", "known_fraud_before", "known_txn_before", "known_fraud_share",
];

const RAW_COLUMN = /^(TransactionAmt|ProductCD|card[1-6]|addr[12]|dist1|[PR]_emaildomain|C\d+|D\d+|M\d|V\d+|DeviceType|DeviceInfo)$/;

export interface Artifacts {
  featureNames: string[];
  threshold: number;
  ctx: FeatureContext;
}

export function loadArtifacts(dir = config.artifactsDir): Artifacts {
  const metaPath = path.join(dir, "fraud_meta.json");
  const freqPath = path.join(dir, "fraud_freq_maps.json");
  for (const p of [metaPath, freqPath]) {
    if (!existsSync(p)) throw new Error(`Not found: ${p}. Run the notebook's Save step, or set ARTIFACTS_DIR in .env.`);
  }
  const meta = JSON.parse(readFileSync(metaPath, "utf8"));
  const freqMaps = JSON.parse(readFileSync(freqPath, "utf8")) as Record<string, Record<string, number>>;
  const switches = meta.switches ?? {};

  if (switches.more_customer) {
    throw new Error("The model uses the Step 4d 'more customer' features, which this gateway does not compute yet.");
  }
  const featureNames: string[] = meta.features;
  const unknown = featureNames.filter((f) => !LIVE_FEATURES.includes(f) && !RAW_COLUMN.test(f));
  if (unknown.length) throw new Error(`The model expects features the gateway cannot produce: ${unknown.join(", ")}`);

  // pandas 3 writes a missing value as "NA" in these tables, pandas 2 wrote "nan": use whichever the notebook used
  const keys = Object.keys(freqMaps.card_id ?? {});
  const missingToken = keys.some((k) => k.split("_").includes("nan")) && !keys.some((k) => k.split("_").includes("NA"))
    ? "nan" : "NA";

  return {
    featureNames,
    threshold: Number(meta.threshold),
    ctx: { freqMaps, missingToken, labelDelayS: Number(switches.label_delay_days ?? 60) * 86400 },
  };
}
