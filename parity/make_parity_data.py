"""Parity data: the notebook's features vs the gateway's features, on the same payments.

Writes two files into this folder:
  events.jsonl   the payment + chargeback stream, in exactly the simulator's order (only the columns features need)
  expected.csv   the notebook's value of every live feature for each payment (same order as the payments)

Then, in the gateway folder:  npm run parity   compares them and prints any difference.

The feature code below is copied from the notebook (Steps 3, 4, 4b, 4c, 4e) on purpose: it is the
"answer key". If you change a feature in the notebook, change it here too.

  py -3.13 make_parity_data.py               all 590,540 payments (about 2-3 minutes, ~250 MB of files)
  py -3.13 make_parity_data.py --limit 100000
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "simulator"))
from send_transactions import events  # noqa: E402  (same event order as the real simulator)

LIVE_FEATURES = ["amt_log", "hour", "day_of_week", "txn_last_1h", "txn_last_24h", "secs_since_last",
                 "card_txn_so_far", "amt_vs_card_avg",
                 "amt_zscore", "new_email", "new_device", "new_recipient_email", "n_emails_so_far",
                 "n_devices_so_far", "amt_cents",
                 "card1_freq", "addr1_freq", "P_emaildomain_freq", "DeviceInfo_freq", "card_id_freq",
                 "known_fraud_before", "known_txn_before", "known_fraud_share"]


def notebook_features(df: pd.DataFrame, label_delay_days: int) -> pd.DataFrame:
    """The notebook's feature steps, unchanged. Input and output are in any row order."""
    # Step 3
    START = pd.Timestamp("2017-12-01")
    df["ts"] = START + pd.to_timedelta(df["TransactionDT"], unit="s")
    df["hour"] = df["ts"].dt.hour
    df["day_of_week"] = df["ts"].dt.day_of_week

    # Step 4
    df["day"] = df["TransactionDT"] // 86400
    df["account_start_day"] = df["day"] - df["D1"]
    df["card_id"] = (df["card1"].astype(str).fillna("NA") + "_" + df["addr1"].astype(str).fillna("NA")
                     + "_" + df["account_start_day"].astype(str).fillna("NA"))
    df = df.sort_values(["card_id", "TransactionDT"]).reset_index(drop=True)
    df["amt_log"] = np.log1p(df["TransactionAmt"])
    codes = pd.factorize(df["card_id"])[0].astype(np.int64)
    t = df["TransactionDT"].to_numpy().astype(np.int64)
    LANE = 10**9
    key = codes * LANE + t
    assert np.all(np.diff(key) >= 0), "rows must be sorted by card, then time"
    idx = np.arange(len(df))
    for name, window in [("txn_last_1h", 3600), ("txn_last_24h", 86400)]:
        df[name] = idx - np.searchsorted(key, key - window, side="left")
    g = df.groupby("card_id", sort=False)
    df["card_txn_so_far"] = g.cumcount()
    df["secs_since_last"] = g["TransactionDT"].diff()
    past_sum = g["TransactionAmt"].cumsum() - df["TransactionAmt"]
    past_avg = past_sum / df["card_txn_so_far"].replace(0, np.nan)
    df["amt_vs_card_avg"] = df["TransactionAmt"] / past_avg

    # Step 4b
    g = df.groupby("card_id", sort=False)
    n_past = df["card_txn_so_far"]
    past_sq = (df["TransactionAmt"] ** 2).groupby(df["card_id"], sort=False).cumsum() - df["TransactionAmt"] ** 2
    past_mean = past_sum / n_past.replace(0, np.nan)
    past_var = (past_sq / n_past.replace(0, np.nan) - past_mean ** 2).clip(lower=0)
    past_std = np.sqrt(past_var).replace(0, np.nan)
    df["amt_zscore"] = (df["TransactionAmt"] - past_mean) / past_std
    for col, new_name, count_name in [("P_emaildomain", "new_email", "n_emails_so_far"),
                                      ("DeviceInfo", "new_device", "n_devices_so_far"),
                                      ("R_emaildomain", "new_recipient_email", None)]:
        first_use = ~df.duplicated(["card_id", col])
        df[new_name] = (first_use & (n_past > 0)).astype(int)
        if count_name:
            first = first_use.astype(int)
            df[count_name] = first.groupby(df["card_id"], sort=False).cumsum() - first
    df["amt_cents"] = (df["TransactionAmt"] - np.floor(df["TransactionAmt"])).round(3)

    # Step 4c
    train_rows = df["TransactionDT"].rank(method="first") <= int(0.7 * len(df))
    for col in ["card1", "addr1", "P_emaildomain", "DeviceInfo", "card_id"]:
        k = df[col].astype(str).fillna("NA")
        counts = k[train_rows].value_counts()
        df[f"{col}_freq"] = k.map(counts).fillna(0).astype(int)

    # Step 4e
    delay = label_delay_days * 86400
    codes = pd.factorize(df["card_id"])[0].astype(np.int64)
    key = codes * LANE + df["TransactionDT"].to_numpy().astype(np.int64)
    group_start = np.searchsorted(key, codes * LANE, side="left")
    known_end = np.searchsorted(key, key - delay, side="right")
    known_end = np.maximum(known_end, group_start)
    cum_fraud = np.concatenate([[0], np.cumsum(df["isFraud"].to_numpy())])
    df["known_fraud_before"] = cum_fraud[known_end] - cum_fraud[group_start]
    df["known_txn_before"] = known_end - group_start
    df["known_fraud_share"] = df["known_fraud_before"] / df["known_txn_before"].replace(0, np.nan)
    return df


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-dir", type=Path, default=ROOT / "training" / "data" / "ieee-cis")
    p.add_argument("--artifacts", type=Path, default=ROOT / "training" / "artifacts")
    p.add_argument("--limit", type=int, default=0, help="only the first N payments in time (0 = all)")
    args = p.parse_args()

    meta = json.loads((args.artifacts / "fraud_meta.json").read_text())
    delay_days = int(meta.get("switches", {}).get("label_delay_days", 60))
    print(f"Label delay: {delay_days} days. Loading data ...")
    cols = ["TransactionID", "isFraud", "TransactionDT", "TransactionAmt", "card1", "addr1", "D1",
            "P_emaildomain", "R_emaildomain"]
    txn = pd.read_csv(args.data_dir / "train_transaction.csv", usecols=cols)
    idt = pd.read_csv(args.data_dir / "train_identity.csv", usecols=["TransactionID", "DeviceInfo"])
    raw = txn.merge(idt, on="TransactionID", how="left")

    # Features exactly like the notebook: on ALL payments (that is what the frequency tables were built from)
    feats = notebook_features(raw.copy(), delay_days).set_index("TransactionID")

    # Stream order exactly like the simulator
    stream_df = raw.sort_values("TransactionDT", kind="stable").reset_index(drop=True)
    if args.limit:
        stream_df = stream_df.iloc[: args.limit]

    out = Path(__file__).resolve().parent
    n_txn = n_cb = 0
    ids = []
    with open(out / "events.jsonl", "w") as f:
        for key, ev in events(stream_df, delay_days * 86400, None):
            f.write(json.dumps({"key": key, "event": ev}) + "\n")
            if ev["type"] == "transaction":
                ids.append(ev["TransactionID"])
                n_txn += 1
            else:
                n_cb += 1
    expected = feats.loc[ids, LIVE_FEATURES]
    expected.to_csv(out / "expected.csv", index_label="TransactionID")
    print(f"Wrote events.jsonl ({n_txn:,} payments, {n_cb:,} chargebacks) and expected.csv")
    print("Next: in the gateway folder run   npm run parity")


if __name__ == "__main__":
    main()
