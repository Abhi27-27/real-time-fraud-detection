"""Payment simulator: replays the Kaggle transactions, in time order, onto the Kafka topic `payments`.

Two kinds of events go on the same topic, keyed by card1 so one card's events stay in order:
  {"type": "transaction", ...raw payment fields...}      the payment to score (no fraud label!)
  {"type": "chargeback", "transaction_id": ..., ...}     a fraud confirmed LABEL_DELAY_DAYS later

Examples (from the simulator folder):
  py -3.13 send_transactions.py --dry-run 5                 print 5 events, send nothing
  py -3.13 send_transactions.py --limit 20000 --rate 500    send 20,000 payments at 500/second
  py -3.13 send_transactions.py                             replay everything as fast as possible
"""
import argparse
import heapq
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

TOPIC = "payments"
DEFAULT_DATA = Path(__file__).resolve().parents[1] / "training" / "data" / "ieee-cis"


def load(data_dir: Path) -> pd.DataFrame:
    print(f"Loading data from {data_dir} ...", file=sys.stderr)
    txn = pd.read_csv(data_dir / "train_transaction.csv")       # full precision, exactly as in training
    idt = pd.read_csv(data_dir / "train_identity.csv", usecols=["TransactionID", "DeviceType", "DeviceInfo"])
    df = txn.merge(idt, on="TransactionID", how="left").sort_values("TransactionDT", kind="stable")
    print(f"Loaded {len(df):,} payments", file=sys.stderr)
    return df.reset_index(drop=True)


def clean(v):
    """JSON-safe value; missing values are left out of the message entirely (smaller messages)."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, (np.floating,)):
        return None if np.isnan(v) else float(v)
    if isinstance(v, (np.integer,)):
        return int(v)
    return v


def events(df: pd.DataFrame, label_delay_s: int, limit: int | None):
    """Yield (key, event) pairs in simulated-time order, interleaving delayed chargebacks."""
    cols = [c for c in df.columns if c != "isFraud"]
    pending = []                                   # heap of (known_at_s, transaction_id, card1)
    n = 0
    for row in df.itertuples(index=False):
        r = row._asdict()
        t = int(r["TransactionDT"])
        while pending and pending[0][0] <= t:        # chargebacks the bank learns about before this payment
            known_at, tid, card1 = heapq.heappop(pending)
            yield str(card1), {"type": "chargeback", "transaction_id": tid, "card1": card1, "known_at_s": known_at}
        event = {"type": "transaction"}
        for c in cols:
            v = clean(r[c])
            if v is not None:
                event[c] = v
        yield str(r["card1"]), event
        if r["isFraud"] == 1:
            heapq.heappush(pending, (t + label_delay_s, int(r["TransactionID"]), int(r["card1"])))
        n += 1
        if limit and n >= limit:
            return


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-dir", type=Path, default=DEFAULT_DATA)
    p.add_argument("--brokers", default="localhost:19092")
    p.add_argument("--rate", type=float, default=0, help="payments per second (0 = as fast as possible)")
    p.add_argument("--limit", type=int, default=None, help="stop after this many payments")
    p.add_argument("--label-delay-days", type=int, default=60)
    p.add_argument("--dry-run", type=int, default=0, metavar="N", help="print N events and exit")
    args = p.parse_args()

    df = load(args.data_dir)
    stream = events(df, args.label_delay_days * 86400, args.limit)

    if args.dry_run:
        for _, (key, ev) in zip(range(args.dry_run), stream):
            print(key, json.dumps(ev)[:300])
        return

    from confluent_kafka import Producer             # imported here so --dry-run works without Kafka
    # gzip: compresses the JSON well, and every Kafka client can read it (the Node.js gateway can't read lz4 without extra add-ons)
    producer = Producer({"bootstrap.servers": args.brokers, "linger.ms": 5, "compression.type": "gzip"})
    sent = {"transaction": 0, "chargeback": 0}
    start = time.perf_counter()
    for key, ev in stream:
        while True:
            try:
                producer.produce(TOPIC, key=key, value=json.dumps(ev))
                break
            except BufferError:                       # local queue full: let Kafka catch up
                producer.poll(0.5)
        producer.poll(0)
        sent[ev["type"]] += 1
        if args.rate and ev["type"] == "transaction":
            target = start + sent["transaction"] / args.rate
            delay = target - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
        if sent["transaction"] % 10000 == 0 and ev["type"] == "transaction":
            rate = sent["transaction"] / (time.perf_counter() - start)
            print(f"sent {sent['transaction']:,} payments, {sent['chargeback']:,} chargebacks ({rate:,.0f}/s)",
                  file=sys.stderr)
    producer.flush(30)
    print(f"Done: {sent['transaction']:,} payments and {sent['chargeback']:,} chargebacks sent to '{TOPIC}'",
          file=sys.stderr)


if __name__ == "__main__":
    main()
