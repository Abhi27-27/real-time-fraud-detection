# Gateway (Node.js + TypeScript)

The gateway connects Kafka, Redis, the model service and Postgres. For every payment on Kafka it:

1. builds the customer fingerprint (`card_id`) and loads that customer's memory from **Redis**
2. computes the 23 live features exactly like the notebook (velocity, behaviour, frequency, fraud history)
3. asks the **model service**: BLOCK or ALLOW
4. stores the decision in **Postgres**, then saves the updated memory to Redis
5. for a BLOCK, asks `/explain` "why?" in the background and stores the reasons

When a **chargeback** arrives (fraud confirmed 60 days later), it finds the customer in Postgres,
stores the label and adds 1 to that customer's known frauds.

```
Kafka "payments" ──> gateway ──> model service (FastAPI)
                       │  └──> Redis     card:<card_id> = the customer's memory
                       └─────> Postgres  decisions, labels
```

## Files

| File | What it does |
|---|---|
| `src/features.ts` | the live features; pure code, no network (the most important file) |
| `src/pyformat.ts` | copies tiny Python/pandas behaviours so the numbers match exactly |
| `src/handler.ts` | what happens to one Kafka message |
| `src/index.ts` | connects Kafka, Redis, Postgres and the model service, prints live stats |
| `src/stores.ts` | Redis and Postgres code (plus in-memory versions for tests) |
| `src/modelClient.ts` | calls the model service, separates "try again" errors from "bad request" errors |
| `src/explainQueue.ts` | background "why?" jobs; skips them if it falls behind |
| `scripts/parity.ts` | proves the features match the notebook |
| `scripts/report.ts` | model quality from Postgres, using the delayed labels |
| `scripts/reset.ts` | empties Kafka, Redis and Postgres for a fresh run |
| `test/` | unit tests (`npm test`) |

## 1. Install (once)

From the project root:

```
cd gateway
npm install
npm test
```

All 9 tests should pass.

> If PowerShell says *"npm.ps1 cannot be loaded because running scripts is disabled"*, run this once:
> `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` (answer Y), then try again.

## 2. Parity check: are the features the same as in the notebook? (once, ~2 minutes)

```
cd ..\parity
py -3.13 make_parity_data.py
cd ..\gateway
npm run parity
```

You want `PASS: every live feature matches the notebook.` The table shows each feature's largest difference;
`amt_log` may show about 1e-16 (the last digit of a double), which is fine.
The two data files (~200 MB) can be deleted afterwards.

## 3. Run locally for development (three terminals)

The main README runs everything in Docker. To run the gateway and model service directly instead, Docker must still be running (`docker compose ps` shows redpanda, console, redis, postgres).

**Terminal 1: model service**
```
cd model-service
py -3.13 -m uvicorn app.main:app --port 8000
```

**Terminal 2: gateway**
```
cd gateway
npm start
```
It starts with any payments already on Kafka. Every 5 seconds it prints a line like this (your numbers will differ):
```
8,450 scored (290/s) | BLOCK 4.10% | gateway p50 6.1 ms p95 11.3 ms p99 18.0 ms | Kafka->decision p50 ... | chargebacks 0 | replays skipped 0 | explain queue 200 (done 120, skipped 140)
```

**Terminal 3: more payments**
```
cd simulator
py -3.13 send_transactions.py --limit 300000
```
300,000 payments cover about 90 simulated days, so chargebacks start arriving (from day 60). At a few hundred
payments per second the gateway needs roughly 15-30 minutes for all of them; you can stop and restart it any time.
If payments are sent a second time, the gateway recognises them and counts them under **replays skipped**.

The simulator sends faster than the gateway can score, so payments wait on Kafka and the gateway catches up.
Watch the backlog: Redpanda Console (http://localhost:8080) → Consumer Groups → `fraud-gateway` → **Lag**.

## 4. Look at the results

```
npm run report
```
Shows decisions, block rate, decision time (p50/p95/p99) and, for payments old enough to have all their labels,
how much fraud was caught and how many false alarms.

Peek inside the stores (from the `fraud-risk-platform` folder):
```
docker compose exec postgres psql -U fraud -d fraud -c "SELECT decision, count(*) FROM decisions GROUP BY decision"
docker compose exec postgres psql -U fraud -d fraud -c "SELECT transaction_id, fraud_score, reasons FROM decisions WHERE reasons IS NOT NULL LIMIT 3"
docker compose exec redis redis-cli dbsize
```
To see one customer's memory, take a `card_id` from Postgres and run
`docker compose exec redis redis-cli get "card:<card_id>"`.

## Stop / start again

- Stop the gateway or the model service: **Ctrl + C**.
- Start the gateway again later: it carries on where it stopped (Kafka remembers its position).
- Fresh start: stop the gateway, then `npm run reset`, then start it and run the simulator again.

## Faster scoring (optional)

The model service runs one Python worker by default. For more speed, start it with
`py -3.13 -m uvicorn app.main:app --port 8000 --workers 4`, then compare the `/s` number in the gateway.

## Problems

| Message | Fix |
|---|---|
| `Waiting for the model service` | Start Terminal 1 (model service) |
| `Postgres not ready` | Start Docker Desktop, then `docker compose up -d` |
| `password authentication failed` | `.env` changed after Postgres was created: `docker compose down -v`, then `docker compose up -d` (this deletes the data) |
| `features the gateway cannot produce` / `more customer` | The model was trained with features the gateway doesn't compute; check the notebook switches |
| `Model service has N features but fraud_meta.json lists M` | The model service and the gateway read different notebook runs |

## Design choices

- **Partitioning means no locks.** Payments are keyed by `card1`, so one customer's events always land on the
  same partition and are processed one at a time, in order. Different partitions run in parallel.
- **At-least-once delivery, made safe (idempotency).** Kafka can deliver a message twice after a crash.
  Each customer's memory records the last payment it includes, and it's saved *after* the decision. A repeated
  payment is skipped, and Postgres ignores a second insert (`ON CONFLICT DO NOTHING`).
- **No training/serving skew.** The same features are computed in two languages (pandas vs TypeScript); the parity
  test compares every value on the full stream. pandas details matter: running totals use Kahan summation,
  floats print as `315.0`, rounding is half-to-even, missing values are `NA`.
- **Delayed labels.** Fraud is known only when a chargeback arrives, 60 days later. The fraud-history feature uses
  only chargebacks already received, and the report judges only payments whose labels are complete.
- **Fast path vs slow path.** Decisions take a few ms. Explanations (~0.5 s) run in the background with a
  bounded queue; if it's full they're skipped, not allowed to slow down payments (*backpressure*).
- **Dead-letter topic.** A broken message goes to `payments.dlq` with the reason, instead of blocking the partition.
- **Retries with backoff.** If the model service, Redis or Postgres is down, the gateway waits (0.25 s, 0.5 s, 1 s …
  up to 10 s) and continues when they're back. No payment is skipped.
