# Real-Time Fraud Risk Platform

I built a system that scores card payments as they stream in, decides to block or allow each one in about 5 ms, and explains every block with its top 3 reasons. It combines a LightGBM model with a streaming pipeline built on Kafka, Redis and PostgreSQL.

I used the [IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) dataset: 590,540 card payments, of which about 3.5% are fraud.

How the model improved, step by step, is in [docs/WORKLOG.md](docs/WORKLOG.md).

---

## Results at a glance

| | Result |
|---|---|
| **Fraud detection** | Test PR-AUC **0.649** (random guess: 0.034), up from **0.342** in my first model; ROC-AUC **0.930** |
| **Fraud caught** | **57%** of fraud caught when only 1% of genuine payments are flagged |
| **Money saved** | A cost-based threshold avoids **51%** of fraud loss |
| **Decision speed** | **3.6 ms** p50 per decision, **19x faster** than my first API (about 70 ms) |
| **Full pipeline** | **300,000** payments replayed at about **700 per second**, 5.4 ms p50 and 9.8 ms p99 |
| **Explanations** | SHAP gives the top 3 reasons for every blocked payment, off the fast path |

Model quality is measured on the held-out test set only. The full tables are [below](#results).

---

## How it works

```mermaid
flowchart LR
    S[Simulator<br/>replays payments] --> K[(Kafka<br/>Redpanda)]
    K --> G[Gateway<br/>Node.js + TypeScript]
    G <--> R[(Redis<br/>customer state)]
    G --> M[Model service<br/>FastAPI + LightGBM]
    G --> P[(Postgres<br/>decisions, labels)]
```

| Step | What I do | Code |
|---|---|---|
| 1. Train | Build the features, split the data by time and train LightGBM, tuned with Optuna | `training/train_model.ipynb` |
| 2. Serve | Return a fraud score and BLOCK or ALLOW from a FastAPI service, with SHAP reasons as a separate call | `model-service/` |
| 3. Stream | Replay payments onto Kafka in time order, and send each confirmed fraud 60 days later | `simulator/` |
| 4. Decide | Read each payment from Kafka, compute 23 live features from Redis, get the decision and store it in PostgreSQL | `gateway/` |
| 5. Check | Prove the gateway's live features match the training notebook exactly | `parity/`, `gateway/scripts/parity.ts` |

### Three decisions that matter

- **I split the data by time, not at random.** The oldest 70% of payments train the model, the next 10% validate it and the newest 20% test it. A bank trains on the past and scores the future, and a random split would leak future payments into training.
- **I key Kafka messages by card.** One customer's payments always land in the same partition, so they arrive in order across the 6 partitions. The live features depend on that order.
- **I set the block threshold by cost.** A missed fraud costs its amount and a false alarm is assumed to cost $10, so the threshold is the one with the lowest total cost on validation, not a fixed 0.5.

---

## Results

### Model (test set: newest 20% of payments)

| | First model | Final model |
|---|---|---|
| PR-AUC | 0.342 | **0.649** |
| ROC-AUC | 0.845 | **0.930** |
| Fraud caught at 1% false alarms | 31% | **57%** |
| False alarms per 1,000 genuine payments | 173 | **13.5** |
| Fraud loss avoided | 33% | **51%** |

The last two rows use the cost-based threshold. A logistic regression baseline scores a test PR-AUC of 0.241.

The largest single gain came from fixing early stopping: it watched log-loss as well as PR-AUC, and the extra weight on the rare fraud class made log-loss worse from the first trees, so training stopped almost at once. Stopping on PR-AUC alone took validation PR-AUC from 0.416 to 0.659 with the same features.

### Serving

| Endpoint | p50 | p95 |
|---|---|---|
| Decision (`/score/transaction`) | 3.6 ms | 4.6 ms |
| Reasons (`/explain`, blocked payments only) | 437 ms | 443 ms |

My first API took about 70 ms per payment, mostly to build a pandas table for each request. Building a NumPy array instead, and scoring each request on one thread, brought it to 3.6 ms.

### Full pipeline (300,000 replayed payments, one laptop)

| | Result |
|---|---|
| Gateway decision time p50 / p95 / p99 | 5.4 / 7.8 / 9.8 ms |
| Payments scored per second | about 700 (1 gateway, 2 model workers) |
| Block rate | 3.4% |

### Reliability

- **Duplicates:** Kafka can deliver a message twice after a crash. Each customer's state records the last payment it includes, so a repeated message is skipped instead of counted twice.
- **Bad messages:** a malformed message goes to a dead-letter topic (`payments.dlq`) instead of blocking its partition.
- **Outages:** if the model service, Redis or PostgreSQL is down, the gateway retries with growing waits, from 0.25 s up to 10 s, so no payment is skipped.
- **Late fraud labels:** when a chargeback arrives, the gateway stores the label and adds it to that customer's fraud history, exactly as the model was trained.

---

## Project structure

```
real-time-fraud-detection/
│
├── training/
│   ├── train_model.ipynb         features, time split, training, tuning and SHAP
│   └── artifacts/                saved model, feature maps, metrics and experiment log
│
├── model-service/                FastAPI scoring API and its tests
├── gateway/                      Kafka consumer: live features, decisions, reports, tests
├── simulator/                    replays payments and late fraud labels onto Kafka
├── parity/                       builds the data for the parity test
├── infra/postgres/               database tables
├── docs/
│   └── WORKLOG.md                what I tried and what changed
│
├── docker-compose.yml            starts all six services
└── .env.example
```

---

## Quick start

You need Docker Desktop, and the Kaggle data (`train_transaction.csv` and `train_identity.csv`) in `training/data/ieee-cis/`.

```bash
git clone https://github.com/Abhi27-27/real-time-fraud-detection.git
cd real-time-fraud-detection
copy .env.example .env
docker compose up -d --build
```

| To... | Run |
|---|---|
| Replay 300,000 payments | `docker compose run --rm simulator --limit 300000` |
| See decisions, block rate and timing | `docker compose exec gateway npm run report` |
| Open the API docs | http://localhost:8000/docs |
| Open the Kafka console | http://localhost:8080 |
| Test the model service | `cd model-service` then `pytest -q` |
| Test the gateway | `cd gateway` then `npm test` |
| Check feature parity with the notebook | `cd gateway` then `npm run parity` |

---

## Limitations

- **The replay is not a fair score.** The replayed payments come from the period the final model was trained on, so fraud caught during the replay is recall, not prediction. Model quality is reported from the test set only.
- **Labels arrive after a fixed delay.** I assume a bank learns about fraud 60 days after the payment. Real delays vary.
- **The false-alarm cost is my assumption.** $10 per false alarm is not an operator's figure, and the threshold changes with it.
- **No customer ID.** The dataset has none, so I identify a customer by card number, billing region and account-opening date.
- **One machine.** The throughput figures are from one laptop with 1 gateway and 2 model workers, not a cluster.

---

## Stack

Python, LightGBM, Optuna, SHAP, FastAPI, Node.js, TypeScript, Kafka (Redpanda), Redis, PostgreSQL and Docker.

## Data

IEEE-CIS Fraud Detection, Vesta Corporation and the IEEE Computational Intelligence Society, Kaggle, 2019.
