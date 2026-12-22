# Worklog

What was built, what was tried, and why each change was made, from the first model to the final streaming system.

**How to read the scores:** PR-AUC measures how clean the fraud alarms are. 1.0 is perfect; random guessing scores 0.03, because only 3.5% of payments are fraud. Every score below is on the validation set (the 10% of payments just before the test period). The test set was used once, at the end.

## At a glance

| Step | Change | PR-AUC | Kept? |
|---|---|---|---|
| 1 | First model, 61 features | 0.388 | Baseline |
| 2 | Added customer-behaviour and "how common" features (73 total) | 0.416 | Yes |
| 3 | Added the 339 anonymised V columns (412 total) | 0.412 | Decided after step 4 |
| 4 | **Fixed early stopping** | **0.688** | Yes |
| 5 | Added 6 more customer features | 0.686 | No, no gain |
| 6 | Added fraud history, labels known after 30 days | 0.738 | Replaced by step 7 |
| 7 | Same, labels known after 60 days | 0.717 | Yes |
| 8 | Tuned the model settings | 0.742 | Yes |
| 9 | Retrained on train + validation | **test 0.649** | Final model |

```mermaid
xychart-beta
    title "Validation PR-AUC by step"
    x-axis [1, 2, 3, 4, 5, 6, 7, 8]
    y-axis "PR-AUC" 0.3 --> 0.8
    line [0.388, 0.416, 0.412, 0.688, 0.686, 0.738, 0.717, 0.742]
```

## Ground rules kept throughout

- **Split by time, not at random:** oldest 70% of payments to train, next 10% to validate, newest 20% to test. A bank trains on the past and scores the future; a random split would leak future payments into training.
- **Features use only the past:** every customer feature counts only that customer's earlier payments. "How common" counts come from the training period only.
- **No accuracy:** 96.5% of payments are genuine, so a model that never flags fraud is 96.5% accurate. Scores used instead: PR-AUC, ROC-AUC and the share of fraud caught when only 1% of genuine payments are flagged.
- **A simple baseline:** every version is compared with logistic regression, to check that LightGBM is worth its complexity.
- **Threshold set by cost:** a missed fraud costs its amount, a false alarm is assumed to cost $10. The threshold with the lowest total cost on validation is used.
- **Every block is explained:** SHAP gives the top 3 reasons behind each blocked payment.
- **One change per run:** each run changes one setting and is logged in `training/artifacts/experiments.csv`.

## The model, step by step

### 1. First model
- **Tried:** LightGBM on 61 features: amount, time of day, card and address details, how often the card was used in the last hour and day, the anonymised C and D columns, email domains, device and match flags. The dataset has no customer ID, so a customer is identified by card number, billing region and account-opening date.
- **Result:** PR-AUC 0.388. Training stopped after only 2 trees.

### 2. Customer-behaviour and "how common" features
- **Tried:** how unusual the amount is for this customer, whether the email or device is new for them, and how common each card, region, email and device is.
- **Why:** fraudsters behave unlike the card's owner, and rare values are riskier.
- **Result:** 0.416, a small gain.

### 3. The V columns
- **Tried:** the 339 anonymised V columns from the dataset.
- **Result:** 0.412, no gain. More features not helping suggested the problem was in training, not in the features.

### 4. Fixing early stopping (largest gain)
- **Problem:** early stopping watched two scores, PR-AUC and log-loss. Giving extra weight to the rare fraud class makes log-loss worse from the very first trees, so training stopped almost at once.
- **Change:** stop on PR-AUC only.
- **Result:** with the same features, 0.416 became 0.659, and the V columns now helped (0.688), so they were kept.

### 5. More customer features
- **Tried:** the customer's usual hour, amount compared with their last payment, new product type, and event dates rebuilt from the D columns.
- **Result:** 0.686, no gain. Dropped, so the live gateway has fewer features to compute.

### 6 and 7. Fraud history
- **Tried:** for each payment, how many of the same customer's earlier payments were fraud, counting only fraud confirmed at least 30 days before. Result 0.738.
- **Change:** raised the delay to 60 days, a stricter assumption about how long a bank waits to learn a payment was fraud.
- **Result:** 0.717. Slightly lower, but kept as the more realistic setting.

### 8. Tuning
- **Tried:** Optuna search over LightGBM settings.
- **Result:** 0.742, with learning rate 0.069, 218 leaves and at least 304 samples per leaf. These values are fixed in the final notebook.

### 9. Final model
- **Change:** retrained on train + validation, then scored once on the test set.

| Test set | Step 1 | Final |
|---|---|---|
| PR-AUC | 0.342 | 0.649 |
| ROC-AUC | 0.845 | 0.930 |
| Fraud caught at 1% false alarms | 31% | 57% |
| False alarms per 1,000 genuine payments* | 173 | 13.5 |
| Fraud loss avoided* | 33% | 51% |

\* At the threshold chosen by cost: a missed fraud costs its amount, a false alarm $10. A logistic regression baseline scores a test PR-AUC of 0.241.

## Building the live system

The trained model was then put into a streaming system that scores payments as they arrive.

| Part | What it does |
|---|---|
| Model service (Python, FastAPI) | Loads the saved model. `/score/transaction` returns a fraud score and BLOCK or ALLOW; `/score/batch` scores up to 1,000 payments; `/explain` returns the top 3 reasons. |
| Gateway (Node.js, TypeScript) | Reads each payment from Kafka, loads that customer's history from Redis, computes the 23 features that depend on history or reference tables (the other model inputs arrive with the payment), asks the model service, stores the decision in Postgres, then updates Redis. |
| Simulator (Python) | Replays the dataset's payments onto Kafka in time order, and sends each confirmed fraud 60 days after the payment. |
| Kafka (Redpanda), Redis, Postgres | Payment stream; per-customer history; stored decisions and fraud labels. |
| Docker Compose | Starts all six services with one command. |

**Design choices and why:**

- **Ordering:** Kafka messages are keyed by card, so one customer's payments always arrive in order. The live features depend on that order.
- **Duplicates:** Kafka can deliver a message twice after a crash. Each customer's state records the last payment it includes, so a repeat is skipped instead of counted twice.
- **Late fraud labels:** when a chargeback arrives, the gateway stores the label and adds it to that customer's fraud history, exactly as the model was trained.
- **Fast path first:** the first API took about 70 ms per payment, mostly building a pandas table for each request. Building a NumPy array instead, and scoring each request on one thread, brought it to 3.6 ms (p50).
- **Failures:** a malformed message goes to a dead-letter topic (`payments.dlq`) instead of blocking its partition. If the model service, Redis or Postgres is down, the gateway retries with growing waits (0.25 s up to 10 s), so no payment is skipped.
- **Reasons off the fast path:** SHAP reasons take about 440 ms, so the gateway asks for them in the background, only for blocked payments. If that queue falls behind, it skips jobs rather than slow down decisions.

**Tests:**

- The model service's tests check that the API gives exactly the notebook's scores on real sample payments.
- A parity test checks that the gateway's 23 live features match the notebook's on the same payments.
- Gateway unit tests cover message handling and matching Python's number handling.
- `npm run report` measures decisions, block rate, timing and, for payments old enough to have their labels, fraud caught.

## End-to-end run

300,000 payments on one laptop: about 700 payments per second, 5.4 ms per decision (p50), 3.4% blocked.

The run reported 100% precision and recall. The replayed payments come from the period the final model was trained on, so it was recalling them, not predicting. Model quality is reported from the test set only.
