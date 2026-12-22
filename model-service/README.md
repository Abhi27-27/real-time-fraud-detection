# Model service: fraud scoring API

A small **FastAPI** service. Send it one transaction's features; it answers with the fraud score,
the BLOCK/ALLOW decision and the top 3 reasons. It loads the files saved by the notebook
(`../training/artifacts`), so it scores **exactly** like the notebook (the tests prove it).

## Run it (Windows, from this folder)

```
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

Open **http://localhost:8000/docs**: an interactive page where you can try every endpoint in the browser.

In a second terminal (same folder), send the 20 real sample transactions:

```
python scripts/try_api.py
```

Run the tests:

```
pytest -q -s
```

## Endpoints

| Method | Path | What it does |
|---|---|---|
| GET | `/health` | Is the model loaded? Shows model version, feature count, threshold |
| POST | `/score/transaction` | Score one transaction: score + BLOCK/ALLOW in a few milliseconds |
| POST | `/score/batch` | Score up to 1,000 transactions in one call |
| POST | `/explain` | Top 3 reasons for one transaction (slower) |

**Why reasons are a separate call:** a payment needs its yes/no within its response-time budget, but the
reasons are for the fraud analyst, support agent or customer notification, which can arrive a moment later.
Exact SHAP reasons on this model's deep trees take roughly half a second, while the decision takes a few
milliseconds. So the gateway scores first and calls `/explain` in the background only for BLOCK decisions
(about 2% of traffic). `?explain=blocked` or `?explain=always` on the score endpoints is still available for testing.

Measured on a Lenovo LOQ laptop (`pytest -q -s`, real model: 2,355 trees, 415 features):

| Call | p50 | p95 |
|---|---|---|
| `/score/transaction` (decision) | 3.6 ms | 4.6 ms |
| `/explain` (reasons) | 437 ms | 443 ms |

Building the input as a NumPy array instead of a pandas table, and scoring each request on one thread,
cut decision latency from about 70 ms to under 5 ms.

### Example

`POST /score/transaction`. The request's `features` hold every feature the model uses; anything missing is treated as unknown:

```json
{"transaction_id": "3577540", "features": {"TransactionAmt": 147.55, "txn_last_1h": 3, "P_emaildomain": "gmail.com", "...": "..."}}
```

Response (fast; no reasons):

```json
{"transaction_id": "3577540", "fraud_score": 0.892, "decision": "BLOCK", "threshold": 0.0252,
 "reasons": [], "missing_features": 0, "model_version": "3f9a1c2b7d10", "latency_ms": 0.6}
```

`POST /explain` with the same body, called afterwards for BLOCK decisions:

```json
{"transaction_id": "3577540", "fraud_score": 0.892, "decision": "BLOCK",
 "reasons": [
   {"feature": "C11", "description": "Linked-account count C11 (anonymised)", "value": 6.0, "impact": 1.809},
   {"feature": "TransactionAmt", "description": "Transaction amount", "value": 147.552, "impact": 0.998}],
 "model_version": "3f9a1c2b7d10", "latency_ms": 450.2}
```

## How it works

| File | Role |
|---|---|
| `app/main.py` | The HTTP endpoints (like Express routes) |
| `app/scorer.py` | Loads the model once at startup; builds the input as a NumPy array in the exact column order and category codes used in training (about 0.1 ms, versus about 40 ms with a pandas table); scores with one thread per request; computes reasons |
| `app/reasons.py` | Plain-English names for features. V1–V339 help the score but are never shown as reasons |
| `app/schemas.py` | Request/response shapes; FastAPI rejects bad requests with HTTP 422 |
| `tests/test_api.py` | Proves API scores = notebook scores, plus edge cases and a latency report |

Reasons come from LightGBM's built-in contributions (`pred_contrib=True`), which are SHAP values,
without needing the `shap` library at serving time.

## Run with Docker (later, for the full platform)

```
docker build -t fraud-model-service .
docker run -p 8000:8000 -v "%cd%\..\training\artifacts:/artifacts" fraud-model-service
```
