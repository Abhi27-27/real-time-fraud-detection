"""Fraud model service: turns transaction features into a BLOCK/ALLOW decision in a few milliseconds.

Decision path:  POST /score/transaction  (fast, no reasons by default)
Reasons:        POST /explain            (slower; called in the background for blocked transactions)

Run locally:   uvicorn app.main:app --reload --port 8000
Docs (try it): http://localhost:8000/docs
"""
import time
from contextlib import asynccontextmanager

from typing import Literal

from fastapi import FastAPI, HTTPException, Query

from .config import ARTIFACTS_DIR, TOP_REASONS
from .schemas import BatchRequest, BatchResponse, ExplainResponse, ScoreResponse, TransactionRequest
from .scorer import FraudScorer

state: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    state["scorer"] = FraudScorer(ARTIFACTS_DIR, TOP_REASONS)     # load the model once, at startup
    yield
    state.clear()


app = FastAPI(title="Fraud model service", version="1.0", lifespan=lifespan)


def scorer() -> FraudScorer:
    if "scorer" not in state:
        raise HTTPException(status_code=503, detail="Model not loaded")
    return state["scorer"]


@app.get("/health")
def health():
    s = scorer()
    return {"status": "ok", "model_version": s.version, "n_features": len(s.features), "threshold": s.threshold}


@app.post("/score/transaction", response_model=ScoreResponse)
def score_transaction(req: TransactionRequest,
                      explain: Literal["blocked", "always", "never"] = Query(
                          "never", description="Reasons are slow (~0.5 s); by default get them later from /explain")):
    s = scorer()
    start = time.perf_counter()
    result = s.score([req.features], explain)[0]
    return ScoreResponse(transaction_id=req.transaction_id, model_version=s.version,
                         latency_ms=round((time.perf_counter() - start) * 1000, 2), **result)


@app.post("/score/batch", response_model=BatchResponse)
def score_batch(req: BatchRequest,
                explain: Literal["blocked", "always", "never"] = Query("never")):
    s = scorer()
    start = time.perf_counter()
    results = s.score([t.features for t in req.transactions], explain)
    elapsed = round((time.perf_counter() - start) * 1000, 2)
    return BatchResponse(
        latency_ms=elapsed,
        results=[ScoreResponse(transaction_id=t.transaction_id, model_version=s.version,
                               latency_ms=round(elapsed / len(results), 3), **r)
                 for t, r in zip(req.transactions, results)],
    )


@app.post("/explain", response_model=ExplainResponse)
def explain_transaction(req: TransactionRequest):
    """Top reasons for one transaction. Slower than scoring (exact SHAP on large trees), so the gateway
    calls it in the background after a BLOCK decision, not inside the payment's response time."""
    s = scorer()
    start = time.perf_counter()
    result = s.score([req.features], explain="always")[0]
    return ExplainResponse(transaction_id=req.transaction_id, fraud_score=result["fraud_score"],
                           decision=result["decision"], reasons=result["reasons"], model_version=s.version,
                           latency_ms=round((time.perf_counter() - start) * 1000, 2))
