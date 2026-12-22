"""Run with:  pytest -q        (from the model-service folder)

Uses the real sample transactions exported by the last cell of training/train_model.ipynb and checks the API
gives exactly the same fraud scores as the notebook did.
"""
import json
import time

import numpy as np
import pytest
from fastapi.testclient import TestClient

from app.config import ARTIFACTS_DIR
from app.main import app

SAMPLES_PATH = ARTIFACTS_DIR / "sample_requests.json"


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:          # "with" runs startup, so the model is loaded
        yield c


@pytest.fixture(scope="module")
def samples():
    if not SAMPLES_PATH.exists():
        pytest.skip("Run the last cell of training/train_model.ipynb first to create sample_requests.json")
    return json.loads(SAMPLES_PATH.read_text())


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_scores_match_notebook(client, samples):
    for s in samples:
        r = client.post("/score/transaction", json={"transaction_id": s["transaction_id"], "features": s["features"]})
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["fraud_score"] == pytest.approx(s["expected_score"], abs=1e-6)
        assert body["decision"] == ("BLOCK" if body["fraud_score"] >= body["threshold"] else "ALLOW")
        assert body["missing_features"] == 0
        assert body["transaction_id"] == s["transaction_id"]


def test_no_reasons_by_default(client, samples):
    body = client.post("/score/transaction", json={"features": samples[0]["features"]}).json()
    assert body["reasons"] == []                  # the fast decision path skips the slow explanation


def test_explain_blocked_only_option(client, samples):
    for s in samples:
        body = client.post("/score/transaction?explain=blocked", json={"features": s["features"]}).json()
        if body["decision"] == "ALLOW":
            assert body["reasons"] == []
        else:
            assert len(body["reasons"]) > 0


def test_explain_endpoint(client, samples):
    s = samples[0]
    r = client.post("/explain", json={"transaction_id": s["transaction_id"], "features": s["features"]})
    assert r.status_code == 200
    body = r.json()
    assert body["fraud_score"] == pytest.approx(s["expected_score"], abs=1e-6)
    assert 1 <= len(body["reasons"]) <= 3


def test_reasons_are_readable(client, samples):
    body = client.post("/explain", json={"features": samples[0]["features"]}).json()
    assert 1 <= len(body["reasons"]) <= 3
    for reason in body["reasons"]:
        assert reason["impact"] > 0
        assert not (reason["feature"].startswith("V") and reason["feature"][1:].isdigit())
        assert reason["description"]


def test_missing_features_still_score(client, samples):
    feats = dict(samples[0]["features"])
    for k in list(feats)[:5]:
        del feats[k]
    body = client.post("/score/transaction", json={"features": feats}).json()
    assert body["missing_features"] == 5
    assert 0.0 <= body["fraud_score"] <= 1.0


def test_unseen_category_is_handled(client, samples):
    feats = dict(samples[0]["features"])
    feats["P_emaildomain"] = "never-seen-before.example"
    r = client.post("/score/transaction", json={"features": feats})
    assert r.status_code == 200


def test_bad_request_is_rejected(client):
    assert client.post("/score/transaction", json={"features": "not a dict"}).status_code == 422
    assert client.post("/score/transaction", json={}).status_code == 422
    assert client.post("/score/transaction?explain=sometimes", json={"features": {}}).status_code == 422


def test_batch_matches_single(client, samples):
    batch = {"transactions": [{"transaction_id": s["transaction_id"], "features": s["features"]} for s in samples]}
    body = client.post("/score/batch", json=batch).json()
    got = [r["fraud_score"] for r in body["results"]]
    assert got == pytest.approx([s["expected_score"] for s in samples], abs=1e-6)


def _latency(client, path, samples, n):
    times = []
    for i in range(n):
        s = samples[i % len(samples)]
        t0 = time.perf_counter()
        client.post(path, json={"features": s["features"]})
        times.append((time.perf_counter() - t0) * 1000)
    return np.percentile(times, 50), np.percentile(times, 95)


def test_latency_report(client, samples):
    """Not a pass/fail check: prints p50/p95 latency for your README."""
    p50, p95 = _latency(client, "/score/transaction", samples, 500)
    print(f"\nDecision (/score/transaction), 500 calls: p50={p50:.1f} ms, p95={p95:.1f} ms")
    p50, p95 = _latency(client, "/explain", samples, 20)
    print(f"Reasons  (/explain),             20 calls: p50={p50:.1f} ms, p95={p95:.1f} ms")
