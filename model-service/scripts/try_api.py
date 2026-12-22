"""Send the 20 sample transactions to the running API and print a readable summary.

Start the API first (uvicorn app.main:app --port 8000), then:  python scripts/try_api.py
"""
import json
import os
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.config import ARTIFACTS_DIR  # noqa: E402

URL = os.environ.get("API_URL", "http://localhost:8000")
samples = json.loads((ARTIFACTS_DIR / "sample_requests.json").read_text())

print(httpx.get(f"{URL}/health").json(), "\n")
print("Decision first (fast); reasons fetched afterwards only for BLOCKs, as the gateway will do.\n")
for s in samples:
    payload = {"transaction_id": s["transaction_id"], "features": s["features"]}
    b = httpx.post(f"{URL}/score/transaction", json=payload).json()
    truth = "FRAUD  " if s["label_isFraud"] else "genuine"
    line = (f"{s['transaction_id']:>9}  really {truth}  score={b['fraud_score']:.3f}  {b['decision']:5s}  "
            f"decision {b['latency_ms']:4.1f} ms")
    if b["decision"] == "BLOCK":
        e = httpx.post(f"{URL}/explain", json=payload, timeout=30).json()
        top = e["reasons"][0]["description"] if e["reasons"] else "-"
        line += f"  | reasons {e['latency_ms']:6.1f} ms: {top}"
    print(line)
