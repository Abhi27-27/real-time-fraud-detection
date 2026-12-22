"""Loads the trained model once and scores transactions exactly like the notebook does.

Speed notes (measured on a model the size of the real one):
- The input is built as a plain NumPy array, not a pandas table: about 0.1 ms instead of about 40 ms.
- Category text (e.g. "gmail.com") is turned into the same number codes LightGBM learned in training.
- One request = one thread (num_threads=1). Splitting a single transaction across many CPU cores
  costs more than it saves; run several server workers for parallelism instead.
"""
import hashlib
import json
from pathlib import Path

import lightgbm as lgb
import numpy as np

from .reasons import is_anonymous_v, label


class FraudScorer:
    def __init__(self, artifacts_dir: Path, top_reasons: int = 3):
        model_path = Path(artifacts_dir) / "fraud_model.txt"
        meta_path = Path(artifacts_dir) / "fraud_meta.json"
        if not model_path.exists() or not meta_path.exists():
            raise FileNotFoundError(
                f"Model files not found in {artifacts_dir}. Run the notebook up to Step 10 (Save), "
                "or set ARTIFACTS_DIR to the folder that holds fraud_model.txt and fraud_meta.json."
            )
        self.booster = lgb.Booster(model_file=str(model_path))
        self.meta = json.loads(meta_path.read_text())
        self.features: list[str] = self.meta["features"]
        self.categories: dict[str, list[str]] = self.meta["categorical"]
        self.threshold: float = float(self.meta["threshold"])
        self.top_reasons = top_reasons
        self.version = hashlib.sha256(model_path.read_bytes()).hexdigest()[:12]

        if self.booster.feature_name() != self.features:
            raise ValueError("Feature list in fraud_meta.json does not match the saved model.")
        # The category lists LightGBM stored inside the model file must match ours, or codes would be wrong.
        stored = getattr(self.booster, "pandas_categorical", None)
        cat_cols = [f for f in self.features if f in self.categories]
        if stored is not None and [list(map(str, c)) for c in stored] != [self.categories[f] for f in cat_cols]:
            raise ValueError("Category lists in fraud_meta.json do not match the saved model.")

        self._col = {f: j for j, f in enumerate(self.features)}
        self._codes = {f: {v: i for i, v in enumerate(self.categories[f])} for f in cat_cols}
        self._explainable = np.array([not is_anonymous_v(f) for f in self.features])

    # ---- building the input -------------------------------------------------------
    def _array(self, rows: list[dict]) -> tuple[np.ndarray, list[int]]:
        """One row per transaction, columns in the model's exact order. Missing or unseen values -> NaN."""
        X = np.full((len(rows), len(self.features)), np.nan)
        missing = []
        for i, r in enumerate(rows):
            missing.append(sum(1 for f in self.features if f not in r))
            for f, v in r.items():
                j = self._col.get(f)
                if j is None or v is None:
                    continue                                   # unknown feature name, or a missing value
                if f in self._codes:
                    code = self._codes[f].get(str(v))
                    X[i, j] = np.nan if code is None else code  # unseen category -> missing
                else:
                    try:
                        X[i, j] = float(v)
                    except (TypeError, ValueError):
                        pass                                   # not a number -> missing
        return X, missing

    def _value(self, row: dict, f: str):
        v = row.get(f)
        if v is None:
            return None
        if f in self._codes:
            return str(v) if str(v) in self._codes[f] else None
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    # ---- scoring ------------------------------------------------------------------
    def score(self, rows: list[dict], explain: str = "blocked") -> list[dict]:
        """explain = "blocked" (reasons only for BLOCK decisions, fastest), "always" or "never"."""
        X, missing = self._array(rows)
        threads = 1 if len(rows) == 1 else 0          # 0 = LightGBM default (all cores) for batches
        probs = self.booster.predict(X, num_threads=threads)
        if explain == "always":
            need = np.arange(len(rows))
        elif explain == "never":
            need = np.array([], dtype=int)
        else:
            need = np.flatnonzero(probs >= self.threshold)
        contribs = {}
        if len(need):
            # per-feature push towards fraud (log-odds); the last column is the base value
            c = self.booster.predict(X[need], pred_contrib=True, num_threads=1 if len(need) == 1 else 0)
            contribs = {int(i): c[k, :-1] for k, i in enumerate(need)}

        results = []
        for i, p in enumerate(probs):
            reasons = []
            if i in contribs:
                push = np.where(self._explainable, contribs[i], -np.inf)
                order = np.argsort(-push)[: self.top_reasons]
                for j in order:
                    if push[j] <= 0:
                        break
                    f = self.features[j]
                    reasons.append({"feature": f, "description": label(f),
                                    "value": self._value(rows[i], f), "impact": round(float(push[j]), 4)})
            results.append({
                "fraud_score": float(p),
                "decision": "BLOCK" if p >= self.threshold else "ALLOW",
                "threshold": self.threshold,
                "reasons": reasons,
                "missing_features": missing[i],
            })
        return results
