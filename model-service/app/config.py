"""Settings, read from environment variables so the same code runs locally and in Docker."""
import os
from pathlib import Path

# Folder with fraud_model.txt and fraud_meta.json (written by Step 10 of the notebook)
ARTIFACTS_DIR = Path(os.environ.get("ARTIFACTS_DIR", Path(__file__).resolve().parents[2] / "training" / "artifacts"))
TOP_REASONS = int(os.environ.get("TOP_REASONS", "3"))
