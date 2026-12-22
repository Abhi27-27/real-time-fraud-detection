-- Runs once, the first time the Postgres container starts.

-- One row per scored transaction (written by the gateway in the next step).
CREATE TABLE IF NOT EXISTS decisions (
    transaction_id   BIGINT PRIMARY KEY,           -- primary key = a transaction is never stored twice
    card_id          TEXT NOT NULL,                -- customer fingerprint
    event_time_s     BIGINT NOT NULL,              -- TransactionDT (seconds)
    amount           NUMERIC(12, 3) NOT NULL,
    fraud_score      DOUBLE PRECISION NOT NULL,
    decision         TEXT NOT NULL CHECK (decision IN ('BLOCK', 'ALLOW')),
    threshold        DOUBLE PRECISION NOT NULL,
    model_version    TEXT NOT NULL,
    latency_ms       DOUBLE PRECISION,             -- end-to-end time inside the gateway
    reasons          JSONB,                        -- filled later by the /explain call, for BLOCKs only
    scored_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_decisions_card ON decisions (card_id);
CREATE INDEX IF NOT EXISTS idx_decisions_decision ON decisions (decision);

-- Confirmed fraud labels as they arrive (the delayed "chargeback" feed).
CREATE TABLE IF NOT EXISTS labels (
    transaction_id   BIGINT PRIMARY KEY,
    is_fraud         BOOLEAN NOT NULL,
    known_at_s       BIGINT NOT NULL               -- simulated time when the bank learned it
);
