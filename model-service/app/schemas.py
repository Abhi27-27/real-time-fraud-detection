"""Request and response shapes. FastAPI validates every request against these."""
from typing import Optional, Union

from pydantic import BaseModel, Field

FeatureValue = Union[float, int, str, None]


class TransactionRequest(BaseModel):
    transaction_id: Optional[str] = Field(None, description="Your ID for this transaction, echoed back")
    features: dict[str, FeatureValue] = Field(..., description="Feature name -> value, as computed by the gateway")


class BatchRequest(BaseModel):
    transactions: list[TransactionRequest] = Field(..., min_length=1, max_length=1000)


class Reason(BaseModel):
    feature: str
    description: str
    value: FeatureValue
    impact: float = Field(..., description="How much this feature pushed the score towards fraud (log-odds)")


class ScoreResponse(BaseModel):
    transaction_id: Optional[str]
    fraud_score: float
    decision: str
    threshold: float
    reasons: list[Reason]
    missing_features: int = Field(..., description="Features the model expected but the request did not send")
    model_version: str
    latency_ms: float


class BatchResponse(BaseModel):
    results: list[ScoreResponse]
    latency_ms: float


class ExplainResponse(BaseModel):
    transaction_id: Optional[str]
    fraud_score: float
    decision: str
    reasons: list[Reason]
    model_version: str
    latency_ms: float
