from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field


class LoanEvent(BaseModel):
    stage: str
    customer_id: str
    loan_summary: str
    payload: dict[str, Any] = Field(default_factory=dict)
    context: list[str] = Field(default_factory=list)
    pending_requests: list[str] = Field(default_factory=list)
    correlation_id: str
    timestamp: str
    remarks: str | None = None

    @classmethod
    def new(
        cls,
        *,
        customer_id: str,
        loan_summary: str,
        payload: dict[str, Any] | None = None,
        pending_requests: list[str] | None = None,
        correlation_prefix: str = "loan",
    ) -> "LoanEvent":
        now = datetime.now(timezone.utc).isoformat()
        return cls(
            stage="info_needed",
            customer_id=customer_id,
            loan_summary=loan_summary,
            payload=payload or {},
            context=[],
            pending_requests=pending_requests or [],
            correlation_id=f"{correlation_prefix}-{customer_id}-{int(datetime.now().timestamp())}",
            timestamp=now,
            remarks=None,
        )

    def to_dict(self) -> dict[str, Any]:
        return self.model_dump()

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "LoanEvent":
        return cls(**data)
