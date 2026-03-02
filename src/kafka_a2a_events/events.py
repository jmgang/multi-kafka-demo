"""Event schemas for Kafka A2A communication.

Events flow through Kafka topics:
1. LoanApplicationSubmitted → FAN-OUT to Risk + Credit
2. RiskAssessmentCompleted → LoanDecision
3. CreditCheckCompleted → LoanDecision
4. LoanDecisionMade → Client
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class BaseEvent(BaseModel):
    """Base class for all events."""

    event_id: str = Field(default_factory=lambda: datetime.now().isoformat())
    timestamp: datetime = Field(default_factory=datetime.now)
    correlation_id: str | None = None


class LoanApplicationSubmitted(BaseEvent):
    """Event: A new loan application has been submitted.
    
    FAN-OUT: Both RiskAssessor and CreditCheck subscribe to this.
    """

    event_type: str = "loan_application_submitted"
    customer_id: str
    loan_amount: float
    annual_income: float
    employment_years: float
    existing_debt: float
    credit_score: int = 700


class RiskAssessmentCompleted(BaseEvent):
    """Event: Risk assessment has been completed."""

    event_type: str = "risk_assessment_completed"
    customer_id: str
    loan_amount: float
    annual_income: float
    recommendation: str  # APPROVE, DENY, CONDITIONAL
    risk_score: int
    confidence: str
    risk_factors: list[str]


class CreditCheckCompleted(BaseEvent):
    """Event: Credit check has been completed."""

    event_type: str = "credit_check_completed"
    customer_id: str
    credit_score: int
    credit_rating: str  # EXCELLENT, GOOD, FAIR, POOR
    recommendation: str  # APPROVE, DENY
    confidence: str
    factors: list[str]


class LoanDecisionMade(BaseEvent):
    """Event: Final loan decision has been made.
    
    LoanDecisionAgent waits for BOTH RiskAssessment and CreditCheck
    before making the final decision.
    """

    event_type: str = "loan_decision_made"
    customer_id: str
    loan_amount: float
    final_decision: str  # APPROVED, DENIED, MANUAL_REVIEW
    reasoning: str
    risk_recommendation: str
    credit_recommendation: str
