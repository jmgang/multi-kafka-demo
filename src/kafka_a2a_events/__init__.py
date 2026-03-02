"""Kafka-enhanced A2A demo with fully dynamic discovery.

HTTP A2A Registry for discovery, Kafka for event-driven communication.
Agents discover their input/output topics at runtime based on skills.

3 Agents:
- RiskAssessorAgent: Subscribes to loan_application_submitted → publishes risk_assessment_completed
- CreditCheckAgent: Subscribes to loan_application_submitted → publishes credit_check_completed
- LoanDecisionAgent: Subscribes to BOTH risk + credit → publishes loan_decision_made

Key Kafka benefits demonstrated:
- FAN-OUT: loan_application_submitted goes to both Risk + Credit agents
- AGGREGATION: LoanDecision waits for both events before deciding
- LOOSE COUPLING: Agents don't know each other's addresses
- DURABILITY: Events persist in Kafka
"""

from .config import settings
from .events import (
    CreditCheckCompleted,
    LoanApplicationSubmitted,
    LoanDecisionMade,
    RiskAssessmentCompleted,
)

__all__ = [
    "settings",
    "LoanApplicationSubmitted",
    "RiskAssessmentCompleted",
    "CreditCheckCompleted",
    "LoanDecisionMade",
]
