"""Multi-agent services for loan processing.

3 A2A Agents:
- RiskAssessorAgent: Evaluates risk (port 9201)
- CreditCheckAgent: Checks credit (port 9203)
- LoanDecisionAgent: Orchestrates via 2 A2A calls (port 9202)

A2A Flow:
  LoanDecisionAgent ══A2A══► RiskAssessorAgent
                    ══A2A══► CreditCheckAgent
"""

from __future__ import annotations

__all__ = [
    "create_risk_assessor_server",
    "create_credit_check_server",
    "create_loan_decision_server",
]
