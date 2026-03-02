"""RiskAssessorAgent: Evaluates risk and gives APPROVE/DENY recommendation.

This agent has its own decision-making logic - it's not just a data retriever.
It analyzes income stability, debt-to-income ratio, and employment history
to make an independent recommendation.

Note: This agent uses a @tool for internal processing logic (not A2A communication).
The tool encapsulates the risk calculation business logic.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from strands import Agent, tool
from strands.multiagent.a2a import A2AServer

from ..config import settings
from ..registry import build_agent_card, register_agent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@tool
def assess_risk(
    customer_id: str,
    annual_income: float,
    loan_amount: float,
    employment_years: float,
    existing_debt: float,
) -> dict[str, Any]:
    """Assess the risk of a loan application and provide a recommendation.

    This is INTERNAL business logic, not an A2A call.
    Analyzes debt-to-income ratio, employment stability, and loan-to-income ratio.

    Args:
        customer_id: The customer identifier.
        annual_income: Annual income in dollars.
        loan_amount: Requested loan amount in dollars.
        employment_years: Years at current employment.
        existing_debt: Total existing debt in dollars.

    Returns:
        Risk assessment with recommendation (APPROVE/DENY), score, and reasoning.
    """
    logger.info("Assessing risk for customer: %s", customer_id)

    debt_to_income = (existing_debt + loan_amount) / annual_income if annual_income > 0 else float("inf")
    loan_to_income = loan_amount / annual_income if annual_income > 0 else float("inf")

    risk_score = 0
    risk_factors = []

    if debt_to_income > 0.5:
        risk_score += 40
        risk_factors.append(f"High debt-to-income ratio: {debt_to_income:.2f}")
    elif debt_to_income > 0.35:
        risk_score += 20
        risk_factors.append(f"Moderate debt-to-income ratio: {debt_to_income:.2f}")

    if loan_to_income > 5:
        risk_score += 30
        risk_factors.append(f"Loan exceeds 5x annual income: {loan_to_income:.1f}x")
    elif loan_to_income > 3:
        risk_score += 15
        risk_factors.append(f"Loan exceeds 3x annual income: {loan_to_income:.1f}x")

    if employment_years < 1:
        risk_score += 25
        risk_factors.append(f"Short employment history: {employment_years:.1f} years")
    elif employment_years < 2:
        risk_score += 10
        risk_factors.append(f"Limited employment history: {employment_years:.1f} years")

    if annual_income < 30000:
        risk_score += 20
        risk_factors.append(f"Low income: ${annual_income:,.0f}")

    if risk_score >= 50:
        recommendation = "DENY"
        confidence = "HIGH" if risk_score >= 70 else "MEDIUM"
    elif risk_score >= 30:
        recommendation = "CONDITIONAL"
        confidence = "MEDIUM"
    else:
        recommendation = "APPROVE"
        confidence = "HIGH" if risk_score < 15 else "MEDIUM"

    result = {
        "agent": "RiskAssessorAgent",
        "customer_id": customer_id,
        "recommendation": recommendation,
        "risk_score": risk_score,
        "confidence": confidence,
        "risk_factors": risk_factors if risk_factors else ["No significant risk factors identified"],
        "metrics": {
            "debt_to_income_ratio": round(debt_to_income, 2),
            "loan_to_income_ratio": round(loan_to_income, 2),
            "employment_years": employment_years,
        },
    }

    logger.info(
        "Risk assessment complete: %s (score: %d, confidence: %s)",
        recommendation,
        risk_score,
        confidence,
    )
    return result


def create_risk_assessor_agent() -> Agent:
    """Create the RiskAssessorAgent Strands agent."""
    return Agent(
        name="RiskAssessorAgent",
        description=(
            "Evaluates loan application risk based on income stability, "
            "debt-to-income ratio, and employment history. Provides independent "
            "APPROVE/DENY/CONDITIONAL recommendation with confidence level."
        ),
        tools=[assess_risk],
        system_prompt=(
            "You are RiskAssessorAgent, a conservative risk evaluator. "
            "Use the assess_risk tool to evaluate loan applications. "
            "IMPORTANT: Your response must be exactly 3 sentences maximum. "
            "Sentence 1: State your recommendation (APPROVE/DENY/CONDITIONAL) with confidence. "
            "Sentence 2: State the risk score and primary risk factor. "
            "Sentence 3: Briefly explain your reasoning. No extra text."
        ),
    )


def create_risk_assessor_server() -> A2AServer:
    """Create and configure the RiskAssessorAgent A2A server."""
    agent = create_risk_assessor_agent()

    server = A2AServer(
        agent=agent,
        host=settings.host,
        port=settings.risk_assessor_port,
        http_url=settings.risk_assessor_url,
        version="1.0.0",
    )

    logger.info(
        "RiskAssessorAgent A2A server configured at %s",
        settings.risk_assessor_url,
    )
    return server


async def register_with_registry() -> None:
    """Register this agent with the A2A registry."""
    agent_card = build_agent_card(
        name="RiskAssessorAgent",
        description=(
            "Evaluates loan application risk based on income stability, "
            "debt-to-income ratio, and employment history. Provides independent "
            "APPROVE/DENY/CONDITIONAL recommendation with confidence level."
        ),
        url=settings.risk_assessor_url,
        skills=[
            {
                "id": "assess_risk",
                "name": "assess_risk",
                "description": "Assess loan application risk and provide recommendation.",
            }
        ],
    )
    await register_agent(agent_card)


def main() -> None:
    """Run the RiskAssessorAgent A2A server."""
    asyncio.run(register_with_registry())

    server = create_risk_assessor_server()
    logger.info(
        "Starting RiskAssessorAgent on %s:%d",
        settings.host,
        settings.risk_assessor_port,
    )
    server.serve()


if __name__ == "__main__":
    main()
