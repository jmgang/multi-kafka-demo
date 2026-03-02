"""LoanDecisionAgent: Makes loan decisions via A2A calls.

This agent makes 2 A2A calls:
1. RiskAssessorAgent - for risk assessment
2. CreditCheckAgent - for credit evaluation

A2A Flow:
  LoanDecisionAgent ══A2A══► RiskAssessorAgent
                    ══A2A══► CreditCheckAgent
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any, AsyncIterator

from strands.agent.a2a_agent import A2AAgent
from strands.multiagent.a2a import A2AServer

from ..config import settings
from ..registry import build_agent_card, get_agent_by_skill, register_agent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

_risk_assessor_url: str | None = None
_credit_check_url: str | None = None


async def discover_collaborators() -> None:
    """Discover collaborating agents via A2A Registry."""
    global _risk_assessor_url, _credit_check_url

    logger.info("LoanDecisionAgent discovering collaborators via A2A Registry...")

    risk_agent = await get_agent_by_skill("assess_risk")
    if risk_agent:
        _risk_assessor_url = risk_agent.get("url")
        logger.info("Discovered RiskAssessorAgent at %s", _risk_assessor_url)
    else:
        logger.warning("RiskAssessorAgent not found, using fallback URL")
        _risk_assessor_url = settings.risk_assessor_url

    credit_agent = await get_agent_by_skill("check_credit")
    if credit_agent:
        _credit_check_url = credit_agent.get("url")
        logger.info("Discovered CreditCheckAgent at %s", _credit_check_url)
    else:
        logger.warning("CreditCheckAgent not found, using fallback URL")
        _credit_check_url = settings.credit_check_url


def extract_message_text(message: str | dict) -> str:
    """Extract text from A2A response message."""
    if isinstance(message, str):
        return message
    if isinstance(message, dict):
        content = message.get("content", [])
        if isinstance(content, list) and content:
            first_item = content[0]
            if isinstance(first_item, dict):
                return first_item.get("text", str(message))
        return str(message)
    return str(message)


def call_risk_assessor_a2a(
    customer_id: str,
    annual_income: float,
    loan_amount: float,
    employment_years: float,
    existing_debt: float,
) -> str:
    """A2A CALL #1: RiskAssessorAgent."""
    url = _risk_assessor_url or settings.risk_assessor_url
    logger.info(">>> A2A CALL #1: LoanDecision ──► RiskAssessor at %s", url)
    
    a2a_client = A2AAgent(endpoint=url, timeout=120)
    
    request = (
        f"Assess risk for customer_id: {customer_id}, "
        f"annual_income: {annual_income}, loan_amount: {loan_amount}, "
        f"employment_years: {employment_years}, existing_debt: {existing_debt}"
    )
    
    result = a2a_client(request)
    response_text = extract_message_text(result.message)
    logger.info("<<< A2A RESPONSE from RiskAssessorAgent")
    return response_text


def call_credit_check_a2a(
    customer_id: str,
    credit_score: int,
    loan_amount: float,
    annual_income: float,
) -> str:
    """A2A CALL #2: CreditCheckAgent."""
    url = _credit_check_url or settings.credit_check_url
    logger.info(">>> A2A CALL #2: LoanDecision ──► CreditCheck at %s", url)
    
    a2a_client = A2AAgent(endpoint=url, timeout=120)
    
    request = (
        f"Check credit for customer_id: {customer_id}, "
        f"credit_score: {credit_score}, loan_amount: {loan_amount}, "
        f"annual_income: {annual_income}"
    )
    
    result = a2a_client(request)
    response_text = extract_message_text(result.message)
    logger.info("<<< A2A RESPONSE from CreditCheckAgent")
    return response_text


class DummyToolRegistry:
    """Minimal tool registry for A2AServer compatibility."""
    
    def get_all_tools_config(self):
        return {}


def create_loan_decision_server() -> A2AServer:
    """Create the LoanDecisionAgent A2A server."""
    
    class LoanDecisionOrchestrator:
        """Makes loan decisions via 2 A2A calls."""
        
        def __init__(self):
            self.name = "LoanDecisionAgent"
            self.description = (
                "Makes loan decisions by calling RiskAssessorAgent and "
                "CreditCheckAgent via A2A protocol."
            )
            self.tool_registry = DummyToolRegistry()
        
        async def stream_async(self, content_blocks: list) -> AsyncIterator[dict[str, Any]]:
            """Stream async implementation for A2A compatibility."""
            prompt = ""
            for block in content_blocks:
                if hasattr(block, "text"):
                    prompt += block.text
                elif isinstance(block, dict) and "text" in block:
                    prompt += block["text"]
                elif isinstance(block, str):
                    prompt += block
            
            result = self(prompt)
            yield {"data": result}
        
        def _parse_request(self, request: str) -> dict[str, Any]:
            """Parse the incoming loan request."""
            params = {
                "customer_id": "UNKNOWN",
                "annual_income": 0.0,
                "loan_amount": 0.0,
                "employment_years": 0.0,
                "existing_debt": 0.0,
                "credit_score": 700,
            }
            
            customer_match = re.search(r"customer_id[:\s=]+([A-Za-z0-9_]+)", request)
            if customer_match:
                params["customer_id"] = customer_match.group(1)
            
            income_match = re.search(r"annual_income[:\s=]+(\d+(?:\.\d+)?)", request)
            if income_match:
                params["annual_income"] = float(income_match.group(1))
            
            loan_match = re.search(r"loan_amount[:\s=]+(\d+(?:\.\d+)?)", request)
            if loan_match:
                params["loan_amount"] = float(loan_match.group(1))
            
            employment_match = re.search(r"employment_years[:\s=]+(\d+(?:\.\d+)?)", request)
            if employment_match:
                params["employment_years"] = float(employment_match.group(1))
            
            debt_match = re.search(r"existing_debt[:\s=]+(\d+(?:\.\d+)?)", request)
            if debt_match:
                params["existing_debt"] = float(debt_match.group(1))
            
            credit_match = re.search(r"credit_score[:\s=]+(\d+)", request)
            if credit_match:
                params["credit_score"] = int(credit_match.group(1))
            
            return params
        
        def __call__(self, request: str) -> str:
            """Process loan via 2 A2A calls."""
            logger.info("=" * 60)
            logger.info("LOAN DECISION AGENT - 2 A2A CALLS")
            logger.info("=" * 60)
            
            params = self._parse_request(request)
            logger.info("Customer: %s, Loan: $%.2f", params["customer_id"], params["loan_amount"])
            
            # A2A CALL #1: RiskAssessorAgent
            logger.info("-" * 60)
            risk_response = call_risk_assessor_a2a(
                customer_id=params["customer_id"],
                annual_income=params["annual_income"],
                loan_amount=params["loan_amount"],
                employment_years=params["employment_years"],
                existing_debt=params["existing_debt"],
            )
            
            # A2A CALL #2: CreditCheckAgent
            logger.info("-" * 60)
            credit_response = call_credit_check_a2a(
                customer_id=params["customer_id"],
                credit_score=params["credit_score"],
                loan_amount=params["loan_amount"],
                annual_income=params["annual_income"],
            )
            
            # Make final decision based on both A2A responses
            risk_approve = "APPROVE" in risk_response.upper()
            credit_approve = "APPROVE" in credit_response.upper()
            
            if risk_approve and credit_approve:
                final_decision = "APPROVED"
            elif not risk_approve and not credit_approve:
                final_decision = "DENIED"
            else:
                final_decision = "MANUAL_REVIEW"
            
            logger.info("-" * 60)
            logger.info("FINAL DECISION: %s", final_decision)
            logger.info("=" * 60)
            
            return (
                f"{final_decision}. "
                f"Risk (A2A): {risk_response[:80]}... "
                f"Credit (A2A): {credit_response[:80]}..."
            )
    
    orchestrator = LoanDecisionOrchestrator()
    
    server = A2AServer(
        agent=orchestrator,
        host=settings.host,
        port=settings.loan_decision_port,
        http_url=settings.loan_decision_url,
        version="1.0.0",
    )
    
    logger.info("LoanDecisionAgent A2A server configured at %s", settings.loan_decision_url)
    return server


async def register_with_registry() -> None:
    """Register this agent with the A2A registry."""
    agent_card = build_agent_card(
        name="LoanDecisionAgent",
        description=(
            "Makes loan decisions by calling RiskAssessorAgent and "
            "CreditCheckAgent via A2A protocol."
        ),
        url=settings.loan_decision_url,
        skills=[
            {
                "id": "process_loan_application",
                "name": "process_loan_application",
                "description": "Process loan application via A2A calls to Risk and Credit agents.",
            }
        ],
    )
    await register_agent(agent_card)


async def startup() -> None:
    """Startup: register self, then discover collaborators."""
    await register_with_registry()
    await discover_collaborators()


def main() -> None:
    """Run the LoanDecisionAgent A2A server."""
    asyncio.run(startup())
    
    server = create_loan_decision_server()
    logger.info(
        "Starting LoanDecisionAgent on %s:%d",
        settings.host,
        settings.loan_decision_port,
    )
    server.serve()


if __name__ == "__main__":
    main()
