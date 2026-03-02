"""CreditCheckAgent: Checks customer credit score and history.

This agent evaluates creditworthiness based on credit score,
payment history, and credit utilization.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any, AsyncIterator

from strands.multiagent.a2a import A2AServer

from ..config import settings
from ..registry import build_agent_card, register_agent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def evaluate_credit(
    customer_id: str,
    credit_score: int,
    loan_amount: float,
    annual_income: float,
) -> dict[str, Any]:
    """Evaluate customer creditworthiness."""
    logger.info("Evaluating credit for customer: %s", customer_id)

    credit_factors = []
    
    if credit_score >= 750:
        credit_rating = "EXCELLENT"
        credit_factors.append(f"Excellent credit score: {credit_score}")
    elif credit_score >= 700:
        credit_rating = "GOOD"
        credit_factors.append(f"Good credit score: {credit_score}")
    elif credit_score >= 650:
        credit_rating = "FAIR"
        credit_factors.append(f"Fair credit score: {credit_score}")
    else:
        credit_rating = "POOR"
        credit_factors.append(f"Poor credit score: {credit_score}")

    loan_to_income = loan_amount / annual_income if annual_income > 0 else float("inf")
    if loan_to_income > 4:
        credit_factors.append(f"High loan-to-income: {loan_to_income:.1f}x")
    
    if credit_score >= 650:
        recommendation = "APPROVE"
        confidence = "HIGH" if credit_score >= 750 else "MEDIUM"
    else:
        recommendation = "DENY"
        confidence = "HIGH" if credit_score < 550 else "MEDIUM"

    result = {
        "agent": "CreditCheckAgent",
        "customer_id": customer_id,
        "credit_score": credit_score,
        "credit_rating": credit_rating,
        "recommendation": recommendation,
        "confidence": confidence,
        "factors": credit_factors,
    }

    logger.info(
        "Credit check for %s: %s (%s confidence)",
        customer_id,
        recommendation,
        confidence,
    )
    return result


class DummyToolRegistry:
    """Minimal tool registry for A2AServer compatibility."""
    
    def get_all_tools_config(self):
        return {}


def create_credit_check_server() -> A2AServer:
    """Create the CreditCheckAgent A2A server."""
    
    class CreditCheckProcessor:
        """Processes credit check requests."""
        
        def __init__(self):
            self.name = "CreditCheckAgent"
            self.description = "Evaluates customer creditworthiness based on credit score."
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
            """Parse incoming request."""
            params = {
                "customer_id": "UNKNOWN",
                "credit_score": 650,
                "loan_amount": 0.0,
                "annual_income": 0.0,
            }
            
            customer_match = re.search(r"customer_id[:\s=]+([A-Za-z0-9_]+)", request)
            if customer_match:
                params["customer_id"] = customer_match.group(1)
            
            credit_match = re.search(r"credit_score[:\s=]+(\d+)", request)
            if credit_match:
                params["credit_score"] = int(credit_match.group(1))
            
            loan_match = re.search(r"loan_amount[:\s=]+(\d+(?:\.\d+)?)", request)
            if loan_match:
                params["loan_amount"] = float(loan_match.group(1))
            
            income_match = re.search(r"annual_income[:\s=]+(\d+(?:\.\d+)?)", request)
            if income_match:
                params["annual_income"] = float(income_match.group(1))
            
            return params
        
        def __call__(self, request: str) -> str:
            """Process credit check request."""
            logger.info("=" * 50)
            logger.info("CREDIT CHECK AGENT")
            logger.info("=" * 50)
            
            params = self._parse_request(request)
            
            result = evaluate_credit(
                customer_id=params["customer_id"],
                credit_score=params["credit_score"],
                loan_amount=params["loan_amount"],
                annual_income=params["annual_income"],
            )
            
            logger.info("=" * 50)
            
            return (
                f"{result['recommendation']} with {result['confidence']} confidence. "
                f"Credit rating: {result['credit_rating']} (score: {result['credit_score']}). "
                f"Factors: {', '.join(result['factors'])}."
            )
    
    processor = CreditCheckProcessor()
    
    server = A2AServer(
        agent=processor,
        host=settings.host,
        port=settings.credit_check_port,
        http_url=settings.credit_check_url,
        version="1.0.0",
    )
    
    logger.info("CreditCheckAgent A2A server configured at %s", settings.credit_check_url)
    return server


async def register_with_registry() -> None:
    """Register this agent with the A2A registry."""
    agent_card = build_agent_card(
        name="CreditCheckAgent",
        description="Evaluates customer creditworthiness based on credit score and history.",
        url=settings.credit_check_url,
        skills=[
            {
                "id": "check_credit",
                "name": "check_credit",
                "description": "Check customer credit score and provide recommendation.",
            }
        ],
    )
    await register_agent(agent_card)


def main() -> None:
    """Run the CreditCheckAgent A2A server."""
    asyncio.run(register_with_registry())
    
    server = create_credit_check_server()
    logger.info(
        "Starting CreditCheckAgent on %s:%d",
        settings.host,
        settings.credit_check_port,
    )
    server.serve()


if __name__ == "__main__":
    main()
