"""Demo client for the A2A multi-agent loan processing system.

A2A Flow (2 A2A calls between agents):

  Client ──HTTP──► LoanDecisionAgent ══A2A══► RiskAssessorAgent
                                     ══A2A══► CreditCheckAgent

Usage:
    uv run python -m customer_loan_multi_a2a_agents.clients.demo_client

Make sure all servers are running:
    Terminal 1: uv run a2a-registry serve --port 9100
    Terminal 2: uv run python -m customer_loan_multi_a2a_agents.run_risk_assessor
    Terminal 3: uv run python -m customer_loan_multi_a2a_agents.run_credit_check
    Terminal 4: uv run python -m customer_loan_multi_a2a_agents.run_loan_decision
"""

from __future__ import annotations

import asyncio
import logging

from strands.agent.a2a_agent import A2AAgent

from ..registry import discover_agents, get_agent_by_skill

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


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


async def demo_discover_all_agents() -> None:
    """Discover and display all registered agents."""
    logger.info("=" * 70)
    logger.info("DISCOVERING ALL A2A AGENTS VIA REGISTRY")
    logger.info("=" * 70)

    agents = await discover_agents()

    if not agents:
        logger.warning("No agents found! Make sure all servers are running.")
        return

    logger.info("Found %d A2A agents:\n", len(agents))
    for agent in agents:
        name = agent.get("name", "Unknown")
        url = agent.get("url", "Unknown")
        skills = [s.get("id") for s in agent.get("skills", [])]
        logger.info("  %s", name)
        logger.info("    URL: %s", url)
        logger.info("    Skills: %s\n", skills)


async def process_loan(
    customer_id: str,
    loan_amount: float,
    annual_income: float,
    employment_years: float,
    existing_debt: float,
    credit_score: int,
) -> None:
    """Process a loan via A2A multi-agent system."""
    logger.info("=" * 70)
    logger.info("LOAN APPLICATION - A2A MULTI-AGENT DEMO")
    logger.info("=" * 70)
    logger.info("Customer: %s", customer_id)
    logger.info("Loan Amount: $%s", f"{loan_amount:,.2f}")
    logger.info("Credit Score: %d", credit_score)
    logger.info("=" * 70)

    agent_card = await get_agent_by_skill("process_loan_application")

    if not agent_card:
        logger.error("LoanDecisionAgent not found!")
        return

    url = agent_card.get("url")
    logger.info("\nDiscovered LoanDecisionAgent at %s", url)

    agent = A2AAgent(endpoint=url, timeout=180)

    request = (
        f"Process loan for customer_id: {customer_id}, "
        f"annual_income={annual_income}, loan_amount={loan_amount}, "
        f"employment_years={employment_years}, existing_debt={existing_debt}, "
        f"credit_score={credit_score}."
    )

    logger.info("\n" + "-" * 70)
    logger.info("Calling LoanDecisionAgent (triggers 2 A2A calls)...")
    logger.info("-" * 70)

    result = await agent.invoke_async(request)
    
    logger.info("\n" + "=" * 70)
    logger.info("A2A calls completed. Check LoanDecisionAgent terminal for details.")
    logger.info("=" * 70)


async def main() -> None:
    """Run the A2A demo."""
    print("\n" + "=" * 70)
    print("       A2A MULTI-AGENT LOAN PROCESSING DEMO")
    print("=" * 70)
    print("\nA2A Flow:")
    print()
    print("  Client ──HTTP──► LoanDecisionAgent ══A2A══► RiskAssessorAgent")
    print("                                     ══A2A══► CreditCheckAgent")
    print()
    print("  2 A2A calls (agent-to-agent):")
    print("    1. LoanDecisionAgent ──A2A──► RiskAssessorAgent")
    print("    2. LoanDecisionAgent ──A2A──► CreditCheckAgent")
    print()
    print("Make sure all servers are running:")
    print("  Terminal 1: uv run a2a-registry serve --port 9100")
    print("  Terminal 2: uv run python -m customer_loan_multi_a2a_agents.run_risk_assessor")
    print("  Terminal 3: uv run python -m customer_loan_multi_a2a_agents.run_credit_check")
    print("  Terminal 4: uv run python -m customer_loan_multi_a2a_agents.run_loan_decision")
    print("=" * 70 + "\n")

    try:
        await demo_discover_all_agents()
        print("\n")

        await process_loan(
            customer_id="CUST_001",
            loan_amount=50000,
            annual_income=120000,
            employment_years=5,
            existing_debt=10000,
            credit_score=780,
        )

    except Exception as e:
        logger.error("Demo failed: %s", e)
        logger.error("Make sure registry and all 3 agent servers are running!")
        raise


if __name__ == "__main__":
    asyncio.run(main())
