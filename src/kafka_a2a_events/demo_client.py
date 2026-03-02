"""Demo client for the Kafka-enhanced A2A system.

Discovery flow (NO hardcoded topics):
1. Query A2A Registry for all agents
2. Extract event→topic mappings from agent cards
3. Use discovered topics for Kafka publish/subscribe

Flow:
  Client ──publish──► LoanApplicationSubmitted
                          │
                          ├──► RiskAssessorAgent ──► RiskAssessmentCompleted
                          │                                   │
                          └──► CreditCheckAgent ──► CreditCheckCompleted
                                                              │
                                    ┌─────────────────────────┘
                                    ▼
                            LoanDecisionAgent (waits for BOTH)
                                    │
                                    ▼
                            LoanDecisionMade
                                    │
                          Client ◄──┘
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any

from faststream.confluent import KafkaBroker

from .base_agent import discover_all_agents, extract_topic_for_event
from .config import settings
from .events import LoanApplicationSubmitted, LoanDecisionMade

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DemoClient:
    """Demo client that discovers topics from A2A Registry agent cards."""

    def __init__(self):
        self.name = "DemoClient"
        self.broker = KafkaBroker(settings.kafka_bootstrap_servers)
        self.publish_topic: str | None = None
        self.decision_topic: str | None = None
        self.received_decisions: dict[str, LoanDecisionMade] = {}
        self.pending_applications: set[str] = set()

    async def discover_topics_from_registry(self) -> list[dict[str, Any]]:
        """Discover topics by reading agent cards from A2A Registry.

        No hardcoded mappings. Topics come from agent card skill definitions.
        """
        logger.info("[%s] Querying A2A Registry for agent cards...", self.name)
        agents = await discover_all_agents()

        if not agents:
            logger.warning("[%s] No agents found in registry!", self.name)
            return []

        logger.info("[%s] Found %d agents:", self.name, len(agents))
        for agent in agents:
            name = agent.get("name", "Unknown")
            skills = agent.get("skills", [])
            logger.info("  - %s", name)
            for skill in skills:
                triggered = skill.get("triggered_by_events", [])
                produces = skill.get("produces_events", [])
                for mapping in triggered:
                    logger.info("    Subscribes: %s → %s", mapping.get("event_type"), mapping.get("topic"))
                for mapping in produces:
                    logger.info("    Publishes: %s → %s", mapping.get("event_type"), mapping.get("topic"))

        # Extract the topics we need from discovered agent cards
        self.publish_topic = extract_topic_for_event(agents, "loan_application_submitted")
        if self.publish_topic:
            logger.info("[%s] Discovered publish topic: '%s'", self.name, self.publish_topic)
        else:
            logger.error("[%s] Could not discover topic for loan_application_submitted!", self.name)

        self.decision_topic = extract_topic_for_event(agents, "loan_decision_made")
        if self.decision_topic:
            logger.info("[%s] Discovered subscribe topic: '%s'", self.name, self.decision_topic)
        else:
            logger.error("[%s] Could not discover topic for loan_decision_made!", self.name)

        return agents

    async def setup_handlers(self) -> None:
        """Setup Kafka message handlers using discovered topics."""
        if self.decision_topic:

            @self.broker.subscriber(self.decision_topic, group_id="demo-client-decisions", auto_offset_reset="earliest")
            async def handle_loan_decision(msg: str) -> None:
                """Handle incoming loan decision events."""
                try:
                    data = json.loads(msg)
                    decision = LoanDecisionMade(**data)

                    self.received_decisions[decision.customer_id] = decision
                    self.pending_applications.discard(decision.customer_id)

                    logger.info("")
                    logger.info("=" * 60)
                    logger.info("[%s] RECEIVED LOAN DECISION", self.name)
                    logger.info("=" * 60)
                    logger.info("  Customer: %s", decision.customer_id)
                    logger.info("  Amount: $%.2f", decision.loan_amount)
                    logger.info("  Decision: %s", decision.final_decision)
                    logger.info("  Reasoning: %s", decision.reasoning)
                    logger.info("  Risk: %s | Credit: %s", decision.risk_recommendation, decision.credit_recommendation)
                    logger.info("=" * 60)
                except Exception as e:
                    logger.error("[%s] Error processing decision: %s", self.name, e)

    async def submit_loan_application(
        self,
        customer_id: str,
        loan_amount: float,
        annual_income: float,
        employment_years: float,
        existing_debt: float,
        credit_score: int = 700,
    ) -> None:
        """Submit a loan application to the discovered Kafka topic."""
        if not self.publish_topic:
            logger.error("[%s] No publish topic discovered! Run discover_topics_from_registry() first.", self.name)
            return

        correlation_id = str(uuid.uuid4())

        application = LoanApplicationSubmitted(
            correlation_id=correlation_id,
            customer_id=customer_id,
            loan_amount=loan_amount,
            annual_income=annual_income,
            employment_years=employment_years,
            existing_debt=existing_debt,
            credit_score=credit_score,
        )

        self.pending_applications.add(customer_id)

        await self.broker.publish(
            application.model_dump_json(),
            topic=self.publish_topic,
        )
        logger.info(
            "[%s] Published LoanApplicationSubmitted for %s ($%.2f) to '%s'",
            self.name,
            customer_id,
            loan_amount,
            self.publish_topic,
        )
        logger.info("[%s] → FAN-OUT: RiskAssessor + CreditCheck will BOTH receive this!", self.name)

    async def run(self) -> None:
        """Run the demo client: discover, setup, start."""
        logger.info("[%s] Starting up...", self.name)
        await self.discover_topics_from_registry()
        await self.setup_handlers()
        await self.broker.start()
        logger.info("[%s] Ready to submit applications", self.name)


async def main() -> None:
    """Run the demo."""
    print("\n" + "=" * 70)
    print("KAFKA A2A EVENTS DEMO - 3 AGENTS")
    print("=" * 70)
    print()
    print("DISCOVERY: Topics come from A2A Registry agent cards (not hardcoded)")
    print()
    print("FLOW:")
    print("  Client ──publish──► LoanApplicationSubmitted")
    print("                          │")
    print("                          ├──► RiskAssessorAgent ──► RiskAssessmentCompleted")
    print("                          │                                   │")
    print("                          └──► CreditCheckAgent ──► CreditCheckCompleted")
    print("                                                              │")
    print("                                   ┌─────────────────────────┘")
    print("                                   ▼")
    print("                           LoanDecisionAgent (aggregates BOTH)")
    print("                                   │")
    print("                                   ▼")
    print("                           LoanDecisionMade ──► Client")
    print()
    print("KAFKA BENEFITS:")
    print("  - FAN-OUT: One event → multiple consumers (Risk + Credit)")
    print("  - AGGREGATION: LoanDecision waits for both events")
    print("  - LOOSE COUPLING: Agents don't know each other's addresses")
    print("  - DURABILITY: Events persist in Kafka")
    print("=" * 70 + "\n")

    client = DemoClient()
    await client.run()

    import random
    customer_id = f"CUST_{random.randint(1000, 9999)}"
    
    print(f"\n--- Submitting loan application for {customer_id} ---\n")

    await client.submit_loan_application(
        customer_id=customer_id,
        loan_amount=50000,
        annual_income=120000,
        employment_years=5,
        existing_debt=10000,
        credit_score=780,
    )

    print("\n--- Waiting for decision (30 seconds) ---\n")
    await asyncio.sleep(30)

    print("\n--- Summary ---\n")
    logger.info("Received %d decision(s):", len(client.received_decisions))
    for cust_id, decision in client.received_decisions.items():
        logger.info("  %s: %s (Risk: %s, Credit: %s)", cust_id, decision.final_decision, decision.risk_recommendation, decision.credit_recommendation)

    if client.pending_applications:
        logger.warning("Still pending: %s", client.pending_applications)

    await client.broker.stop()


if __name__ == "__main__":
    asyncio.run(main())
