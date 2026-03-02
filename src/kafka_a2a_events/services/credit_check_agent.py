"""CreditCheckAgent: Reacts to loan applications, publishes credit checks.

This agent:
- Declares skill: check_credit
- Skill is triggered by: loan_application_submitted (FAN-OUT with RiskAssessor!)
- Skill produces: credit_check_completed

Topics are DISCOVERED at runtime, not hardcoded.
"""

from __future__ import annotations

import asyncio
import json
import logging

from ..agent_card import EventTopicMapping, SkillDefinition
from ..base_agent import BaseKafkaAgent
from ..config import settings
from ..events import LoanApplicationSubmitted, CreditCheckCompleted

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class CreditCheckAgent(BaseKafkaAgent):
    """Credit check agent that reacts to loan applications (parallel with RiskAssessor)."""

    def __init__(self):
        skills = [
            SkillDefinition(
                id="check_credit",
                name="check_credit",
                description="Evaluate creditworthiness for loan applications",
                triggered_by_events=[
                    EventTopicMapping(event_type="loan_application_submitted", topic="a2a.events.loan_applications"),
                ],
                produces_events=[
                    EventTopicMapping(event_type="credit_check_completed", topic="a2a.events.credit_checks"),
                ],
            )
        ]
        super().__init__(
            name="CreditCheckAgent",
            description="Evaluates customer creditworthiness based on credit score",
            skills=skills,
            port=settings.credit_check_port,
        )

    def check_credit(self, app: LoanApplicationSubmitted) -> CreditCheckCompleted:
        """Core credit check logic."""
        credit_score = app.credit_score
        factors = []

        if credit_score >= 750:
            credit_rating = "EXCELLENT"
            factors.append(f"Excellent credit score: {credit_score}")
        elif credit_score >= 700:
            credit_rating = "GOOD"
            factors.append(f"Good credit score: {credit_score}")
        elif credit_score >= 650:
            credit_rating = "FAIR"
            factors.append(f"Fair credit score: {credit_score}")
        else:
            credit_rating = "POOR"
            factors.append(f"Poor credit score: {credit_score}")

        loan_to_income = app.loan_amount / app.annual_income if app.annual_income > 0 else float("inf")
        if loan_to_income > 4:
            factors.append(f"High loan-to-income: {loan_to_income:.1f}x")

        if credit_score >= 650:
            recommendation = "APPROVE"
            confidence = "HIGH" if credit_score >= 750 else "MEDIUM"
        else:
            recommendation = "DENY"
            confidence = "HIGH" if credit_score < 550 else "MEDIUM"

        return CreditCheckCompleted(
            customer_id=app.customer_id,
            correlation_id=app.correlation_id,
            credit_score=credit_score,
            credit_rating=credit_rating,
            recommendation=recommendation,
            confidence=confidence,
            factors=factors,
        )

    async def setup_handlers(self) -> None:
        """Setup Kafka message handlers using discovered topics."""
        input_topic = self.subscribe_topics.get("loan_application_submitted")

        if not input_topic:
            logger.error("[%s] No input topic discovered!", self.name)
            return

        @self.broker.subscriber(input_topic, group_id="credit-check-group", auto_offset_reset="earliest")
        async def handle_loan_application(msg: str) -> None:
            """Handle incoming loan application events (FAN-OUT subscriber)."""
            try:
                data = json.loads(msg)
                app = LoanApplicationSubmitted(**data)
                logger.info(
                    "[%s] Received loan application for %s (FAN-OUT)",
                    self.name,
                    app.customer_id,
                )

                result = self.check_credit(app)

                await self.publish_event("credit_check_completed", result)
                logger.info(
                    "[%s] Credit check for %s: %s (%s)",
                    self.name,
                    app.customer_id,
                    result.recommendation,
                    result.credit_rating,
                )
            except Exception as e:
                logger.error("[%s] Error processing message: %s", self.name, e)


async def main() -> None:
    """Run the CreditCheckAgent."""
    agent = CreditCheckAgent()
    await agent.run()

    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        await agent.broker.close()


if __name__ == "__main__":
    asyncio.run(main())
