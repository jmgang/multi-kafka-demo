"""LoanDecisionAgent: Aggregates Risk + Credit assessments, makes final decision.

This agent:
- Declares skill: make_loan_decision
- Skill is triggered by: risk_assessment_completed AND credit_check_completed
- Skill produces: loan_decision_made

This demonstrates EVENT AGGREGATION - waiting for multiple events before deciding.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Dict

from ..agent_card import EventTopicMapping, SkillDefinition
from ..base_agent import BaseKafkaAgent
from ..config import settings
from ..events import (
    CreditCheckCompleted,
    LoanDecisionMade,
    RiskAssessmentCompleted,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class LoanDecisionAgent(BaseKafkaAgent):
    """Loan decision agent that AGGREGATES both risk and credit assessments."""

    def __init__(self):
        skills = [
            SkillDefinition(
                id="make_loan_decision",
                name="make_loan_decision",
                description="Aggregate risk and credit assessments to make final loan decision",
                triggered_by_events=[
                    EventTopicMapping(event_type="risk_assessment_completed", topic="a2a.events.risk_assessments"),
                    EventTopicMapping(event_type="credit_check_completed", topic="a2a.events.credit_checks"),
                ],
                produces_events=[
                    EventTopicMapping(event_type="loan_decision_made", topic="a2a.events.loan_decisions"),
                ],
            )
        ]
        super().__init__(
            name="LoanDecisionAgent",
            description="Aggregates risk and credit assessments to make final loan decisions",
            skills=skills,
            port=settings.loan_decision_port,
        )
        # Store pending assessments by correlation_id
        self._pending_risk: Dict[str, RiskAssessmentCompleted] = {}
        self._pending_credit: Dict[str, CreditCheckCompleted] = {}

    def make_decision(
        self,
        risk: RiskAssessmentCompleted,
        credit: CreditCheckCompleted,
    ) -> LoanDecisionMade:
        """Make final loan decision based on BOTH assessments."""
        risk_approve = risk.recommendation == "APPROVE"
        credit_approve = credit.recommendation == "APPROVE"

        if risk_approve and credit_approve:
            decision = "APPROVED"
            reasoning = "Both risk and credit assessments are positive."
        elif not risk_approve and not credit_approve:
            decision = "DENIED"
            reasoning = "Both risk and credit assessments recommend denial."
        else:
            decision = "MANUAL_REVIEW"
            if risk_approve:
                reasoning = "Good finances but credit concerns - needs review."
            else:
                reasoning = "Good credit but financial risk concerns - needs review."

        return LoanDecisionMade(
            customer_id=risk.customer_id,
            correlation_id=risk.correlation_id,
            loan_amount=risk.loan_amount,
            final_decision=decision,
            reasoning=reasoning,
            risk_recommendation=risk.recommendation,
            credit_recommendation=credit.recommendation,
        )

    async def try_make_decision(self, correlation_id: str) -> None:
        """Try to make decision if we have both assessments."""
        if correlation_id in self._pending_risk and correlation_id in self._pending_credit:
            risk = self._pending_risk.pop(correlation_id)
            credit = self._pending_credit.pop(correlation_id)

            logger.info(
                "[%s] AGGREGATION: Have both Risk (%s) and Credit (%s) for %s",
                self.name,
                risk.recommendation,
                credit.recommendation,
                risk.customer_id,
            )

            decision = self.make_decision(risk, credit)

            await self.publish_event("loan_decision_made", decision)
            logger.info(
                "[%s] DECISION for %s: %s",
                self.name,
                decision.customer_id,
                decision.final_decision,
            )

    async def setup_handlers(self) -> None:
        """Setup Kafka message handlers for BOTH event types."""
        risk_topic = self.subscribe_topics.get("risk_assessment_completed")
        credit_topic = self.subscribe_topics.get("credit_check_completed")

        if not risk_topic:
            logger.error("[%s] No risk assessment topic discovered!", self.name)
            return

        if not credit_topic:
            logger.error("[%s] No credit check topic discovered!", self.name)
            return

        @self.broker.subscriber(risk_topic, group_id="loan-decision-risk-group", auto_offset_reset="earliest")
        async def handle_risk_assessment(msg: str) -> None:
            """Handle incoming risk assessment events."""
            try:
                data = json.loads(msg)
                assessment = RiskAssessmentCompleted(**data)
                correlation_id = assessment.correlation_id or assessment.customer_id

                logger.info(
                    "[%s] Received RISK assessment for %s: %s",
                    self.name,
                    assessment.customer_id,
                    assessment.recommendation,
                )

                self._pending_risk[correlation_id] = assessment
                await self.try_make_decision(correlation_id)

            except Exception as e:
                logger.error("[%s] Error processing risk assessment: %s", self.name, e)

        @self.broker.subscriber(credit_topic, group_id="loan-decision-credit-group", auto_offset_reset="earliest")
        async def handle_credit_check(msg: str) -> None:
            """Handle incoming credit check events."""
            try:
                data = json.loads(msg)
                check = CreditCheckCompleted(**data)
                correlation_id = check.correlation_id or check.customer_id

                logger.info(
                    "[%s] Received CREDIT check for %s: %s",
                    self.name,
                    check.customer_id,
                    check.recommendation,
                )

                self._pending_credit[correlation_id] = check
                await self.try_make_decision(correlation_id)

            except Exception as e:
                logger.error("[%s] Error processing credit check: %s", self.name, e)


async def main() -> None:
    """Run the LoanDecisionAgent."""
    agent = LoanDecisionAgent()
    await agent.run()

    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        await agent.broker.close()


if __name__ == "__main__":
    asyncio.run(main())
