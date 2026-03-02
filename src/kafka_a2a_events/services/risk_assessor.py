"""RiskAssessorAgent: Reacts to loan applications, publishes risk assessments.

This agent:
- Declares skill: assess_risk
- Skill is triggered by: loan_application_submitted
- Skill produces: risk_assessment_completed

Topics are DISCOVERED at runtime, not hardcoded.
"""

from __future__ import annotations

import asyncio
import json
import logging

from ..agent_card import EventTopicMapping, SkillDefinition
from ..base_agent import BaseKafkaAgent
from ..config import settings
from ..events import LoanApplicationSubmitted, RiskAssessmentCompleted

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class RiskAssessorAgent(BaseKafkaAgent):
    """Risk assessment agent that reacts to loan applications."""

    def __init__(self):
        skills = [
            SkillDefinition(
                id="assess_risk",
                name="assess_risk",
                description="Evaluate financial risk for loan applications",
                triggered_by_events=[
                    EventTopicMapping(event_type="loan_application_submitted", topic="a2a.events.loan_applications"),
                ],
                produces_events=[
                    EventTopicMapping(event_type="risk_assessment_completed", topic="a2a.events.risk_assessments"),
                ],
            )
        ]
        super().__init__(
            name="RiskAssessorAgent",
            description="Evaluates loan application risk based on income, debt, and employment",
            skills=skills,
            port=settings.risk_assessor_port,
        )

    def assess_risk(self, app: LoanApplicationSubmitted) -> RiskAssessmentCompleted:
        """Core risk assessment logic."""
        debt_to_income = (
            (app.existing_debt + app.loan_amount) / app.annual_income
            if app.annual_income > 0
            else float("inf")
        )
        loan_to_income = (
            app.loan_amount / app.annual_income if app.annual_income > 0 else float("inf")
        )

        risk_score = 0
        risk_factors = []

        if debt_to_income > 0.5:
            risk_score += 40
            risk_factors.append(f"High debt-to-income: {debt_to_income:.2f}")
        elif debt_to_income > 0.35:
            risk_score += 20
            risk_factors.append(f"Moderate debt-to-income: {debt_to_income:.2f}")

        if loan_to_income > 5:
            risk_score += 30
            risk_factors.append(f"Loan exceeds 5x income: {loan_to_income:.1f}x")
        elif loan_to_income > 3:
            risk_score += 15
            risk_factors.append(f"Loan exceeds 3x income: {loan_to_income:.1f}x")

        if app.employment_years < 1:
            risk_score += 25
            risk_factors.append(f"Short employment: {app.employment_years:.1f} years")
        elif app.employment_years < 2:
            risk_score += 10
            risk_factors.append(f"Limited employment: {app.employment_years:.1f} years")

        if app.annual_income < 30000:
            risk_score += 20
            risk_factors.append(f"Low income: ${app.annual_income:,.0f}")

        if risk_score >= 50:
            recommendation = "DENY"
            confidence = "HIGH" if risk_score >= 70 else "MEDIUM"
        elif risk_score >= 30:
            recommendation = "CONDITIONAL"
            confidence = "MEDIUM"
        else:
            recommendation = "APPROVE"
            confidence = "HIGH" if risk_score < 15 else "MEDIUM"

        if not risk_factors:
            risk_factors = ["No significant risk factors"]

        return RiskAssessmentCompleted(
            customer_id=app.customer_id,
            correlation_id=app.correlation_id,
            loan_amount=app.loan_amount,
            annual_income=app.annual_income,
            recommendation=recommendation,
            risk_score=risk_score,
            confidence=confidence,
            risk_factors=risk_factors,
        )

    async def setup_handlers(self) -> None:
        """Setup Kafka message handlers using discovered topics."""
        input_topic = self.subscribe_topics.get("loan_application_submitted")

        if not input_topic:
            logger.error("[%s] No input topic discovered!", self.name)
            return

        @self.broker.subscriber(input_topic, group_id="risk-assessor-group", auto_offset_reset="earliest")
        async def handle_loan_application(msg: str) -> None:
            """Handle incoming loan application events."""
            try:
                data = json.loads(msg)
                app = LoanApplicationSubmitted(**data)
                logger.info(
                    "[%s] Received loan application for %s",
                    self.name,
                    app.customer_id,
                )

                result = self.assess_risk(app)

                await self.publish_event("risk_assessment_completed", result)
                logger.info(
                    "[%s] Risk assessment for %s: %s (score: %d)",
                    self.name,
                    app.customer_id,
                    result.recommendation,
                    result.risk_score,
                )
            except Exception as e:
                logger.error("[%s] Error processing message: %s", self.name, e)


async def main() -> None:
    """Run the RiskAssessorAgent."""
    agent = RiskAssessorAgent()
    await agent.run()

    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        await agent.broker.close()


if __name__ == "__main__":
    asyncio.run(main())
