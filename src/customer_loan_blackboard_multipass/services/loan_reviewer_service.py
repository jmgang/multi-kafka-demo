from __future__ import annotations

import inspect
import logging
from pathlib import Path
from typing import Any

from ..agents.loan_reviewer_agent import build_loan_reviewer_agent
from ..core.config import settings
from ..core.message import LoanEvent
from ..middleware.loan_middleware import LoanMiddleware

logger = logging.getLogger(__name__)


def _middleware_factory(stage: str) -> LoanMiddleware:
    next_stage = "info_requested" if stage == "info_gathered" else "resolved"
    return LoanMiddleware(
        agent_name="LoanReviewerAgent",
        prompt_template=(
            "Loan request from {customer_id}: '{request}'.\n"
            "Verified context:\n{context}\n"
            "Prior investigator notes:\n{notes}\n"
            "Requested data focus: {requested_data}.\n"
            "Assess credit risk and either draft the final decision or request the next highest-priority evidence."
        ),
        next_stage=next_stage,
    )


def _log_decision(event: LoanEvent) -> None:
    summary = event.context[-1] if event.context else "(no summary)"
    log_path: Path = settings.decision_log
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(f"[{event.timestamp}] {event.customer_id}: {summary}\n")
    logger.info("LoanReviewerAgent finalized %s", event.correlation_id)


async def _maybe_await(result: Any) -> None:
    if inspect.isawaitable(result):
        await result


async def review_loan_request(event: LoanEvent) -> LoanEvent | None:
    if event.stage not in {"info_gathered", "info_requested"}:
        return None
    middleware = _middleware_factory(event.stage)
    agent = build_loan_reviewer_agent(middleware)
    middleware.set_event(event)
    await agent.ainvoke({"messages": []})
    processed = middleware.consume_event()
    return await _process_decision(processed)


async def _process_decision(event: LoanEvent) -> LoanEvent:
    needs_more_info = bool(event.pending_requests)
    if needs_more_info:
        next_target = event.pending_requests[0]
        event.stage = "info_requested"
        event.payload["request_target"] = next_target
        logger.info("LoanReviewerAgent requested %s for %s", next_target, event.correlation_id)
        return event
    await _maybe_await(_log_decision(event))
    event.stage = "resolved"
    event.payload.pop("request_target", None)
    summary = event.context[-1] if event.context else ""
    event.remarks = summary or event.remarks
    event.payload["decision_status"] = _classify_decision(summary)
    return event


def _classify_decision(summary: str) -> str:
    text = summary.lower()
    if any(word in text for word in ("deny", "reject", "decline")):
        return "REJECTED"
    if any(word in text for word in ("manual", "escalate", "review")):
        return "NEEDS_MANUAL_VERIFY"
    return "APPROVED"
