from __future__ import annotations

import inspect
import logging
from typing import Any

from ..agents.customer_info_agent import build_customer_info_agent
from ..core.message import LoanEvent
from ..middleware.loan_middleware import LoanMiddleware

logger = logging.getLogger(__name__)


def _middleware_factory() -> LoanMiddleware:
    return LoanMiddleware(
        agent_name="CustomerInfoRetriever",
        prompt_template=(
            "Customer {customer_id} submitted a loan request: '{request}'.\n"
            "Known data:\n{context}\n"
            "Prior investigator notes:\n{notes}\n"
            "Gather the requested information, summarize findings, and highlight remaining gaps."
        ),
        next_stage="info_gathered",
    )


def _after_process(event: LoanEvent) -> None:
    logger.info("CustomerInfoRetriever gathered info for %s", event.correlation_id)


async def _maybe_await(result: Any) -> None:
    if inspect.isawaitable(result):
        await result


async def gather_customer_info(event: LoanEvent) -> LoanEvent | None:
    if event.stage not in {"info_needed", "info_requested"}:
        return None
    middleware = _middleware_factory()
    agent = build_customer_info_agent(middleware)
    middleware.set_event(event)
    await agent.ainvoke({"messages": []})
    processed = middleware.consume_event()
    completed = processed.payload.pop("last_completed_request", None)
    if completed:
        processed.pending_requests = _remove_request(processed.pending_requests, completed)
    await _maybe_await(_after_process(processed))
    return processed


def _remove_request(queue: list[str], completed: str) -> list[str]:
    remaining = list(queue)
    if completed in remaining:
        remaining.remove(completed)
        return remaining
    if remaining:
        remaining.pop(0)
    return remaining
