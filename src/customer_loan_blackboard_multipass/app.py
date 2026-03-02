from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, HTTPException
from faststream.confluent.fastapi import Context, KafkaRouter
from faststream.confluent.message import KafkaMessage
from pydantic import BaseModel, Field

from .core.config import settings
from .core.message import LoanEvent
from .core.retrieval import derive_request_queue, lookup_context
from .services.customer_info_service import gather_customer_info
from .services.loan_reviewer_service import review_loan_request

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)


router = KafkaRouter(settings.bootstrap_servers)


def _agent_key(agent: str, correlation_id: str) -> bytes:
    return f"{agent}_{correlation_id}".encode("utf-8")


def _message_target_agent(msg: KafkaMessage) -> str | None:
    raw = msg.raw_message
    if isinstance(raw, tuple):
        raw = raw[0]
    key_bytes = raw.key() if raw is not None else None
    if key_bytes is None:
        return None
    try:
        key_text = key_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return key_text.split("_", 1)[0]


@router.subscriber(
    settings.topic,
    group_id=f"{settings.group_prefix}.customer_info",
    auto_offset_reset="earliest",
)
async def customer_info_pipeline(
    event: LoanEvent,
    msg: KafkaMessage | None = Context("message"),
) -> None:
    if msg is None or _message_target_agent(msg) != "CustomerInfoRetriever":
        return
    if not event.payload.get("request_target") and event.pending_requests:
        event.payload["request_target"] = event.pending_requests[0]
    processed = await gather_customer_info(event)
    if processed is None:
        return
    await router.broker.publish(
        processed.model_dump(),
        topic=settings.topic,
        key=_agent_key("LoanReviewerAgent", processed.correlation_id),
        headers={"source_agent": "CustomerInfoRetriever", "next_agent": "LoanReviewerAgent"},
    )


@router.subscriber(
    settings.topic,
    group_id=f"{settings.group_prefix}.loan_review",
    auto_offset_reset="earliest",
)
async def loan_review_pipeline(
    event: LoanEvent,
    msg: KafkaMessage | None = Context("message"),
) -> None:
    if msg is None or _message_target_agent(msg) != "LoanReviewerAgent":
        return
    processed = await review_loan_request(event)
    if processed is None:
        return
    if processed.stage == "info_requested":
        await router.broker.publish(
            processed.model_dump(),
            topic=settings.topic,
            key=_agent_key("CustomerInfoRetriever", processed.correlation_id),
            headers={"source_agent": "LoanReviewerAgent", "next_agent": "CustomerInfoRetriever"},
        )
        return
    status = processed.payload.get("decision_status", "NEEDS_MANUAL_VERIFY")
    processed.payload["final_status"] = status
    await router.broker.publish(
        processed.model_dump(),
        topic=settings.topic,
        key=f"LoanProcessed_{processed.customer_id}".encode("utf-8"),
        headers={"source_agent": "LoanReviewerAgent", "next_agent": "LoanProcessed"},
    )


class LoanRequest(BaseModel):
    customer_id: str = Field(..., min_length=1)
    loan_summary: str = Field(..., min_length=1)
    payload: dict[str, Any] | None = None
    context: list[str] | None = None
    pending_requests: list[str] | None = None


class LoanResponse(BaseModel):
    correlation_id: str
    stage: str


def _create_app() -> FastAPI:
    app = FastAPI(title="Customer Loan Blackboard Multipass", version="0.1.0", lifespan=router.lifespan_context)
    app.include_router(router)

    @app.post("/loans/submit-request", response_model=LoanResponse, status_code=202)
    async def submit_loan_request(payload: LoanRequest) -> LoanResponse:
        event = LoanEvent.new(
            customer_id=payload.customer_id,
            loan_summary=payload.loan_summary,
            payload=payload.payload,
            pending_requests=derive_request_queue(
                payload.customer_id,
                payload.pending_requests,
            ),
        )
        if event.pending_requests:
            event.payload["request_target"] = event.pending_requests[0]
        event.context = payload.context if payload.context is not None else lookup_context(payload.customer_id)
        try:
            await router.broker.publish(
                event.model_dump(),
                topic=settings.topic,
                key=_agent_key("CustomerInfoRetriever", event.correlation_id),
                headers={"source_agent": "LoanAPI", "next_agent": "CustomerInfoRetriever"},
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.exception("Failed to enqueue review", exc_info=exc)
            raise HTTPException(status_code=500, detail="Failed to enqueue review") from exc
        return LoanResponse(correlation_id=event.correlation_id, stage=event.stage)

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = _create_app()
