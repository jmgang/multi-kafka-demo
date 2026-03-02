from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from langchain.agents.middleware import AgentMiddleware, AgentState
from langchain_core.messages import HumanMessage
from langgraph.runtime import Runtime

from ..core.message import LoanEvent


def now_ts() -> str:
    return datetime.now(timezone.utc).isoformat()


class LoanMiddleware(AgentMiddleware):
    def __init__(
        self,
        *,
        agent_name: str,
        prompt_template: str,
        next_stage: str,
    ) -> None:
        super().__init__()
        self.agent_name = agent_name
        self.prompt_template = prompt_template
        self.next_stage = next_stage
        self._event: LoanEvent | None = None

    def set_event(self, event: LoanEvent) -> None:
        self._event = event

    def consume_event(self) -> LoanEvent:
        if self._event is None:
            raise RuntimeError("No event available")
        event = self._event
        self._event = None
        return event

    def before_model(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        if self._event is None:
            return None
        event = self._event
        background_lines = event.payload.get("background", event.context)
        history_lines = [] if event.stage == "info_needed" else event.context
        background_text = "\n".join(background_lines) if background_lines else "No loan context"
        history_text = (
            "\n".join(f"- {line}" for line in history_lines)
            if history_lines
            else "No prior agent notes"
        )
        requested_data = event.payload.get("request_target") or "general underwriting details"
        state["messages"].append(
            HumanMessage(
                content=self.prompt_template.format(
                    customer_id=event.customer_id,
                    request=event.loan_summary,
                    context=background_text,
                    notes=history_text,
                    requested_data=requested_data,
                )
            )
        )
        return None

    def after_model(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        if self._event is None:
            return None
        ai_message = state["messages"][-1]
        note_summary = ai_message.content
        initial_stage = self._event.stage
        if initial_stage == "info_needed" and "background" not in self._event.payload:
            self._event.payload["background"] = list(self._event.context)
        existing_history = [] if initial_stage == "info_needed" else list(self._event.context)
        updated_history = (existing_history + [note_summary])[-2:]
        self._event.context = updated_history
        completed = self._event.payload.get("request_target")
        if completed:
            self._event.payload["last_completed_request"] = completed
            self._event.payload.pop("request_target", None)
        self._event.stage = self.next_stage
        self._event.timestamp = now_ts()
        self._event.correlation_id = self._event.correlation_id or str(uuid.uuid4())
        return None
