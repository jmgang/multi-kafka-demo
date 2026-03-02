"""Agent card models with event-driven skill definitions.

Agent cards include Kafka topic info directly in skills:
- triggered_by_events: event→topic mappings for inputs
- produces_events: event→topic mappings for outputs

This means topic discovery is done via the A2A Registry:
1. Agent registers card with skills (including topics)
2. Other agents query registry → get cards → extract topics
3. No hardcoded mappings anywhere
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel


class EventTopicMapping(BaseModel):
    """Maps an event type to its Kafka topic."""

    event_type: str
    topic: str


class SkillDefinition(BaseModel):
    """A skill with event-to-topic mappings."""

    id: str
    name: str
    description: str
    triggered_by_events: list[EventTopicMapping] = []
    produces_events: list[EventTopicMapping] = []


class AgentCard(BaseModel):
    """Agent card with event-driven skills and topic info."""

    name: str
    description: str
    url: str
    version: str = "1.0.0"
    protocol_version: str = "0.3.0"
    preferred_transport: str = "KAFKA"
    skills: list[SkillDefinition]
    capabilities: dict[str, Any] = {"streaming": True, "event_driven": True}

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for registry."""
        return {
            "name": self.name,
            "description": self.description,
            "url": self.url,
            "version": self.version,
            "protocol_version": self.protocol_version,
            "preferred_transport": self.preferred_transport,
            "skills": [
                {
                    "id": s.id,
                    "name": s.name,
                    "description": s.description,
                    "triggered_by_events": [
                        {"event_type": e.event_type, "topic": e.topic}
                        for e in s.triggered_by_events
                    ],
                    "produces_events": [
                        {"event_type": e.event_type, "topic": e.topic}
                        for e in s.produces_events
                    ],
                }
                for s in self.skills
            ],
            "capabilities": self.capabilities,
        }
