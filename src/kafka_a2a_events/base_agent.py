"""Base agent class with topic discovery via A2A Registry.

Discovery flow:
1. Agent registers its card (with topics) to A2A Registry
2. Agent queries registry for OTHER agents' cards
3. Extracts topics from those cards' skill definitions
4. Subscribes/publishes to discovered Kafka topics

No hardcoded topic mappings. Everything is discovered.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any

import httpx
from faststream.confluent import KafkaBroker

from .agent_card import AgentCard, EventTopicMapping, SkillDefinition
from .config import settings

logger = logging.getLogger(__name__)


async def register_agent(agent_card: AgentCard) -> bool:
    """Register an agent with the A2A registry."""
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(
                f"{settings.registry_url}/jsonrpc",
                json={
                    "jsonrpc": "2.0",
                    "method": "register_agent",
                    "params": {"agent_card": agent_card.to_dict()},
                    "id": 1,
                },
            )
            response.raise_for_status()
            result = response.json()
            if "error" in result:
                logger.error("Registry error: %s", result["error"])
                return False
            logger.info("Registered '%s' with A2A Registry", agent_card.name)
            return True
    except httpx.ConnectError:
        logger.warning("Could not connect to A2A Registry at %s", settings.registry_url)
        return False
    except Exception as e:
        logger.error("Failed to register agent: %s", e)
        return False


async def discover_all_agents() -> list[dict[str, Any]]:
    """Discover all agents from the A2A registry."""
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(
                f"{settings.registry_url}/jsonrpc",
                json={
                    "jsonrpc": "2.0",
                    "method": "search_agents",
                    "params": {},
                    "id": 1,
                },
            )
            response.raise_for_status()
            result = response.json()
            if "error" in result:
                logger.error("Registry search error: %s", result["error"])
                return []
            agents = result.get("result", {}).get("agents", [])
            logger.info("Discovered %d agents from A2A Registry", len(agents))
            return agents
    except httpx.ConnectError:
        logger.warning("Could not connect to A2A Registry at %s", settings.registry_url)
        return []
    except Exception as e:
        logger.error("Failed to discover agents: %s", e)
        return []


def extract_topic_for_event(agents: list[dict], event_type: str) -> str | None:
    """Extract a Kafka topic for a given event_type from discovered agent cards.

    Searches through all agents' skills to find which topic carries a given event.
    Works for both triggered_by_events and produces_events.
    """
    for agent in agents:
        for skill in agent.get("skills", []):
            for mapping in skill.get("triggered_by_events", []):
                if mapping.get("event_type") == event_type:
                    return mapping.get("topic")
            for mapping in skill.get("produces_events", []):
                if mapping.get("event_type") == event_type:
                    return mapping.get("topic")
    return None


class BaseKafkaAgent(ABC):
    """Base class for Kafka-based agents with A2A Registry discovery."""

    def __init__(
        self,
        name: str,
        description: str,
        skills: list[SkillDefinition],
        port: int = 9300,
    ):
        self.name = name
        self.description = description
        self.skills = skills
        self.port = port
        self.broker = KafkaBroker(settings.kafka_bootstrap_servers)
        self.subscribe_topics: dict[str, str] = {}
        self.publish_topics: dict[str, str] = {}

    def get_agent_card(self) -> AgentCard:
        """Build the agent card."""
        return AgentCard(
            name=self.name,
            description=self.description,
            url=f"http://localhost:{self.port}",
            skills=self.skills,
        )

    async def discover_topics(self) -> None:
        """Discover topics from A2A Registry.

        1. Query registry for all agent cards
        2. Extract topics from their skill definitions
        3. Also use own skills for topics we already know
        """
        logger.info("[%s] Discovering topics via A2A Registry...", self.name)

        # Own skills already declare topics
        for skill in self.skills:
            for mapping in skill.triggered_by_events:
                self.subscribe_topics[mapping.event_type] = mapping.topic
                logger.info(
                    "[%s] Own skill declares subscribe: '%s' → '%s'",
                    self.name,
                    mapping.event_type,
                    mapping.topic,
                )
            for mapping in skill.produces_events:
                self.publish_topics[mapping.event_type] = mapping.topic
                logger.info(
                    "[%s] Own skill declares publish: '%s' → '%s'",
                    self.name,
                    mapping.event_type,
                    mapping.topic,
                )

        # Query registry for other agents' topics (for events we don't own)
        agents = await discover_all_agents()
        if agents:
            logger.info(
                "[%s] Found %d agents in registry, scanning for additional topics...",
                self.name,
                len(agents),
            )
            for agent in agents:
                for skill in agent.get("skills", []):
                    for mapping in skill.get("triggered_by_events", []):
                        evt = mapping.get("event_type")
                        topic = mapping.get("topic")
                        if evt and topic and evt not in self.subscribe_topics and evt not in self.publish_topics:
                            self.publish_topics[evt] = topic
                            logger.info(
                                "[%s] Discovered from '%s': can publish '%s' → '%s'",
                                self.name,
                                agent.get("name"),
                                evt,
                                topic,
                            )
                    for mapping in skill.get("produces_events", []):
                        evt = mapping.get("event_type")
                        topic = mapping.get("topic")
                        if evt and topic and evt not in self.subscribe_topics and evt not in self.publish_topics:
                            pass  # Don't auto-subscribe; only relevant for explicit needs

    async def register_with_registry(self) -> bool:
        """Register this agent with the A2A registry."""
        agent_card = self.get_agent_card()
        return await register_agent(agent_card)

    async def startup(self) -> None:
        """Startup sequence: register, discover topics, setup handlers."""
        logger.info("[%s] Starting up...", self.name)
        await self.register_with_registry()
        await self.discover_topics()
        await self.setup_handlers()
        logger.info("[%s] Startup complete", self.name)

    @abstractmethod
    async def setup_handlers(self) -> None:
        """Setup Kafka message handlers. Implement in subclass."""
        pass

    async def publish_event(self, event_type: str, event: Any) -> None:
        """Publish an event to its discovered topic."""
        topic = self.publish_topics.get(event_type)
        if not topic:
            logger.error(
                "[%s] No topic found for event '%s'. Did discovery complete?",
                self.name,
                event_type,
            )
            return

        await self.broker.publish(event.model_dump_json(), topic=topic)
        logger.info("[%s] Published '%s' to '%s'", self.name, event_type, topic)

    async def run(self) -> None:
        """Run the agent."""
        await self.startup()
        await self.broker.start()
        logger.info("[%s] Running and listening for events...", self.name)
