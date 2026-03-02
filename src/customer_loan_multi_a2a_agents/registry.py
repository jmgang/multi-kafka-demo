"""A2A Registry helpers for agent registration and discovery."""

from __future__ import annotations

import logging
from typing import Any

import httpx

from .config import settings

logger = logging.getLogger(__name__)


async def register_agent(agent_card: dict[str, Any]) -> bool:
    """Register an agent with the local A2A registry."""
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(
                f"{settings.registry_url}/jsonrpc",
                json={
                    "jsonrpc": "2.0",
                    "method": "register_agent",
                    "params": {"agent_card": agent_card},
                    "id": 1,
                },
            )
            response.raise_for_status()
            result = response.json()
            if "error" in result:
                logger.error("Registry error: %s", result["error"])
                return False
            logger.info("Registered agent '%s' with registry", agent_card.get("name"))
            return True
    except httpx.ConnectError:
        logger.warning(
            "Could not connect to registry at %s. "
            "Run 'uv run a2a-registry serve --port %d' first.",
            settings.registry_url,
            settings.registry_port,
        )
        return False
    except Exception as e:
        logger.error("Failed to register agent: %s", e)
        return False


async def discover_agents(query: str | None = None, skill_id: str | None = None) -> list[dict[str, Any]]:
    """Discover agents from the local A2A registry."""
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            params: dict[str, Any] = {}
            if query:
                params["query"] = query
            if skill_id:
                params["skill_id"] = skill_id

            response = await client.post(
                f"{settings.registry_url}/jsonrpc",
                json={
                    "jsonrpc": "2.0",
                    "method": "search_agents",
                    "params": params,
                    "id": 1,
                },
            )
            response.raise_for_status()
            result = response.json()
            if "error" in result:
                logger.error("Registry search error: %s", result["error"])
                return []
            agents = result.get("result", {}).get("agents", [])
            logger.info("Discovered %d agents from registry", len(agents))
            return agents
    except httpx.ConnectError:
        logger.warning("Could not connect to registry at %s", settings.registry_url)
        return []
    except Exception as e:
        logger.error("Failed to discover agents: %s", e)
        return []


async def get_agent_by_skill(skill_id: str) -> dict[str, Any] | None:
    """Find an agent that has a specific skill."""
    logger.info("Discovering agent with skill: %s", skill_id)
    agents = await discover_agents()
    for agent in agents:
        skills = agent.get("skills", [])
        for skill in skills:
            if skill.get("id") == skill_id:
                logger.info(
                    "Found agent '%s' with skill '%s' at %s",
                    agent.get("name"),
                    skill_id,
                    agent.get("url"),
                )
                return agent
    logger.warning("No agent found with skill: %s", skill_id)
    return None


def build_agent_card(
    name: str,
    description: str,
    url: str,
    skills: list[dict[str, Any]],
    version: str = "1.0.0",
) -> dict[str, Any]:
    """Build an A2A-compliant agent card."""
    return {
        "name": name,
        "description": description,
        "version": version,
        "protocol_version": "0.3.0",
        "preferred_transport": "JSONRPC",
        "url": url,
        "skills": skills,
        "capabilities": {
            "streaming": True,
        },
    }
