"""Multi-Agent A2A Demo: True multi-agent collaboration with 3 A2A agents.

This module demonstrates the A2A protocol for multi-agent collaboration:
- RiskAssessorAgent: Evaluates financial risk (APPROVE/DENY + score)
- CreditCheckAgent: Evaluates creditworthiness (APPROVE/DENY + rating)
- LoanDecisionAgent: Orchestrates via 2 A2A calls, makes final decision

Flow:
  Client ──HTTP──► LoanDecisionAgent ══A2A══► RiskAssessorAgent
                                     ══A2A══► CreditCheckAgent
"""

from __future__ import annotations

__all__ = [
    "settings",
    "register_agent",
    "discover_agents",
    "get_agent_by_skill",
    "build_agent_card",
]

from .config import settings
from .registry import (
    build_agent_card,
    discover_agents,
    get_agent_by_skill,
    register_agent,
)
