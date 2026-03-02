from __future__ import annotations

import random
from pathlib import Path
from typing import Dict, List

from .config import settings

_profiles_cache: dict[str, str] = {}

DEFAULT_REQUESTS = [
    "identity_verification",
    "income_documents",
    "recent_transactions",
    "collateral_details",
]


def _normalize_customer_id(value: str) -> str:
    return value.strip().lower().replace("_", "-")


def _load_profiles() -> dict[str, str]:
    path = settings.context_corpus
    if not path.exists():
        return {}
    profiles: dict[str, str] = {}
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        if "|" in line:
            key, value = line.split("|", 1)
            profiles[_normalize_customer_id(key)] = value.strip()
        else:
            profiles[f"profile-{len(profiles) + 1}"] = line.strip()
    return profiles


def _ensure_profiles_loaded() -> None:
    if not _profiles_cache:
        _profiles_cache.update(_load_profiles())


def lookup_context(customer_id: str) -> list[str]:
    profile = get_profile(customer_id)
    if profile:
        return [profile]
    # fallback: random sample for demo variety
    _ensure_profiles_loaded()
    if not _profiles_cache:
        return []
    sample = random.choice(list(_profiles_cache.values()))
    return [sample]


def get_profile(customer_id: str) -> str | None:
    _ensure_profiles_loaded()
    normalized = _normalize_customer_id(customer_id)
    return _profiles_cache.get(normalized)


def derive_request_queue(customer_id: str, initial: list[str] | None = None) -> list[str]:
    profile = (get_profile(customer_id) or "").lower()
    queue: list[str] = []
    if initial:
        queue.extend(initial)
    if not queue:
        queue.extend(_requests_from_profile(profile))
    if not queue:
        queue.extend(DEFAULT_REQUESTS)
    return _dedupe(queue)


def _requests_from_profile(profile: str) -> list[str]:
    requests: list[str] = []
    if not profile:
        return requests
    if "dispute" in profile:
        requests.extend(["merchant_dispute_history", "recent_transactions"])
    if "high-value" in profile or "gold" in profile:
        requests.extend(["recent_transactions", "collateral_details"])
    if "traveler" in profile:
        requests.append("travel_history_verification")
    if "verification" in profile or "cvv" in profile:
        requests.append("identity_verification")
    if "merchant" in profile and "dispute" not in requests:
        requests.append("merchant_dispute_history")
    return requests


def _dedupe(values: List[str]) -> List[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        if value and value not in seen:
            seen.add(value)
            result.append(value)
    return result
