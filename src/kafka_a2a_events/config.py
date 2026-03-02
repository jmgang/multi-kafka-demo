"""Configuration for the Kafka-enhanced A2A demo."""

from __future__ import annotations

from pydantic_settings import BaseSettings


class KafkaA2ASettings(BaseSettings):
    """Settings for Kafka A2A integration."""

    kafka_bootstrap_servers: str = "localhost:9092"
    registry_url: str = "http://127.0.0.1:9100"

    # Agent ports (for agent card URLs - required by A2A registry)
    risk_assessor_port: int = 9300
    credit_check_port: int = 9301
    loan_decision_port: int = 9302

    class Config:
        env_prefix = "KAFKA_A2A_"


settings = KafkaA2ASettings()
