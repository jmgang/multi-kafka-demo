"""Configuration for the multi-agent A2A demo."""

from __future__ import annotations

from pydantic_settings import BaseSettings


class MultiA2ASettings(BaseSettings):
    """Settings for the multi-agent A2A demo."""

    risk_assessor_port: int = 9201
    loan_decision_port: int = 9202
    credit_check_port: int = 9203
    registry_port: int = 9100
    host: str = "127.0.0.1"

    @property
    def risk_assessor_url(self) -> str:
        return f"http://{self.host}:{self.risk_assessor_port}"

    @property
    def loan_decision_url(self) -> str:
        return f"http://{self.host}:{self.loan_decision_port}"

    @property
    def credit_check_url(self) -> str:
        return f"http://{self.host}:{self.credit_check_port}"

    @property
    def registry_url(self) -> str:
        return f"http://{self.host}:{self.registry_port}"

    class Config:
        env_prefix = "MULTI_A2A_"


settings = MultiA2ASettings()
