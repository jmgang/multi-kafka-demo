from pathlib import Path

from pydantic_settings import BaseSettings


class LoanSettings(BaseSettings):
    bootstrap_servers: str = "localhost:9092"
    topic: str = "blackboard.loans"
    group_prefix: str = "loan_blackboard"
    bedrock_model: str = "global.anthropic.claude-sonnet-4-5-20250929-v1:0"
    bedrock_region: str = "us-east-1"
    base_dir: Path = Path(__file__).resolve().parent
    context_corpus: Path = base_dir / "data" / "customer_profiles.txt"
    decision_log: Path = base_dir / "outbox" / "loan_decisions.txt"

    class Config:
        env_prefix = "LOAN_"


settings = LoanSettings()
