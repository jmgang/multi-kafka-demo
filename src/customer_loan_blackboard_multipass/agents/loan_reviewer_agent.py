from langchain.agents import create_agent
from langchain_aws import ChatBedrockConverse

from ..core.config import settings

LOAN_REVIEW_PROMPT = (
    "You are LoanReviewerAgent."
    " Investigate each loan file, weigh the verified context and prior investigator notes,"
    " and either finalize a lending decision or request the next highest-priority evidence."
    " Be explicit about risk factors and cite the data that influenced you."
)


def build_loan_reviewer_agent(middleware):
    model = ChatBedrockConverse(
        model=settings.bedrock_model,
        region_name=settings.bedrock_region,
        temperature=0,
        max_tokens=400,
    )
    return create_agent(
        model=model,
        tools=[],
        system_prompt=LOAN_REVIEW_PROMPT,
        middleware=[middleware],
    )
