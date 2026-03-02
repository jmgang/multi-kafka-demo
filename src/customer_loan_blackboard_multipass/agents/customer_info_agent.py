from langchain.agents import create_agent
from langchain_aws import ChatBedrockConverse

from ..core.config import settings

CUSTOMER_INFO_PROMPT = (
    "You are CustomerInfoRetriever."
    " Investigate loan applicants, gather the specific missing data requested,"
    " and summarize findings with bullet points and remaining gaps."
    " If a particular data request is highlighted, focus on retrieving that evidence."
)


def build_customer_info_agent(middleware):
    model = ChatBedrockConverse(
        model=settings.bedrock_model,
        region_name=settings.bedrock_region,
        temperature=0,
        max_tokens=400,
    )
    return create_agent(
        model=model,
        tools=[],
        system_prompt=CUSTOMER_INFO_PROMPT,
        middleware=[middleware],
    )
