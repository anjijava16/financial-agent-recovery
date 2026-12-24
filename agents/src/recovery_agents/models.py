"""One place that knows how to reach a model: through the LiteLLM gateway, or directly to a provider."""

from langchain_core.language_models import BaseChatModel

from .settings import Provider, Settings


class ModelConfigurationError(RuntimeError):
    pass


def model_id(provider: Provider, s: Settings) -> str:
    name = {
        "claude": s.claude_model,
        "azure-openai": s.azure_openai_deployment,
        "gpt-oss": s.gpt_oss_model,
    }[provider]
    return f"{provider}/{name}"


def build_model(provider: Provider, profile: str, s: Settings) -> BaseChatModel:
    common = {"timeout": s.model_timeout_seconds, "max_retries": 3}
    if s.model_gateway_url:
        from langchain_openai import ChatOpenAI

        _require("model gateway", MODEL_GATEWAY_KEY=s.model_gateway_key)
        return ChatOpenAI(model=profile, base_url=s.model_gateway_url, api_key=s.model_gateway_key, **common)
    if provider == "claude":
        from langchain_anthropic import ChatAnthropic

        _require(provider, ANTHROPIC_API_KEY=s.anthropic_api_key)
        return ChatAnthropic(model=s.claude_model, api_key=s.anthropic_api_key, max_tokens=8192, **common)
    if provider == "azure-openai":
        from langchain_openai import AzureChatOpenAI

        _require(
            provider,
            AZURE_OPENAI_API_KEY=s.azure_openai_api_key,
            AZURE_OPENAI_ENDPOINT=s.azure_openai_endpoint,
            AZURE_OPENAI_DEPLOYMENT=s.azure_openai_deployment,
            AZURE_OPENAI_API_VERSION=s.azure_openai_api_version,
        )
        return AzureChatOpenAI(
            azure_endpoint=s.azure_openai_endpoint,
            azure_deployment=s.azure_openai_deployment,
            api_version=s.azure_openai_api_version,
            api_key=s.azure_openai_api_key,
            **common,
        )
    # gpt-oss-120b behind any OpenAI-compatible server: vLLM, Azure AI Foundry, Bedrock gateway, ...
    from langchain_openai import ChatOpenAI

    _require(provider, GPT_OSS_BASE_URL=s.gpt_oss_base_url, GPT_OSS_API_KEY=s.gpt_oss_api_key)
    return ChatOpenAI(model=s.gpt_oss_model, base_url=s.gpt_oss_base_url, api_key=s.gpt_oss_api_key, **common)


def _require(provider: str, **values: object) -> None:
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ModelConfigurationError(f"{provider} needs {', '.join(missing)}")
