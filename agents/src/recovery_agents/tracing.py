"""Arize Phoenix tracing. Model calls, sub-agents and graph nodes appear as spans under the Kafka event
that triggered them, and the trace continues across agents through the traceparent header."""

from .settings import Settings


def configure_tracing(s: Settings):
    if not s.phoenix_collector_endpoint:
        return None
    from openinference.instrumentation.langchain import LangChainInstrumentor
    from phoenix.otel import register

    provider = register(
        project_name=s.phoenix_project_name,
        endpoint=s.phoenix_collector_endpoint,
        protocol="http/protobuf",
        headers={"authorization": f"Bearer {s.phoenix_api_key.get_secret_value()}"} if s.phoenix_api_key else None,
        batch=True,
        set_global_tracer_provider=True,
        verbose=False,
    )
    LangChainInstrumentor().instrument(tracer_provider=provider)
    return provider
