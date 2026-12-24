# Build context: repository root. The same image runs every agent, the MCP server and the contract registrar.
FROM python:3.13-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /bin/uv
WORKDIR /app
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1
COPY agents/pyproject.toml agents/uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY agents/src src
RUN uv sync --frozen --no-dev --no-editable

FROM python:3.13-slim
RUN useradd --system --uid 10001 app && install -d -o 10001 /data
WORKDIR /app
COPY --from=build /app/.venv .venv
COPY contracts contracts
COPY governance governance
COPY agents/config config
COPY agents/skills skills
COPY agents/knowledge knowledge
COPY agents/evals evals
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 \
    CONTRACTS_DIR=/app/contracts CONFIG_DIR=/app/config SKILLS_DIR=/app/skills \
    GOVERNANCE_FILE=/app/governance/data.json KNOWLEDGE_DIR=/app/knowledge
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=15s --start-period=40s CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://localhost:8000/health/ready', timeout=3)"]
CMD ["uvicorn", "--factory", "recovery_agents.app:create_app", "--host", "0.0.0.0", "--port", "8000"]
