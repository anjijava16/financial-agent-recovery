# The model gateway, pinned from PyPI. Build context: repository root.
FROM python:3.13-slim
RUN pip install --no-cache-dir "litellm[proxy]==1.115.0" && useradd --system --uid 10001 --create-home app
COPY deploy/litellm/config.yaml /etc/litellm/config.yaml
USER 10001
EXPOSE 4000
HEALTHCHECK --interval=15s --start-period=60s CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://localhost:4000/health/liveliness', timeout=3)"]
CMD ["litellm", "--config", "/etc/litellm/config.yaml", "--port", "4000"]
