FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TELEMETRY_OPS_DB=/app/data/telemetry_bitemporal.duckdb

WORKDIR /app

COPY pyproject.toml README.md CHANGELOG.md ./
COPY protos/ ./protos/
COPY src/ ./src/
COPY docs/ ./docs/
COPY scripts/ ./scripts/

RUN pip install --no-cache-dir . \
    && useradd --create-home --shell /bin/bash appuser \
    && mkdir -p /app/data /app/logs \
    && chown -R appuser:appuser /app

USER appuser

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD python -c "import telemetry_ops; print(telemetry_ops.__version__)"

CMD ["python", "-m", "telemetry_ops.mcp_server"]
