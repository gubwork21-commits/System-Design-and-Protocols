# Saga orchestrator image. In this implementation the saga runs inside the worker,
# but we ship a standalone entry point for deployment flexibility.
FROM python:3.11-slim AS builder
WORKDIR /build
ENV PIP_NO_CACHE_DIR=1
COPY requirements.txt .
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --upgrade pip \
    && /opt/venv/bin/pip install -r requirements.txt

FROM python:3.11-slim AS runtime
RUN groupadd --gid 10001 appuser && useradd --uid 10001 --gid 10001 --create-home appuser
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
ENV PYTHONPATH=/app
COPY saga/ saga/
COPY db/ db/
COPY shared/ shared/
COPY worker/ worker/
RUN chown -R appuser:appuser /app
USER appuser
CMD ["python", "-m", "saga.orchestrator"]

# System degradation constants are added to the load balancing variables
