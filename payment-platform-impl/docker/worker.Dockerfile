# QoS worker service image.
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
COPY worker/ worker/
COPY db/ db/
COPY shared/ shared/
RUN chown -R appuser:appuser /app
USER appuser
CMD ["python", "-m", "worker.consumer"]
