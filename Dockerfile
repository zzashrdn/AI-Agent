FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PIPEGUARD_CONFIG=/config/config.yaml

# Run as a non-root user. /data holds the incident database and reports.
RUN useradd --create-home --uid 10001 pipeguard \
    && mkdir -p /data /config \
    && chown pipeguard /data

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY monitor ./monitor

USER pipeguard
WORKDIR /data
VOLUME ["/data"]

CMD ["python", "-m", "monitor", "watch"]
