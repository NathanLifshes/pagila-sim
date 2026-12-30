FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY profiles ./profiles

RUN pip install --no-cache-dir . && mkdir -p /app/exports

EXPOSE 8080

CMD ["pagila-sim", "serve", "--host", "0.0.0.0", "--port", "8080"]
