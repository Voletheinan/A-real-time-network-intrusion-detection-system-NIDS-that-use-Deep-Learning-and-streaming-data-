# syntax=docker/dockerfile:1.7
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
ENV PIP_DEFAULT_TIMEOUT=120

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    netcat-openbsd \
    openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.runtime.txt /tmp/requirements.runtime.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --prefer-binary -r /tmp/requirements.runtime.txt

COPY . /app

CMD ["python", "-m", "serving.api", "--host", "0.0.0.0", "--port", "8000"]
