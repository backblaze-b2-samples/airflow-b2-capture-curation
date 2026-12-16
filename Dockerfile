# Airflow standalone with this sample's DAG, FFmpeg and the locked Python dependencies.
# Local evaluation only; see the Airflow docs for production deployments.
FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.11.26@sha256:3d868e555f8f1dbc324afa005066cd11e1053fc4743b9808ca8025283e65efa5 /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY capture_curation ./capture_curation
RUN uv sync --frozen --no-dev
ENV PATH=/app/.venv/bin:$PATH \
    AIRFLOW__API__HOST=0.0.0.0

# Run state (Airflow database, upload records) lives in /work/.local, a named volume.
RUN useradd --create-home --uid 50000 curation && mkdir -p /work/.local && chown -R curation /work
USER curation
WORKDIR /work
EXPOSE 8080
ENTRYPOINT ["b2-capture-curation"]
