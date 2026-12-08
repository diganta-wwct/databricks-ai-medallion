# ============================================================================
# Dockerfile for local execution of the AI-assisted medallion pipeline.
# NOTE on the filename: the Databricks workspace-files API forces an extension
# on extensionless files, so this Dockerfile is stored as "Dockerfile.py".
# It is a standard Dockerfile — docker-compose.yml points at it explicitly
# (build.dockerfile) so no rename is needed.  When you clone this repo from
# git you may rename it to plain "Dockerfile" if you prefer; both work as
# long as the reference matches.
# ============================================================================

FROM python:3.11-slim

# PySpark needs a JVM; slim images ship none.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /opt/medallion

# Dependencies first (layer caching)
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Application source
COPY . /opt/medallion

# Build-time warmup: resolve the Delta Lake jars into the image's ivy cache so
# container RUNTIME never needs to download them (network-free start).
RUN python -c "from src.common.spark_utils import warm_local_spark; warm_local_spark()"

RUN mkdir -p data artifacts logs

# Default: full pipeline in local (filesystem-Delta) mode.
# OPENAI_API_KEY is injected at runtime via docker compose (.env) — never baked in.
ENTRYPOINT ["python", "-m", "src.pipeline.orchestrator"]
CMD ["run", "--env", "local"]
