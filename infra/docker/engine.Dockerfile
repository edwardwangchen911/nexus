ARG NEXUS_ENGINE_BASE_IMAGE=python:3.12-slim@sha256:2c941e860699f878900b0edc2403613c234d4b32eda3cc9fa7036991a2a63c4a
FROM ${NEXUS_ENGINE_BASE_IMAGE}

LABEL org.nexus.bark-sec-contract="v1"

WORKDIR /app
COPY infra/docker/uv-requirements.txt /tmp/uv-requirements.txt
RUN python -m pip install --no-cache-dir --require-hashes -r /tmp/uv-requirements.txt \
    && rm /tmp/uv-requirements.txt
COPY pyproject.toml uv.lock ./
COPY engine/pyproject.toml engine/pyproject.toml
COPY integrations/fosun_gateway/pyproject.toml integrations/fosun_gateway/pyproject.toml
COPY contracts/strategy contracts/strategy
COPY contracts/agent contracts/agent
COPY engine/src engine/src
ARG NEXUS_RESEARCH_MAINTENANCE=false
RUN case "$NEXUS_RESEARCH_MAINTENANCE" in true) sed -i "s/^IMAGE_MAINTENANCE = False$/IMAGE_MAINTENANCE = True/" engine/src/nexus/agents/research_maintenance.py ;; false) ;; *) exit 2 ;; esac
COPY engine/alembic.ini engine/alembic.ini
COPY engine/alembic engine/alembic
# Dedicated local workers run as the owner of their mounted private config.
# Source archives may preserve a restrictive host umask; code is not secret.
RUN uv sync --frozen --no-dev --package nexus-engine \
    && groupadd --system nexus \
    && useradd --system --gid nexus --home-dir /app --shell /usr/sbin/nologin nexus \
    && chown --recursive nexus:nexus /app \
    && chmod --recursive a+rX engine/src engine/alembic contracts \
    && chmod a+r engine/alembic.ini

ENV PATH="/app/.venv/bin:$PATH"
USER nexus
CMD ["nexus-engine-api"]
