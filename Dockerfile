# CatalogMesh demo image: platform + demo entrypoint in one container.
# Build from the repository root:  docker build -t catalogmesh .
FROM python:3.11-slim

WORKDIR /app

# Dependency metadata first so the layer survives source-only changes.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

ENV CATALOGMESH_DATABASE_URL=postgresql://catalogmesh:catalogmesh@postgres:5432/catalogmesh \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

# Run the demo as an unprivileged user; it only needs read access to the
# installed package and write access to its own home directory.
RUN groupadd --system appuser \
    && useradd --system --gid appuser --create-home appuser \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

# /health/merchants also exercises the database pool, so a 200 means the
# process is serving and can reach Postgres.
HEALTHCHECK --interval=15s --timeout=5s --start-period=40s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health/merchants', timeout=4)"

# Resets the demo schema, runs all three verticals end-to-end, prints the
# report, then serves /metrics and /health/merchants until stopped.
CMD ["python", "-m", "catalogmesh.demo"]
