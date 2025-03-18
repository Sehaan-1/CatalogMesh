# CatalogMesh demo image: platform + demo entrypoint in one container.
# Build from the repository root:  docker build -t catalogmesh .
FROM python:3.11-slim

WORKDIR /app

# Dependency metadata first so the layer survives source-only changes.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

ENV CATALOGMESH_DATABASE_URL=postgresql://catalogmesh:catalogmesh@postgres:5432/catalogmesh \
    PYTHONUNBUFFERED=1

EXPOSE 8000

# Resets the demo schema, runs all three verticals end-to-end, prints the
# report, then serves /metrics and /health/merchants until stopped.
CMD ["python", "-m", "catalogmesh.demo"]
