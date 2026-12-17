FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY config ./config
RUN pip install --no-cache-dir ".[oracle]"
ENV I360_PIPELINES_FILE=/app/config/pipelines.yml \
    I360_SCHEMA_REGISTRY_FILE=/app/config/schema_registry.yml \
    I360_STORE_URL=sqlite:////data/integration360.db
VOLUME ["/data"]
EXPOSE 8080
USER 1001
CMD ["integration360", "serve", "--port", "8080"]
