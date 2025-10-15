# Multi-stage Dockerfile

# Build stage - Install dependencies and compile if needed
FROM python:3.11-slim as builder

# Set build arguments
ARG BUILD_ENV=production
ARG SPARK_VERSION=3.4.1
ARG HADOOP_VERSION=3

# Set environment variables for build
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Install system dependencies required for building Python packages
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

# Create virtual environment
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Copy requirements first for better Docker layer caching
COPY requirements.txt /tmp/requirements.txt
COPY requirements-dev.txt /tmp/requirements-dev.txt

# Install Python dependencies
RUN pip install --upgrade pip setuptools wheel && \
    pip install -r /tmp/requirements.txt && \
    if [ "$BUILD_ENV" = "development" ]; then \
        pip install -r /tmp/requirements-dev.txt; \
    fi

# Runtime stage - Minimal image for production
FROM python:3.11-slim as runtime

# Set runtime arguments
ARG APP_USER=appuser
ARG APP_GROUP=appgroup
ARG APP_UID=10001
ARG APP_GID=10001

# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH="/app/src:$PYTHONPATH" \
    PATH="/opt/venv/bin:$PATH" \
    APP_HOME="/app" \
    ENVIRONMENT="production"

# Install runtime system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    # Required for Azure SDK and HTTP clients
    ca-certificates \
    curl \
    # Required for Java (Spark dependency)
    openjdk-11-jre-headless \
    # Process monitoring
    procps \
    # Network utilities for debugging
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/* && \
    apt-get clean

# Create non-root user for security
RUN groupadd --gid $APP_GID $APP_GROUP && \
    useradd --uid $APP_UID --gid $APP_GID --create-home --shell /bin/bash $APP_USER

# Copy virtual environment from builder stage
COPY --from=builder /opt/venv /opt/venv

# Create application directory structure
RUN mkdir -p $APP_HOME/src \
             $APP_HOME/logs \
             $APP_HOME/data \
             $APP_HOME/config \
             $APP_HOME/scripts && \
    chown -R $APP_USER:$APP_GROUP $APP_HOME

# Copy application code
COPY --chown=$APP_USER:$APP_GROUP src/ $APP_HOME/src/
COPY --chown=$APP_USER:$APP_GROUP scripts/ $APP_HOME/scripts/
COPY --chown=$APP_USER:$APP_GROUP config/ $APP_HOME/config/

# Copy entrypoint and health check scripts
COPY --chown=$APP_USER:$APP_GROUP infrastructure/docker/entrypoint.sh $APP_HOME/entrypoint.sh
COPY --chown=$APP_USER:$APP_GROUP infrastructure/docker/healthcheck.sh $APP_HOME/healthcheck.sh

# Make scripts executable
RUN chmod +x $APP_HOME/entrypoint.sh $APP_HOME/healthcheck.sh

# Switch to non-root user
USER $APP_USER
WORKDIR $APP_HOME

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD $APP_HOME/healthcheck.sh

# Expose port for monitoring/health checks
EXPOSE 8080

# Set default entrypoint
ENTRYPOINT ["./entrypoint.sh"]

# Default command - can be overridden
CMD ["python", "-m", "src.pipelines.main_pipeline"]

# Add labels for better container management
LABEL \
    org.opencontainers.image.title="BEES Brewery Data Pipeline" \
    org.opencontainers.image.description="Medallion architecture pipeline for brewery data processing" \
    org.opencontainers.image.version="1.0.0" \
    org.opencontainers.image.created="$(date -u +'%Y-%m-%dT%H:%M:%SZ')" \
    org.opencontainers.image.authors="EvangelinoFranca" \
    org.opencontainers.image.source="https://github.com/EvangelinoFranca/CaseBeesAmbev" \
    org.opencontainers.image.licenses="MIT" \
    maintainer="evangelino.franca@email.com"
