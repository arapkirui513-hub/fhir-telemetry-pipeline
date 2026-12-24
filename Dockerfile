FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Create a dedicated non-root user for container runtime hardening
RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --shell /usr/sbin/nologin --create-home appuser

# Copy package metadata, source code, migrations, and container entrypoints
COPY pyproject.toml README.md alembic.ini asgi.py worker_main.py ./
COPY alembic/ ./alembic/
COPY src/ ./src/

RUN python -m pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir . "uvicorn[standard]>=0.32.0" \
    && chown -R appuser:appgroup /app

USER appuser

EXPOSE 8000

CMD ["uvicorn", "asgi:create_asgi_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
