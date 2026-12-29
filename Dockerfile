FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Create a dedicated non-root user for container runtime hardening
RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --shell /usr/sbin/nologin --create-home appuser

# Install runtime dependencies from pyproject.toml in a cached layer before copying source
COPY pyproject.toml ./
RUN python -c 'import subprocess, sys, tomllib; deps = tomllib.load(open("pyproject.toml", "rb"))["project"]["dependencies"]; subprocess.check_call([sys.executable, "-m", "pip", "install", "--no-cache-dir", "setuptools>=68.0", "wheel", "uvicorn[standard]>=0.32.0", *deps])'

# Copy package metadata, source code, migrations, and container entrypoints
COPY README.md alembic.ini asgi.py worker_main.py ./
COPY alembic/ ./alembic/
COPY src/ ./src/

RUN pip install --no-cache-dir --no-deps --no-build-isolation . \
    && chown -R appuser:appgroup /app

USER appuser

EXPOSE 8000

CMD ["uvicorn", "asgi:create_asgi_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
