FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install dependencies first, from pyproject.toml only, so this layer is
# cached and code changes don't reinstall everything.
COPY pyproject.toml ./
RUN python -c "import tomllib; print('\n'.join(tomllib.load(open('pyproject.toml','rb'))['project']['dependencies']))" > /tmp/requirements.txt \
 && pip install -r /tmp/requirements.txt

COPY app ./app
COPY migrations ./migrations
COPY seed/seed.py ./seed/seed.py

RUN useradd --create-home --uid 10001 appuser
USER appuser

EXPOSE 8000
# Shell form so WEB_CONCURRENCY and LOG_LEVEL can be set at run time.
# Access logs are off: one log line per request costs measurable throughput
# under load; errors are still logged.
CMD exec uvicorn app.main:app --host 0.0.0.0 --port 8000 \
    --workers "${WEB_CONCURRENCY:-4}" --log-level "${LOG_LEVEL:-info}" --no-access-log
