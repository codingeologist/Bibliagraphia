# Bibliagraphia API.
#
# The FastAPI JSON API (app/api.py) only. The UI is the standalone
# React frontend built from frontend/Dockerfile (nginx serving the SPA,
# proxying the JSON routes to this service). The DuckDB graph is built
# from the bundled JSON at image build time.
FROM python:3.12-slim

# Keep the image lean.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install Python dependencies first (better layer caching).
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copy the repo in its real layout so REPO_ROOT (resolved from __file__ in
# bibliagraphia/api.py and bibliagraphia/scripts/build_db.py) points at /app
# and the relative paths (data/, bibliagraphia/scripts/) all resolve.
COPY bibliagraphia/ /app/bibliagraphia/
COPY data/          /app/data/

# Build the DuckDB graph at image time so the container starts fast and
# works with no mounted volume. The DB lands at /app/data/bible.db (the
# REPO_ROOT fallback the API uses when BIBLE_DB_PATH isn't set).
RUN python /app/bibliagraphia/scripts/build_db.py

EXPOSE 8000

# Serve the API + UI. uvicorn is a runtime dep (uvicorn[standard]).
# BIBLE_DB_PATH points at the mounted volume when one is supplied via
# compose; if absent, the image-built /app/data/bible.db is used.
# PORT is injected by Railway (falls back to 8000 for local compose runs).
# Railway sanitises forwarding headers so "*" safe
CMD ["sh", "-c", "BIBLE_DB_PATH=${BIBLE_DB_PATH:-/app/data/bible.db} exec uvicorn bibliagraphia.api:app --proxy-headers --forwarded-allow-ips=*= --host 0.0.0.0 --port ${PORT:-8000} --no-access-log"]
