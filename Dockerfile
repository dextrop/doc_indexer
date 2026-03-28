# ─── Base Image ────────────────────────────────────────────────────────────────
# Using the same Python version as your original
FROM python:3.9-slim

# Set the working directory in the container
WORKDIR /app

# ─── System Dependencies ───────────────────────────────────────────────────────
# Added curl  → needed to health-check Elasticsearch from inside the container
# Added libpq-dev → needed by psycopg2 (PostgreSQL driver) at build time
# Kept netcat-openbsd → you were already using this for waiting on Postgres
RUN apt-get update && apt-get install -y --no-install-recommends \
    netcat-openbsd \
    curl \
    libpq-dev \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# ─── Python Dependencies ───────────────────────────────────────────────────────
# Copy everything (same as your original COPY . .)
COPY . .

# Upgrade pip and install all requirements
# --no-cache-dir keeps the image size small
RUN pip install --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# ─── Entrypoint Script ─────────────────────────────────────────────────────────
# Make sure the entrypoint script is executable (kept from your original)
RUN chmod +x /app/entrypoint.sh

# ─── Port ──────────────────────────────────────────────────────────────────────
EXPOSE 8080

# ─── Startup ───────────────────────────────────────────────────────────────────
# Delegating to entrypoint.sh (same as your original approach)
# entrypoint.sh should call uvicorn after waiting for dependencies
ENTRYPOINT ["/app/entrypoint.sh"]
