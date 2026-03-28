#!/bin/sh
# entrypoint.sh — waits for all dependencies before starting the app

set -e

echo "⏳ Waiting for PostgreSQL..."
while ! nc -z "${POSTGRES_HOST:-postgres}" "${POSTGRES_PORT:-5432}"; do
  sleep 1
done
echo "✅ PostgreSQL is up"

echo "⏳ Waiting for Redis..."
while ! nc -z "${REDIS_HOST:-redis}" "${REDIS_PORT:-6379}"; do
  sleep 1
done
echo "✅ Redis is up"

echo "⏳ Waiting for RabbitMQ..."
while ! nc -z "${RABBITMQ_HOST:-rabbitmq}" "${RABBITMQ_PORT:-5672}"; do
  sleep 1
done
echo "✅ RabbitMQ is up"

echo "⏳ Waiting for Elasticsearch..."
until curl -sf "http://${ELASTICSEARCH_HOST:-elasticsearch}:${ELASTICSEARCH_PORT:-9200}/_cluster/health" > /dev/null 2>&1; do
  sleep 2
done
echo "✅ Elasticsearch is up"

echo "🚀 All services ready — starting FastAPI..."
exec "$@"