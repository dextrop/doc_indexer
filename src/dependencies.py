"""
dependencies.py

FastAPI lifespan (startup/shutdown) and per-request dependency injectors
for async Elasticsearch, Redis, RabbitMQ, and PostgreSQL connections.
"""

import os
import logging
from contextlib import asynccontextmanager

import aio_pika
import redis.asyncio as aioredis
from elasticsearch import AsyncElasticsearch
from fastapi import FastAPI, Request
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

logger = logging.getLogger(__name__)

POSTGRES_URL      = os.getenv("POSTGRES_URL",      "postgresql+asyncpg://docsearch_user:QZAx5uTz@postgres:5432/docsearch")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
REDIS_URL         = os.getenv("REDIS_URL",         "redis://redis:6379/0")
RABBITMQ_URL      = os.getenv("RABBITMQ_URL",      "amqp://guest:guest@rabbitmq:5672/")

_async_engine = create_async_engine(POSTGRES_URL, pool_size=10, max_overflow=20, pool_pre_ping=True)
_AsyncSessionFactory = sessionmaker(_async_engine, class_=AsyncSession, expire_on_commit=False)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open all async service connections on startup; close them on shutdown."""
    logger.info("Starting up — connecting to services...")

    app.state.es    = AsyncElasticsearch([ELASTICSEARCH_URL])
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)

    mq_conn              = await aio_pika.connect_robust(RABBITMQ_URL)
    app.state.mq_conn    = mq_conn
    app.state.mq_channel = await mq_conn.channel()

    logger.info("All service connections established.")
    yield

    logger.info("Shutting down — closing service connections...")
    await app.state.es.close()
    await app.state.redis.aclose()
    await app.state.mq_conn.close()


# ── Per-request dependency injectors ─────────────────────────────────────────

async def get_async_db():
    """Yield an async SQLAlchemy session, closing it after the request."""
    async with _AsyncSessionFactory() as session:
        yield session


async def get_es(request: Request) -> AsyncElasticsearch:
    return request.app.state.es


async def get_redis(request: Request) -> aioredis.Redis:
    return request.app.state.redis


async def get_mq_channel(request: Request) -> aio_pika.Channel:
    return request.app.state.mq_channel
