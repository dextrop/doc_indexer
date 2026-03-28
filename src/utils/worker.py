"""
worker.py

RabbitMQ consumer that listens for document indexing jobs
and writes them into Elasticsearch.

Run with:
    python worker.py

Or via Docker Compose (worker service).
"""

import asyncio
import json
import logging
import os
import signal
import sys
from datetime import datetime

import aio_pika
import redis.asyncio as aioredis
from elasticsearch import AsyncElasticsearch
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
)

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='{"time": "%(asctime)s", "level": "%(levelname)s", "logger": "%(name)s", "message": "%(message)s"}',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("worker")

# ─── Config from environment ───────────────────────────────────────────────────
RABBITMQ_URL      = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
REDIS_URL         = os.getenv("REDIS_URL", "redis://redis:6379/0")
POSTGRES_URL      = os.getenv("POSTGRES_URL", "postgresql+asyncpg://postgres:postgres@postgres:5432/docsearch")

QUEUE_NAME        = "document.index"
DLQ_NAME          = "document.dlq"
EXCHANGE_NAME     = "document.exchange"
PREFETCH_COUNT    = 10    # How many messages to pull at once
MAX_RETRIES       = 3     # Per-message retry attempts before DLQ


# ─── Worker Class ──────────────────────────────────────────────────────────────

class IndexingWorker:
    """
    Consumes messages from RabbitMQ's document.index queue,
    indexes each document into Elasticsearch, and updates
    PostgreSQL status. Failed messages go to the dead letter queue.

    Flow:
        RabbitMQ (document.index)
            → IndexingWorker.process_message()
                → _index_to_elasticsearch()
                → _update_postgres_status()
                → _invalidate_redis_cache()
            → ACK (success) or NACK → DLQ (failure after retries)
    """

    def __init__(self):
        self.es: AsyncElasticsearch = None
        self.redis: aioredis.Redis = None
        self.engine = None
        self.async_session = None
        self.mq_conn: aio_pika.RobustConnection = None
        self.mq_channel: aio_pika.Channel = None
        self._running = True

    # ─────────────────────────────────────────────────────────────────────────
    # Startup & Shutdown
    # ─────────────────────────────────────────────────────────────────────────

    async def start(self):
        """Connect to all services and begin consuming."""
        logger.info("Worker starting up...")

        await self._connect_elasticsearch()
        await self._connect_redis()
        await self._connect_postgres()
        await self._connect_rabbitmq()

        logger.info("All connections established. Waiting for messages...")
        await self._consume()

    async def stop(self):
        """Graceful shutdown — finish in-flight messages then exit."""
        logger.info("Worker shutting down gracefully...")
        self._running = False
        if self.mq_conn:
            await self.mq_conn.close()
        if self.redis:
            await self.redis.close()
        if self.es:
            await self.es.close()
        if self.engine:
            await self.engine.dispose()
        logger.info("Worker stopped.")

    # ─────────────────────────────────────────────────────────────────────────
    # Service Connections (with retry via tenacity)
    # ─────────────────────────────────────────────────────────────────────────

    @retry(
        stop=stop_after_attempt(10),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        retry=retry_if_exception_type(Exception),
    )
    async def _connect_elasticsearch(self):
        self.es = AsyncElasticsearch([ELASTICSEARCH_URL])
        health = await self.es.cluster.health()
        logger.info(f"Elasticsearch connected — cluster: {health['cluster_name']}, status: {health['status']}")

    @retry(
        stop=stop_after_attempt(10),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        retry=retry_if_exception_type(Exception),
    )
    async def _connect_redis(self):
        self.redis = await aioredis.from_url(REDIS_URL, decode_responses=True)
        await self.redis.ping()
        logger.info("Redis connected")

    @retry(
        stop=stop_after_attempt(10),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        retry=retry_if_exception_type(Exception),
    )
    async def _connect_postgres(self):
        self.engine = create_async_engine(POSTGRES_URL, pool_size=5, max_overflow=10)
        self.async_session = sessionmaker(self.engine, class_=AsyncSession, expire_on_commit=False)
        # Test connection
        async with self.async_session() as session:
            await session.execute(text("SELECT 1"))
        logger.info("PostgreSQL connected")

    @retry(
        stop=stop_after_attempt(10),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        retry=retry_if_exception_type(Exception),
    )
    async def _connect_rabbitmq(self):
        self.mq_conn = await aio_pika.connect_robust(RABBITMQ_URL)
        self.mq_channel = await self.mq_conn.channel()

        # Limit how many unacknowledged messages we hold at once
        await self.mq_channel.set_qos(prefetch_count=PREFETCH_COUNT)

        # Declare exchange
        self.exchange = await self.mq_channel.declare_exchange(
            EXCHANGE_NAME,
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )

        # Declare dead letter queue first
        self.dlq = await self.mq_channel.declare_queue(DLQ_NAME, durable=True)

        # Declare main queue with DLQ as dead letter destination
        self.queue = await self.mq_channel.declare_queue(
            QUEUE_NAME,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "",          # default exchange
                "x-dead-letter-routing-key": DLQ_NAME, # route failures to DLQ
            }
        )

        # Bind queue to exchange with wildcard routing key
        await self.queue.bind(self.exchange, routing_key=f"index.*")

        logger.info(f"RabbitMQ connected — listening on queue: {QUEUE_NAME}")

    # ─────────────────────────────────────────────────────────────────────────
    # Consumer Loop
    # ─────────────────────────────────────────────────────────────────────────

    async def _consume(self):
        """Start consuming messages. Runs until stop() is called."""
        async with self.queue.iterator() as queue_iter:
            async for message in queue_iter:
                if not self._running:
                    break
                await self._handle_message(message)

    async def _handle_message(self, message: aio_pika.IncomingMessage):
        """
        Wrap message processing with retry logic.
        ACK on success, NACK (→ DLQ) after MAX_RETRIES failures.
        """
        retry_count = int(message.headers.get("x-retry-count", 0)) if message.headers else 0
        doc_id = "unknown"

        try:
            body = json.loads(message.body.decode())
            doc_id = body.get("doc_id", "unknown")
            tenant_id = body.get("tenant_id", "unknown")

            logger.info(f"[{tenant_id}] Processing doc_id={doc_id} (attempt {retry_count + 1}/{MAX_RETRIES})")

            await self.process_message(body)

            # ✅ Success — acknowledge the message
            await message.ack()
            logger.info(f"[{tenant_id}] ✅ Indexed doc_id={doc_id}")

        except json.JSONDecodeError as e:
            # Bad message format — send straight to DLQ, no retries
            logger.error(f"Invalid JSON in message: {e}")
            await message.nack(requeue=False)

        except Exception as e:
            logger.error(f"Failed to process doc_id={doc_id}: {e}")

            if retry_count < MAX_RETRIES - 1:
                # Re-publish with incremented retry count + exponential backoff
                await self._republish_with_retry(message, body, retry_count)
                await message.ack()  # ACK original so it doesn't re-queue immediately
            else:
                # Max retries exceeded → NACK → RabbitMQ routes to DLQ
                logger.error(f"doc_id={doc_id} failed {MAX_RETRIES} times — sending to DLQ")
                await self._update_postgres_status(
                    doc_id=body.get("doc_id"),
                    tenant_id=body.get("tenant_id"),
                    status="failed",
                    error=str(e)
                )
                await message.nack(requeue=False)

    async def _republish_with_retry(self, message: aio_pika.IncomingMessage, body: dict, retry_count: int):
        """Re-publish a failed message with a delay and incremented retry count."""
        delay = 2 ** retry_count  # 1s, 2s, 4s backoff
        logger.warning(f"Retrying doc_id={body.get('doc_id')} in {delay}s (attempt {retry_count + 2}/{MAX_RETRIES})")
        await asyncio.sleep(delay)

        tenant_id = body.get("tenant_id", "unknown")
        await self.exchange.publish(
            aio_pika.Message(
                body=json.dumps(body).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                content_type="application/json",
                headers={"x-retry-count": retry_count + 1},
            ),
            routing_key=f"index.{tenant_id}",
        )

    # ─────────────────────────────────────────────────────────────────────────
    # Core Processing Logic
    # ─────────────────────────────────────────────────────────────────────────

    async def process_message(self, body: dict):
        """
        Main processing pipeline for a single document message.

        Steps:
            1. Validate required fields
            2. Ensure ES index exists for tenant
            3. Index document into Elasticsearch
            4. Update PostgreSQL status to 'indexed'
            5. Invalidate Redis search cache for tenant
        """
        # 1. Validate
        required = ["doc_id", "tenant_id", "title", "content"]
        missing = [f for f in required if not body.get(f)]
        if missing:
            raise ValueError(f"Missing required fields: {missing}")

        doc_id    = body["doc_id"]
        tenant_id = body["tenant_id"]
        title     = body["title"]
        content   = body["content"]
        tags      = body.get("tags", [])
        file_name = body.get("file_name", title)
        file_size = body.get("file_size", 0)
        file_type = body.get("file_type", "unknown")
        created_at = body.get("created_at", datetime.utcnow().isoformat())

        # 2. Ensure ES index exists for this tenant
        await self._ensure_es_index(tenant_id)

        # 3. Index into Elasticsearch
        await self._index_to_elasticsearch(
            doc_id=doc_id,
            tenant_id=tenant_id,
            title=title,
            content=content,
            tags=tags,
            file_name=file_name,
            file_size=file_size,
            file_type=file_type,
            created_at=created_at,
        )

        # 4. Update PostgreSQL
        await self._update_postgres_status(
            doc_id=doc_id,
            tenant_id=tenant_id,
            status="indexed",
        )

        # 5. Invalidate Redis cache
        await self._invalidate_redis_cache(tenant_id)

    # ─────────────────────────────────────────────────────────────────────────
    # Elasticsearch
    # ─────────────────────────────────────────────────────────────────────────

    def _es_index_name(self, tenant_id: str) -> str:
        return f"documents_{tenant_id.replace('-', '_')}"

    async def _ensure_es_index(self, tenant_id: str):
        """Create the per-tenant ES index if it doesn't already exist."""
        index = self._es_index_name(tenant_id)
        exists = await self.es.indices.exists(index=index)
        if not exists:
            await self.es.indices.create(index=index, body={
                "settings": {
                    "number_of_shards":   3,
                    "number_of_replicas": 1,
                    "refresh_interval":   "1s",
                },
                "mappings": {
                    "properties": {
                        "doc_id":     {"type": "keyword"},
                        "tenant_id":  {"type": "keyword"},
                        "title":      {"type": "text"},
                        "content":    {"type": "text"},
                        "tags":       {"type": "keyword"},
                        "file_name":  {"type": "keyword"},
                        "file_size":  {"type": "long"},
                        "file_type":  {"type": "keyword"},
                        "created_at": {"type": "date"},
                    }
                }
            })
            logger.info(f"Created ES index: {index}")

    async def _index_to_elasticsearch(
        self,
        doc_id: str,
        tenant_id: str,
        title: str,
        content: str,
        tags: list,
        file_name: str,
        file_size: int,
        file_type: str,
        created_at: str,
    ):
        """Write the document to Elasticsearch."""
        index = self._es_index_name(tenant_id)
        await self.es.index(
            index=index,
            id=doc_id,
            document={
                "doc_id":     doc_id,
                "tenant_id":  tenant_id,
                "title":      title,
                "content":    content,
                "tags":       tags,
                "file_name":  file_name,
                "file_size":  file_size,
                "file_type":  file_type,
                "created_at": created_at,
            },
            refresh="wait_for",  # Ensures doc is searchable immediately after index
        )
        logger.info(f"ES indexed: {index}/{doc_id}")

    # ─────────────────────────────────────────────────────────────────────────
    # PostgreSQL
    # ─────────────────────────────────────────────────────────────────────────

    async def _update_postgres_status(
        self,
        doc_id: str,
        tenant_id: str,
        status: str,
        error: str = None,
    ):
        """Update the document's indexing status in PostgreSQL."""
        if not doc_id or not tenant_id:
            return
        try:
            async with self.async_session() as session:
                await session.execute(text("""
                    UPDATE documents
                    SET    status     = :status,
                           updated_at = :updated_at,
                           error_msg  = :error
                    WHERE  doc_uuid  = :doc_uuid
                    AND    tenant_id = (SELECT id FROM tenants WHERE tenant_uuid = :tenant_uuid)
                """), {
                    "status":      status.upper(),
                    "updated_at":  datetime.utcnow(),
                    "error":       error,
                    "doc_uuid":    doc_id,
                    "tenant_uuid": tenant_id,
                })
                await session.commit()
        except Exception as e:
            logger.error(f"PostgreSQL status update failed for doc_id={doc_id}: {e}")

    # ─────────────────────────────────────────────────────────────────────────
    # Redis Cache Invalidation
    # ─────────────────────────────────────────────────────────────────────────

    async def _invalidate_redis_cache(self, tenant_id: str):
        """Clear all search result cache keys for this tenant."""
        if not self.redis:
            return
        try:
            pattern = f"search:{tenant_id}:*"
            keys = await self.redis.keys(pattern)
            if keys:
                await self.redis.delete(*keys)
                logger.info(f"Redis: invalidated {len(keys)} cache keys for tenant {tenant_id}")
        except Exception as e:
            # Non-fatal — log and continue
            logger.warning(f"Redis cache invalidation failed: {e}")


# ─── Entry Point ───────────────────────────────────────────────────────────────

async def main():
    worker = IndexingWorker()

    # Handle SIGTERM and SIGINT for graceful Docker shutdown
    loop = asyncio.get_running_loop()

    def _handle_signal():
        logger.info("Shutdown signal received")
        asyncio.ensure_future(worker.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _handle_signal)

    try:
        await worker.start()
    except Exception as e:
        logger.error(f"Worker crashed: {e}")
        await worker.stop()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())