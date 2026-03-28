"""
indexer.py

Extracts text from any file and enqueues it for async Elasticsearch indexing.
Saves document metadata to PostgreSQL and publishes the payload to RabbitMQ.

Supported file types: see src/utils/extractors.py

Usage:
    indexer = DocumentIndexer(db_session, mq_channel)
    result  = await indexer.enqueue_file("report.pdf", tenant_id="abc-123")
"""

import json
import logging
import uuid
from datetime import datetime
from pathlib import Path
from typing import Optional

import aio_pika
from sqlalchemy.ext.asyncio import AsyncSession

from src.controllers.document_controller import DocumentController
from src.utils.extractors import Extractor

logger = logging.getLogger(__name__)


class DocumentIndexer:
    """
    Extracts text from a file, saves metadata to PostgreSQL,
    and publishes the document payload to RabbitMQ for async ES indexing.

    Returns 202 immediately; worker.py handles the actual Elasticsearch write.
    """

    PREVIEW_LENGTH   = 300
    MAX_CONTENT_LENGTH = 100_000   # ~100 KB of text

    def __init__(
        self,
        db_session:  AsyncSession,
        mq_channel:  Optional[aio_pika.Channel] = None,
    ):
        self.doc_controller = DocumentController(db_session)
        self.mq_channel     = mq_channel

    async def enqueue_file(
        self,
        file_path:      str,
        tenant_id:      str,
        tags:           Optional[list[str]] = None,
        extra_metadata: Optional[dict]      = None,
    ) -> dict:
        """
        Extract text from file, persist metadata, and publish to RabbitMQ.

        Returns:
            { doc_id, file_name, status: 'queued', tenant_id }
        """
        if not self.mq_channel:
            raise RuntimeError("No RabbitMQ channel provided. Pass mq_channel= to DocumentIndexer().")

        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"File not found: {file_path}")

        doc_id    = str(uuid.uuid4())
        file_name = path.name
        file_size = path.stat().st_size
        tags      = tags or []
        now       = datetime.utcnow().isoformat()

        logger.info(f"[{tenant_id}] Extracting text for queue: {file_name}")

        content = Extractor()._extract_text(path)
        if not content.strip():
            raise ValueError(f"No text content extracted from: {file_name}")

        if len(content) > self.MAX_CONTENT_LENGTH:
            content = content[:self.MAX_CONTENT_LENGTH]

        preview = content[:self.PREVIEW_LENGTH].replace("\n", " ").strip()

        await self.doc_controller.create_document(
            doc_id=doc_id,
            tenant_id=tenant_id,
            title=file_name,
            preview=preview,
            tags=tags,
            file_size=file_size,
            file_type=path.suffix.lower().lstrip("."),
            status="queued",
            created_at=now,
        )

        message_body = json.dumps({
            "doc_id":     doc_id,
            "tenant_id":  tenant_id,
            "title":      file_name,
            "content":    content,
            "tags":       tags,
            "file_name":  file_name,
            "file_size":  file_size,
            "file_type":  path.suffix.lower().lstrip("."),
            "created_at": now,
            **(extra_metadata or {}),
        }).encode()

        exchange = await self.mq_channel.get_exchange("document.exchange")
        await exchange.publish(
            aio_pika.Message(
                body=message_body,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                content_type="application/json",
            ),
            routing_key=f"index.{tenant_id}",
        )
        logger.info(f"[{tenant_id}] Published to RabbitMQ: doc_id={doc_id}")

        return {
            "doc_id":    doc_id,
            "file_name": file_name,
            "status":    "queued",
            "tenant_id": tenant_id,
        }

