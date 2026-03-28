"""
document_controller.py

PostgreSQL operations for documents — create, get, delete.
Used by DocumentIndexer (create) and DocumentSearch (get/delete).
"""

import json
import logging
from typing import Optional

from sqlalchemy import text, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.document import Document
from src.models.tenant import Tenant
from src.utils.constants import DocumentStatus

logger = logging.getLogger(__name__)


class DocumentController:
    """
    Handles all PostgreSQL operations for the documents table.

    Usage:
        doc_ctrl = DocumentController(db_session)
        await doc_ctrl.create_document(doc_id="...", tenant_id="...", ...)
        doc  = await doc_ctrl.get_document(doc_id="...", tenant_id="...")
        ok   = await doc_ctrl.delete_document(doc_id="...", tenant_id="...")
    """

    def __init__(self, db: AsyncSession):
        self.db = db

    async def _resolve_tenant_pk(self, tenant_uuid: str) -> int:
        """Return the integer PK for a tenant given their UUID."""
        result = await self.db.execute(
            select(Tenant.id).where(Tenant.tenant_uuid == tenant_uuid)
        )
        pk = result.scalar_one_or_none()
        if pk is None:
            raise ValueError(f"Tenant not found: {tenant_uuid}")
        return pk

    async def create_document(
        self,
        doc_id:     str,
        tenant_id:  str,
        title:      str,
        preview:    str,
        tags:       list,
        file_size:  int,
        file_type:  str,
        status:     str,
        created_at: str,
    ) -> None:
        """
        Insert a document row into PostgreSQL using the ORM.
        On conflict (same doc_uuid) updates the status only.
        """
        try:
            tenant_pk = await self._resolve_tenant_pk(tenant_id)

            # Check for existing document with same doc_uuid
            result = await self.db.execute(
                select(Document).where(Document.doc_uuid == doc_id)
            )
            existing = result.scalar_one_or_none()

            if existing:
                existing.status = DocumentStatus(status.upper())
                await self.db.commit()
                await self.db.refresh(existing)
            else:
                doc = Document(
                    doc_uuid        = doc_id,
                    tenant_id       = tenant_pk,
                    title           = title,
                    file_name       = title,
                    content_preview = preview,
                    tags            = json.dumps(tags) if isinstance(tags, list) else tags,
                    file_size       = file_size,
                    file_type       = file_type,
                    status          = DocumentStatus(status.upper()),
                )
                self.db.add(doc)
                await self.db.commit()
                await self.db.refresh(doc)

            logger.info(f"[{tenant_id}] Saved document to PostgreSQL: doc_id={doc_id}")
        except Exception as e:
            logger.error(f"PostgreSQL create_document failed: {e}")
            raise

    async def get_document(self, doc_id: str, tenant_id: str) -> Optional[dict]:
        """
        Fetch a document row by doc_uuid scoped to the tenant.
        Returns a dict of the row or None if not found.
        """
        try:
            tenant_pk = await self._resolve_tenant_pk(tenant_id)
            result = await self.db.execute(
                select(Document).where(
                    Document.doc_uuid == doc_id,
                    Document.tenant_id == tenant_pk,
                )
            )
            doc = result.scalar_one_or_none()
            if doc is None:
                return None
            return {
                "doc_id":          doc.doc_uuid,
                "tenant_id":       tenant_id,
                "title":           doc.title,
                "file_name":       doc.file_name,
                "content_preview": doc.content_preview,
                "tags":            json.loads(doc.tags or "[]"),
                "file_size":       doc.file_size,
                "file_type":       doc.file_type,
                "status":          doc.status.value if doc.status else None,
                "created_at":      str(doc.created_at),
            }
        except Exception as e:
            logger.error(f"PostgreSQL get_document failed: {e}")
            raise

    async def delete_document(self, doc_id: str, tenant_id: str) -> bool:
        """
        Delete a document row scoped to the tenant.
        Returns True if a row was deleted, False if not found.
        """
        try:
            tenant_pk = await self._resolve_tenant_pk(tenant_id)
            result = await self.db.execute(
                select(Document).where(
                    Document.doc_uuid == doc_id,
                    Document.tenant_id == tenant_pk,
                )
            )
            doc = result.scalar_one_or_none()
            if doc is None:
                return False
            await self.db.delete(doc)
            await self.db.commit()
            logger.info(f"[{tenant_id}] Deleted document from PostgreSQL: doc_id={doc_id}")
            return True
        except Exception as e:
            logger.error(f"PostgreSQL delete_document failed: {e}")
            raise
