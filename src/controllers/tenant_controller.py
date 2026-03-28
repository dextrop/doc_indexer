import uuid
import os
import logging
from datetime import datetime
from typing import Optional

import aio_pika
import redis.asyncio as aioredis
from elasticsearch import AsyncElasticsearch
from sqlalchemy.ext.asyncio import AsyncSession

from src.controllers.document_controller import DocumentController
from src.controllers.elastic_controller import ElasticController
from src.controllers.cache_controller import CacheController
from src.utils.db import get_db
from src.models import Tenant
from src.utils.helpers import password_hashing, create_access_token, execute_raw_query
from src.utils.indexer import DocumentIndexer
from src.utils.doc_searcher import DocumentSearch

logger = logging.getLogger(__name__)
SECRET_KEY = os.environ.get("SECRET_KEY", "")


class TenantController:

    # ─────────────────────────────────────────────────────────────────────
    # Auth
    # ─────────────────────────────────────────────────────────────────────

    def register(self, body: dict) -> dict:
        """
        Register a new tenant.
        body: { email, password }
        Returns: { tenant_id, email, token }
        """
        email    = body.get("email", "").strip().lower()
        password = body.get("password", "")
        name     = body.get("name", "").strip() or email.split("@")[0]

        if not email or not password:
            raise ValueError("email and password are required")

        db = next(get_db())
        try:
            existing = execute_raw_query(
                db,
                "SELECT id FROM tenants WHERE email = :email",
                {"email": email},
            )
            if existing:
                raise ValueError("Email already registered")

            tenant_id           = str(uuid.uuid4())
            password_hash, salt = password_hashing(password)
            now                 = datetime.utcnow().isoformat()

            tenant = Tenant(
                tenant_uuid   = tenant_id,
                name          = name,
                email         = email,
                password_hash = password_hash,
                password_salt = salt,
                is_active     = True,
            )
            db.add(tenant)
            db.commit()
            db.refresh(tenant)

            token = create_access_token({"tenant_id": tenant_id, "email": email})
            logger.info(f"Tenant registered: {email} ({tenant_id})")
            return {"tenant_id": tenant_id, "email": email, "token": token}
        finally:
            db.close()

    def login(self, body: dict) -> dict:
        """
        Authenticate a tenant.
        body: { email, password }
        Returns: { tenant_id, email, token }
        """
        email    = body.get("email", "").strip().lower()
        password = body.get("password", "")

        if not email or not password:
            raise ValueError("email and password are required")

        db = next(get_db())
        try:
            rows = execute_raw_query(
                db,
                "SELECT id, tenant_uuid, email, password_hash, password_salt, is_active FROM tenants WHERE email = :email",
                {"email": email},
            )
            if not rows:
                raise PermissionError("Invalid credentials")

            row = rows[0]
            if not row.is_active:
                raise PermissionError("Account is disabled")

            computed_hash, _ = password_hashing(password, salt=row.password_salt)
            if computed_hash != row.password_hash:
                raise PermissionError("Invalid credentials")

            token = create_access_token({"tenant_id": row.tenant_uuid, "email": row.email})
            logger.info(f"Tenant logged in: {email}")
            return {"tenant_id": row.tenant_uuid, "email": row.email, "token": token}
        finally:
            db.close()

    def get(self, tenant_id: str) -> Optional[dict]:
        """
        Fetch tenant profile by id.
        Returns tenant dict or None if not found.
        """
        db = next(get_db())
        try:
            rows = execute_raw_query(
                db,
                "SELECT tenant_uuid, email, created_at, is_active FROM tenants WHERE tenant_uuid = :id",
                {"id": tenant_id},
            )
            if not rows:
                return None
            row = rows[0]
            return {
                "tenant_id":  str(row.tenant_uuid),
                "email":      row.email,
                "created_at": str(row.created_at),
                "is_active":  row.is_active,
            }
        finally:
            db.close()

    # ─────────────────────────────────────────────────────────────────────
    # Document operations
    # All methods are async; clients are injected by the route handler.
    # ─────────────────────────────────────────────────────────────────────

    async def index_document(
        self,
        file_path:  str,
        tenant_id:  str,
        db_session: AsyncSession,
        mq_channel: aio_pika.Channel,
        tags:       Optional[list[str]] = None,
        extra_metadata: Optional[dict]  = None,
    ) -> dict:
        """
        Extract text from file and enqueue for async Elasticsearch indexing.
        Returns: { doc_id, file_name, status, tenant_id }
        """
        indexer = DocumentIndexer(db_session, mq_channel)
        return await indexer.enqueue_file(
            file_path, tenant_id=tenant_id, tags=tags, extra_metadata=extra_metadata
        )

    async def get_document(
        self,
        doc_id:      str,
        tenant_id:   str,
        es_client:   AsyncElasticsearch,
        db_session:  AsyncSession,
        redis_client: Optional[aioredis.Redis] = None,
    ) -> Optional[dict]:
        """
        Fetch a document by ID — checks cache first, then PostgreSQL.
        Returns document dict or None if not found.
        """
        searcher = DocumentController(db_session)
        return await searcher.get_document(doc_id, tenant_id)

    async def search_document(
        self,
        query:       str,
        tenant_id:   str,
        es_client:   AsyncElasticsearch,
        db_session:  AsyncSession,
        redis_client: Optional[aioredis.Redis] = None,
        tags:        Optional[list[str]] = None,
        file_types:  Optional[list[str]] = None,
        date_from:   Optional[str]       = None,
        date_to:     Optional[str]       = None,
        page:        int                 = 1,
        size:        int                 = 10,
        fuzzy:       bool                = True,
    ) -> dict:
        """
        Full-text search scoped to the tenant's Elasticsearch index.
        Supports filters, pagination, fuzzy matching, and Redis caching.
        """
        searcher = DocumentSearch(es_client, db_session, redis_client)
        result = await searcher.search(
            query=query,
            tenant_id=tenant_id,
            tags=tags,
            file_types=file_types,
            date_from=date_from,
            date_to=date_to,
            page=page,
            size=size,
            fuzzy=fuzzy,
        )
        return result

    async def delete_document(
        self,
        doc_id:      str,
        tenant_id:   str,
        es_client:   AsyncElasticsearch,
        db_session:  AsyncSession,
        redis_client: Optional[aioredis.Redis] = None,
    ) -> bool:
        """
        Delete a document from PostgreSQL and Elasticsearch, then clear caches.
        Returns True if deleted, False if not found.
        """
        doc_ctrl = DocumentController(db_session)
        deleted = await doc_ctrl.delete_document(doc_id, tenant_id)
        if deleted:
            await ElasticController(es_client).delete_document(tenant_id, doc_id)
            if redis_client:
                await CacheController(redis_client)._invalidate_search_cache(tenant_id)
        return deleted