"""
elastic_controller.py

Reusable Elasticsearch controller — tenant-scoped index management and document CRUD.
Import and use this wherever ES operations are needed.

Usage:
    ec = ElasticController(es_client)
    await ec.ensure_index("tenant-123")
    await ec.index_document("tenant-123", doc_id, {"title": ..., "content": ...})
    doc  = await ec.get_document("tenant-123", doc_id)
    ok   = await ec.delete_document("tenant-123", doc_id)
    resp = await ec.search("tenant-123", body={...})
"""

import logging
from typing import Optional

from elasticsearch import AsyncElasticsearch

logger = logging.getLogger(__name__)

_INDEX_SETTINGS = {
    "number_of_shards":   3,
    "number_of_replicas": 1,
    "refresh_interval":   "1s",
}

_INDEX_MAPPINGS = {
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


class ElasticController:
    """
    Thin wrapper around AsyncElasticsearch scoped to per-tenant indices.
    Index naming convention: documents_{tenant_id}  (hyphens replaced with underscores)
    """

    def __init__(self, es_client: AsyncElasticsearch):
        self.es = es_client

    @staticmethod
    def index_name(tenant_id: str) -> str:
        return f"documents_{tenant_id.replace('-', '_')}"

    async def ensure_index(self, tenant_id: str) -> None:
        """Create the tenant's ES index with standard mapping if it doesn't exist."""
        index = self.index_name(tenant_id)
        if not await self.es.indices.exists(index=index):
            await self.es.indices.create(index=index, body={
                "settings": _INDEX_SETTINGS,
                "mappings": _INDEX_MAPPINGS,
            })
            logger.info(f"Created ES index: {index}")

    async def index_document(self, tenant_id: str, doc_id: str, body: dict) -> None:
        """Upsert a document into the tenant's index."""
        index = self.index_name(tenant_id)
        await self.es.index(index=index, id=doc_id, body=body)
        logger.info(f"[{tenant_id}] Indexed doc_id={doc_id}")

    async def get_document(self, tenant_id: str, doc_id: str) -> Optional[dict]:
        """Fetch a single document by ID. Returns None if not found."""
        index = self.index_name(tenant_id)
        try:
            response = await self.es.get(index=index, id=doc_id)
            return response["_source"]
        except Exception as e:
            if "not_found" in str(e).lower() or "404" in str(e):
                return None
            raise

    async def delete_document(self, tenant_id: str, doc_id: str) -> bool:
        """
        Delete a document from the tenant's index.
        Returns True if deleted, False if not found.
        """
        index = self.index_name(tenant_id)
        try:
            await self.es.delete(index=index, id=doc_id)
            logger.info(f"[{tenant_id}] Deleted doc_id={doc_id}")
            return True
        except Exception as e:
            if "not_found" in str(e).lower() or "404" in str(e):
                return False
            raise

    async def search(self, tenant_id: str, body: dict) -> dict:
        """
        Execute a search against the tenant's index.
        Returns an empty result structure if the index doesn't exist yet.
        """
        index = self.index_name(tenant_id)
        try:
            return await self.es.search(index=index, body=body)
        except Exception as e:
            if "index_not_found" in str(e):
                logger.warning(f"[{tenant_id}] Index not found: {index}")
                return {"hits": {"hits": [], "total": {"value": 0}}, "took": 0}
            raise
