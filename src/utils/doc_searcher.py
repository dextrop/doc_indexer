"""
doc_searcher.py

Searches documents in Elasticsearch for a given tenant, with Redis caching,
filters, fuzzy matching, and highlighted snippets.

Usage:
    searcher = DocumentSearch(es_client, redis_client)

    # Basic
    result = await searcher.search("invoice Q3", tenant_id="abc-123")

    # Advanced
    result = await searcher.search(
        query      = "quarterly revenue",
        tenant_id  = "abc-123",
        tags       = ["finance"],
        file_types = ["pdf", "xlsx"],
        date_from  = "2024-01-01",
        date_to    = "2024-12-31",
        page       = 1,
        size       = 20,
        fuzzy      = True,
    )

    # Fetch one doc by ID
    doc = await searcher.get_document("doc-uuid", tenant_id="abc-123")

    # Delete a doc from the index
    deleted = await searcher.delete_document("doc-uuid", tenant_id="abc-123")
"""

import json
import logging
import os
from typing import Optional

import redis.asyncio as aioredis
from elasticsearch import AsyncElasticsearch
from sqlalchemy.ext.asyncio import AsyncSession

from src.controllers.cache_controller import CacheController
from src.controllers.document_controller import DocumentController
from src.controllers.elastic_controller import ElasticController
from src.utils.dataclass import SearchResult, SearchHit

logger = logging.getLogger(__name__)

CACHE_TTL_SEARCH = int(os.getenv("CACHE_TTL_SEARCH", "300"))   # 5 min
CACHE_TTL_DOC    = int(os.getenv("CACHE_TTL_DOC",    "600"))   # 10 min


class DocumentSearch:
    """
    Searches documents scoped to a single tenant's Elasticsearch index.

    Constructor args:
        es_client    (AsyncElasticsearch) — required
        db_session   (AsyncSession)       — required
        redis_client (aioredis.Redis)     — optional; disables caching if None
    """

    PREVIEW_CHARS  = 300
    FRAGMENT_SIZE  = 150
    FRAGMENT_COUNT = 3
    MAX_PAGE_SIZE  = 100

    def __init__(
        self,
        es_client:    AsyncElasticsearch,
        db_session:   AsyncSession,
        redis_client: Optional[aioredis.Redis] = None,
    ):
        self.es_controller   = ElasticController(es_client)
        self.doc_controller  = DocumentController(db_session)
        self.cache_controller = CacheController(redis_client)

    # ──────────────────────────────────────────────────────────────────────────
    # search()
    # ──────────────────────────────────────────────────────────────────────────

    async def search(
        self,
        query:      str,
        tenant_id:  str,
        *,
        tags:       Optional[list[str]] = None,
        file_types: Optional[list[str]] = None,
        date_from:  Optional[str]       = None,
        date_to:    Optional[str]       = None,
        page:       int                 = 1,
        size:       int                 = 10,
        fuzzy:      bool                = True,
        use_cache:  bool                = True,
    ) -> SearchResult:
        """
        Full-text search across title (^3), tags (^2), and content (^1).

        Args:
            query      : text to search
            tenant_id  : scopes search to this tenant's index only
            tags       : filter — docs must have ALL these tags
            file_types : filter — e.g. ["pdf", "docx"]
            date_from  : filter — ISO date "2024-01-01"
            date_to    : filter — ISO date "2024-12-31"
            page       : 1-based page number
            size       : results per page (max 100)
            fuzzy      : enable AUTO fuzziness for typo tolerance
            use_cache  : check Redis before hitting Elasticsearch

        Returns:
            SearchResult dataclass with hits, total, took_ms, cache_hit
        """
        query = query.strip()
        page  = max(1, page)
        size  = min(max(1, size), self.MAX_PAGE_SIZE)

        if not query:
            raise ValueError("Search query cannot be empty")

        # 1. Redis cache check
        if use_cache:
            cached = await self.cache_controller._get_from_cache(
                tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy
            )
            if cached:
                logger.info(f"[{tenant_id}] Cache HIT  query='{query}'")
                cached.cache_hit = True
                return cached

        # 2. Hit Elasticsearch
        es_query = self._build_query(query, tags, file_types, date_from, date_to, fuzzy)
        body     = self._build_body(es_query, page, size)

        logger.info(f"[{tenant_id}] ES search  query='{query}'  page={page}  size={size}")

        response = await self.es_controller.search(tenant_id, body)

        # 3. Parse + cache
        result = self._parse_response(response, query, tenant_id, page, size)

        await self.cache_controller._save_to_cache(
            tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy, result
        )

        return result

    def _build_query(
        self,
        query:      str,
        tags:       Optional[list[str]],
        file_types: Optional[list[str]],
        date_from:  Optional[str],
        date_to:    Optional[str],
        fuzzy:      bool,
    ) -> dict:
        must = {
            "multi_match": {
                "query":    query,
                "fields":   ["title^3", "tags^2", "content"],
                "type":     "best_fields",
                "operator": "or",
                **({"fuzziness": "AUTO"} if fuzzy else {}),
            }
        }

        filters = []

        if tags:
            for tag in tags:
                filters.append({"term": {"tags": tag}})

        if file_types:
            filters.append({"terms": {"file_type": file_types}})

        if date_from or date_to:
            date_range: dict = {}
            if date_from:
                date_range["gte"] = date_from
            if date_to:
                date_range["lte"] = date_to
            filters.append({"range": {"created_at": date_range}})

        bool_query: dict = {"must": must}
        if filters:
            bool_query["filter"] = filters

        return {"bool": bool_query}

    # ──────────────────────────────────────────────────────────────────────────
    # Search body builder
    # ──────────────────────────────────────────────────────────────────────────

    def _build_body(self, es_query: dict, page: int, size: int) -> dict:
        return {
            "query": es_query,
            "from":  (page - 1) * size,
            "size":  size,
            "highlight": {
                "pre_tags":  ["<mark>"],
                "post_tags": ["</mark>"],
                "fields": {
                    "title":   {"number_of_fragments": 1,                   "fragment_size": 200},
                    "content": {"number_of_fragments": self.FRAGMENT_COUNT, "fragment_size": self.FRAGMENT_SIZE},
                    "tags":    {"number_of_fragments": 1},
                },
            },
            "_source": {"excludes": ["content"]},
            "sort": [
                {"_score":     {"order": "desc"}},
                {"created_at": {"order": "desc"}},
            ],
        }

    # ──────────────────────────────────────────────────────────────────────────
    # Response parser
    # ──────────────────────────────────────────────────────────────────────────

    def _parse_response(
        self,
        response:  dict,
        query:     str,
        tenant_id: str,
        page:      int,
        size:      int,
    ) -> SearchResult:
        raw_hits = response.get("hits", {})
        total    = raw_hits.get("total", {}).get("value", 0)
        took_ms  = response.get("took", 0)

        hits = []
        for hit in raw_hits.get("hits", []):
            source     = hit.get("_source", {})
            highlights = hit.get("highlight", {})

            if "content" in highlights:
                preview = " … ".join(highlights["content"])
            else:
                preview = source.get("content_preview", "")[:self.PREVIEW_CHARS]

            hits.append(SearchHit(
                doc_id          = hit.get("_id", source.get("doc_id", "")),
                title           = source.get("title", ""),
                content_preview = preview,
                tags            = source.get("tags", []),
                file_type       = source.get("file_type", ""),
                file_name       = source.get("file_name", ""),
                score           = round(hit.get("_score") or 0.0, 4),
                created_at      = source.get("created_at", ""),
                highlights      = {k: v for k, v in highlights.items() if k != "content"},
            ))

        return SearchResult(
            hits=hits, total=total, page=page, size=size,
            took_ms=took_ms, cache_hit=False, query=query, tenant_id=tenant_id
        )
