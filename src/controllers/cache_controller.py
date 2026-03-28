'''
Cache Controller,
    - _get_from_cache
    - _cache_key
'''
import hashlib, json, os
import logging
from dataclasses import asdict
from typing import Optional
from src.utils.dataclass import SearchResult, SearchHit


CACHE_TTL_SEARCH = int(os.getenv("CACHE_TTL_SEARCH", "300"))   # 5 min
CACHE_TTL_DOC    = int(os.getenv("CACHE_TTL_DOC",    "600"))   # 10 min

logger = logging.getLogger(__name__)

class CacheController():
    def __init__(self, redis_client):
        self.redis = redis_client

    async def _get_from_cache(
        self, tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy
    ) -> Optional[SearchResult]:
        try:
            cached = await self.redis.get(
                self._cache_key(tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy)
            )
            if cached:
                data = json.loads(cached)
                return SearchResult(
                    hits      = [SearchHit(**h) for h in data["hits"]],
                    total     = data["total"],
                    page      = data["page"],
                    size      = data["size"],
                    took_ms   = data["took_ms"],
                    cache_hit = False,
                    query     = data["query"],
                    tenant_id = data["tenant_id"],
                )
        except Exception as e:
            logger.warning(f"Redis read error: {e}")
        return None

    async def _get(
        self, key
    ):
        cached = await self.redis.get(key)
        if cached:
            return json.loads(cached)
        return None

    async def _save(self, key, value):
        await self.redis.setex(key, CACHE_TTL_DOC, value)

    async def _delete(self, key: str) -> None:
        await self.redis.delete(key)


    def _cache_key(self, tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy) -> str:
        raw = json.dumps({
            "q":     query,
            "tags":  sorted(tags or []),
            "types": sorted(file_types or []),
            "from":  date_from,
            "to":    date_to,
            "page":  page,
            "size":  size,
            "fuzzy": fuzzy,
        }, sort_keys=True)
        return f"search:{tenant_id}:{hashlib.md5(raw.encode()).hexdigest()}"

    async def _save_to_cache(
        self, tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy,
        result: SearchResult
    ) -> None:
        try:
            key = self._cache_key(tenant_id, query, tags, file_types, date_from, date_to, page, size, fuzzy)
            await self.redis.setex(key, CACHE_TTL_SEARCH, json.dumps({
                "hits":      [asdict(h) for h in result.hits],
                "total":     result.total,
                "page":      result.page,
                "size":      result.size,
                "took_ms":   result.took_ms,
                "query":     result.query,
                "tenant_id": result.tenant_id,
            }))
        except Exception as e:
            logger.warning(f"Redis write error: {e}")

    async def _invalidate_search_cache(self, tenant_id: str) -> None:
        try:
            keys = await self.redis.keys(f"search:{tenant_id}:*")
            if keys:
                await self.redis.delete(*keys)
                logger.info(f"[{tenant_id}] Invalidated {len(keys)} cache keys")
        except Exception as e:
            logger.warning(f"Cache invalidation error: {e}")