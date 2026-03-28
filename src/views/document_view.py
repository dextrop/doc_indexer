"""
document_view.py

The 4 core document API endpoints required by the assessment:
  POST   /documents          — index (upload) a document
  GET    /search             — full-text search
  GET    /documents/{id}     — retrieve a document
  DELETE /documents/{id}     — remove a document

All routes are protected by AuthMiddleware (JWT required).
tenant_id is read from request.state (set by the middleware).
"""

import os
import shutil
import tempfile
from dataclasses import asdict
from typing import Optional

import aio_pika
import redis.asyncio as aioredis
from elasticsearch import AsyncElasticsearch
from fastapi import APIRouter, Depends, File, Form, Query, Request, UploadFile
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.responses import JSONResponse

from src.controllers.rate_limiter import RateLimiter
from src.controllers.tenant_controller import TenantController
from src.dependencies import get_async_db, get_es, get_mq_channel, get_redis

document_router = APIRouter()


# ── POST /documents ────────────────────────────────────────────────────────────

@document_router.post("/documents", status_code=202)
async def index_document(
    request: Request,
    file:    UploadFile         = File(...),
    tags:    str                = Form(""),
    db:      AsyncSession       = Depends(get_async_db),
    es:      AsyncElasticsearch = Depends(get_es),
    redis:   aioredis.Redis     = Depends(get_redis),
    channel: aio_pika.Channel   = Depends(get_mq_channel),
):
    """
    Upload a file and enqueue it for Elasticsearch indexing.
    Supported: .pdf, .docx, .txt, .md, .csv, .json, .log
    Returns 202 immediately; indexing happens asynchronously via the worker.
    """
    tenant_id = request.state.tenant_id
    await RateLimiter(redis).check(tenant_id, "index", limit=20, window_seconds=60)

    tag_list = [t.strip() for t in tags.split(",") if t.strip()] if tags else []
    suffix   = os.path.splitext(file.filename or "")[1]

    with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
        shutil.copyfileobj(file.file, tmp)
        tmp_path = tmp.name

    try:
        result = await TenantController().index_document(
            file_path=tmp_path,
            tenant_id=tenant_id,
            db_session=db,
            mq_channel=channel,
            tags=tag_list,
        )
    finally:
        os.unlink(tmp_path)

    return JSONResponse(status_code=202, content={"status": True, "data": result})


# ── GET /search ────────────────────────────────────────────────────────────────

@document_router.get("/search")
async def search_documents(
    request:    Request,
    q:          str            = Query(..., min_length=1, description="Search query"),
    page:       int            = Query(1,  ge=1),
    size:       int            = Query(10, ge=1, le=100),
    tags:       Optional[str]  = Query(None, description="Comma-separated tag filters"),
    file_types: Optional[str]  = Query(None, description="Comma-separated file type filters, e.g. pdf,docx"),
    date_from:  Optional[str]  = Query(None, description="ISO date lower bound, e.g. 2024-01-01"),
    date_to:    Optional[str]  = Query(None, description="ISO date upper bound, e.g. 2024-12-31"),
    fuzzy:      bool           = Query(True, description="Enable fuzzy matching for typo tolerance"),
    db:         AsyncSession        = Depends(get_async_db),
    es:         AsyncElasticsearch  = Depends(get_es),
    redis:      aioredis.Redis      = Depends(get_redis),
):
    """
    Full-text search scoped to the authenticated tenant's index.
    Supports pagination, tag/type/date filters, fuzzy matching, and result highlighting.
    Results are cached in Redis for 5 minutes.
    """
    tenant_id = request.state.tenant_id
    await RateLimiter(redis).check(tenant_id, "search", limit=100, window_seconds=60)

    tag_list  = [t.strip() for t in tags.split(",")       if t.strip()] if tags       else None
    type_list = [t.strip() for t in file_types.split(",") if t.strip()] if file_types else None

    result = await TenantController().search_document(
        query=q,
        tenant_id=tenant_id,
        es_client=es,
        db_session=db,
        redis_client=redis,
        tags=tag_list,
        file_types=type_list,
        date_from=date_from,
        date_to=date_to,
        page=page,
        size=size,
        fuzzy=fuzzy,
    )
    return JSONResponse(status_code=200, content={"status": True, "data": asdict(result)})


# ── GET /documents/{doc_id} ────────────────────────────────────────────────────

@document_router.get("/documents/{doc_id}")
async def get_document(
    request: Request,
    doc_id:  str,
    db:      AsyncSession       = Depends(get_async_db),
    es:      AsyncElasticsearch = Depends(get_es),
    redis:   aioredis.Redis     = Depends(get_redis),
):
    """
    Retrieve document metadata by ID, scoped to the authenticated tenant.
    Checks Redis cache first, then falls back to PostgreSQL.
    """
    tenant_id = request.state.tenant_id
    doc = await TenantController().get_document(
        doc_id=doc_id,
        tenant_id=tenant_id,
        es_client=es,
        db_session=db,
        redis_client=redis,
    )
    if not doc:
        return JSONResponse(status_code=404, content={"status": False, "message": "Document not found"})
    return JSONResponse(status_code=200, content={"status": True, "data": doc})


# ── DELETE /documents/{doc_id} ─────────────────────────────────────────────────

@document_router.delete("/documents/{doc_id}")
async def delete_document(
    request: Request,
    doc_id:  str,
    db:      AsyncSession       = Depends(get_async_db),
    es:      AsyncElasticsearch = Depends(get_es),
    redis:   aioredis.Redis     = Depends(get_redis),
):
    """
    Delete a document from PostgreSQL and Elasticsearch, then invalidate its cache.
    Scoped to the authenticated tenant — tenants cannot delete each other's documents.
    """
    tenant_id = request.state.tenant_id
    deleted = await TenantController().delete_document(
        doc_id=doc_id,
        tenant_id=tenant_id,
        es_client=es,
        db_session=db,
        redis_client=redis,
    )
    if not deleted:
        return JSONResponse(status_code=404, content={"status": False, "message": "Document not found"})
    return JSONResponse(status_code=200, content={"status": True, "data": {"deleted": True, "doc_id": doc_id}})
