# DocSearch

A multi-tenant document search and indexing platform. Upload documents in any format — PDF, DOCX, CSV, JSON, TXT — and search across them instantly using full-text search powered by Elasticsearch.

Each tenant gets their own isolated search index. Documents are processed asynchronously through a RabbitMQ pipeline, results are cached in Redis, and all metadata is persisted in PostgreSQL. The API is built with FastAPI and secured with JWT authentication.

## Requirements

### Software
- [Docker](https://docs.docker.com/get-docker/) and Docker Compose v2+
- Python 3.11+ (only needed to run the test script locally)

### Ports
The following ports must be free on your host before starting:

| Port  | Service                          |
|-------|----------------------------------|
| 8080  | FastAPI (HTTP API)               |
| 8899  | PostgreSQL                       |
| 9200  | Elasticsearch (HTTP)             |
| 6379  | Redis                            |
| 5672  | RabbitMQ (AMQP)                  |
| 15672 | RabbitMQ Management UI           |

---

## Running the Application

```bash
# Development mode (live reload, volume-mounted code)
docker-compose --profile dev up

# Production mode
docker-compose --profile prod up

# Run worker standalone
python worker.py
```

Service URLs when running locally:
- FastAPI: `http://localhost:8080`
- RabbitMQ management UI: `http://localhost:15672` (guest/guest)
- Elasticsearch: `http://localhost:9200`
- PostgreSQL: `postgresql://docsearch_user:QZAx5uTz@localhost:9999/docsearch`
- Redis: `redis://localhost:6379/0`

## Architecture

```
HTTP Request → FastAPI (main.py)
                   ↓
         DocumentIndexer (src/utils/indexer.py)
           - Extracts text via Extractor
           - Saves metadata to PostgreSQL (status='queued')
           - Publishes to RabbitMQ exchange: document.exchange
                   ↓
         IndexingWorker (src/utils/worker.py)
           - Consumes from: document.index queue
           - Creates per-tenant ES index: documents_{tenant_id}
           - Indexes to Elasticsearch
           - Updates PostgreSQL status='indexed'
           - Invalidates Redis cache for tenant
```

**Message retry flow:** Failed messages are retried up to 3 times with exponential backoff (1s, 2s, 4s), then routed to DLQ `document.dlq`.

**Multi-tenancy:** Each tenant gets a separate Elasticsearch index (`documents_{tenant_id}`). All queries filter by `tenant_id`.

**Redis cache keys:** `search:{tenant_id}:{query_hash}` — invalidated on any new document indexed for that tenant.

## Code Structure

- `main.py` — FastAPI app stub; only `/health/` endpoint exists
- `src/utils/worker.py` — `IndexingWorker` class: async RabbitMQ consumer, full indexing pipeline
- `src/utils/indexer.py` — `DocumentIndexer` class: file extraction + RabbitMQ publishing
- `src/utils/extractors.py` — `Extractor` class: multi-format text extraction
- `src/controllers/` — **Empty** — API route handlers go here
- `src/views/` — **Empty** — Pydantic response schemas go here
- `src/models/` — **Empty** — SQLAlchemy ORM models go here

## Key Implementation Details

- All I/O is async: asyncpg, AsyncElasticsearch, aio_pika, redis async client
- Content stored in ES is capped at 100KB; PostgreSQL preview is 300 chars
- `DocumentIndexer.enqueue_file()` returns 202 immediately (fire-and-forget)
- Elasticsearch index mapping: `title` boosted ×3, `tags` boosted ×2, `content` full-text
- Worker shuts down gracefully on SIGTERM/SIGINT
- JWT/passlib imports exist in requirements but auth is not yet implemented

## Environment Variables

Defined in `.env` and passed via `docker-compose.yml`:

| Variable | Default (in containers) |
|---|---|
| `DATABASE_URL` | `postgresql://docsearch_user:QZAx5uTz@postgres:5432/docsearch` |
| `POSTGRES_URL` | `postgresql+asyncpg://postgres:postgres@postgres:5432/docsearch` |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672/` |
| `ELASTICSEARCH_URL` | `http://elasticsearch:9200` |
| `REDIS_URL` | `redis://redis:6379/0` |


## API Reference

All endpoints except `/tenant/register`, `/tenant/login`, and `/health/` require a JWT Bearer token in the `Authorization` header.

---

### Authentication

#### `POST /tenant/register`
Register a new tenant account.

**Request**
```json
{
  "name": "Acme Corp",
  "email": "admin@acme.com",
  "password": "secret123"
}
```
**Response** `201`
```json
{
  "status": true,
  "data": {
    "tenant_id": "03ff9d7f-...",
    "email": "admin@acme.com",
    "token": "<jwt>"
  }
}
```

---

#### `POST /tenant/login`
Authenticate and receive a JWT token.

**Request**
```json
{
  "email": "admin@acme.com",
  "password": "secret123"
}
```
**Response** `200`
```json
{
  "status": true,
  "data": {
    "tenant_id": "03ff9d7f-...",
    "email": "admin@acme.com",
    "token": "<jwt>"
  }
}
```

---

#### `GET /tenant/me`
Return the currently authenticated tenant's profile.

**Headers** `Authorization: Bearer <token>`

**Response** `200`
```json
{
  "status": true,
  "data": {
    "tenant_id": "03ff9d7f-...",
    "email": "admin@acme.com",
    "is_active": true,
    "created_at": "2025-03-28T10:00:00"
  }
}
```

---

### Documents

#### `POST /documents`
Upload a document and enqueue it for async Elasticsearch indexing.
Returns `202` immediately — indexing happens in the background via the worker.

- **Rate limit:** 20 requests/min per tenant
- **Supported formats:** `.pdf` `.docx` `.txt` `.md` `.csv` `.json` `.log`

**Headers** `Authorization: Bearer <token>`

**Request** `multipart/form-data`

| Field  | Type   | Required | Description                              |
|--------|--------|----------|------------------------------------------|
| `file` | file   | Yes      | The document to upload                   |
| `tags` | string | No       | Comma-separated tags e.g. `finance,2025` |

**Response** `202`
```json
{
  "status": true,
  "data": {
    "doc_id": "c1634e52-...",
    "file_name": "report.pdf",
    "status": "queued",
    "tenant_id": "03ff9d7f-..."
  }
}
```

---

#### `GET /search`
Full-text search across all indexed documents for the authenticated tenant.
Results are cached in Redis for 5 minutes.

- **Rate limit:** 100 requests/min per tenant

**Headers** `Authorization: Bearer <token>`

**Query Parameters**

| Parameter    | Type    | Required | Default | Description                                 |
|--------------|---------|----------|---------|---------------------------------------------|
| `q`          | string  | Yes      | —       | Search query                                |
| `page`       | integer | No       | `1`     | Page number                                 |
| `size`       | integer | No       | `10`    | Results per page (max 100)                  |
| `tags`       | string  | No       | —       | Comma-separated tag filters                 |
| `file_types` | string  | No       | —       | Comma-separated type filters e.g. `pdf,csv` |
| `date_from`  | string  | No       | —       | ISO date lower bound e.g. `2024-01-01`      |
| `date_to`    | string  | No       | —       | ISO date upper bound e.g. `2024-12-31`      |
| `fuzzy`      | boolean | No       | `true`  | Enable typo-tolerant fuzzy matching         |

**Response** `200`
```json
{
  "status": true,
  "data": {
    "query": "quarterly report",
    "total": 3,
    "page": 1,
    "size": 10,
    "hits": [
      {
        "doc_id": "c1634e52-...",
        "title": "Q1_report.pdf",
        "score": 4.21,
        "highlight": "...<em>quarterly report</em>...",
        "tags": ["finance", "2025"],
        "file_type": "pdf",
        "created_at": "2025-03-28T10:00:00"
      }
    ]
  }
}
```

---

#### `GET /documents/{doc_id}`
Retrieve metadata for a single document by ID, scoped to the authenticated tenant.

**Headers** `Authorization: Bearer <token>`

**Response** `200`
```json
{
  "status": true,
  "data": {
    "doc_id": "c1634e52-...",
    "title": "Q1_report.pdf",
    "file_name": "Q1_report.pdf",
    "file_type": "pdf",
    "file_size": 109829,
    "tags": ["finance", "2025"],
    "status": "INDEXED",
    "content_preview": "Q1 Financial Report 2025. Revenue: $2.5M...",
    "created_at": "2025-03-28T10:00:00"
  }
}
```

**Response** `404`
```json
{ "status": false, "message": "Document not found" }
```

---

#### `DELETE /documents/{doc_id}`
Permanently delete a document from PostgreSQL and Elasticsearch, then invalidate its cache.
Tenants can only delete their own documents.

**Headers** `Authorization: Bearer <token>`

**Response** `200`
```json
{
  "status": true,
  "data": { "deleted": true, "doc_id": "c1634e52-..." }
}
```

**Response** `404`
```json
{ "status": false, "message": "Document not found" }
```

---

### Health

#### `GET /health/`
Check connectivity to all services. No authentication required.

**Response** `200`
```json
{
  "status": "healthy",
  "services": {
    "elasticsearch": "ok",
    "redis": "ok",
    "rabbitmq": "ok",
    "postgres": "ok"
  }
}
```

---

## Testing

### Postman Collection

A ready-to-use Postman collection is located at:

```
src/scripts/postman/document_search.postman_collection.json
```

**How to import:**
1. Open Postman → **Import** → select the file above
2. Set the `base_url` collection variable to `http://localhost:8080`
3. Run **Register** or **Login** first — the token is saved automatically to the `token` variable via a test script
4. All subsequent requests use `{{token}}` in the `Authorization` header automatically

The collection covers all 8 endpoints: register, login, get profile, upload document, search, get document, delete document, and health check.

---

### End-to-End Test Script

An automated test script is located at:

```
src/scripts/test_flow.py
```

It registers 3 tenants (TechCorp, HealthPlus, RetailHub), uploads 10 pre-created sample documents each from `src/scripts/sample_docs/`, waits for the worker to index them, runs searches, and saves a full results report.

**Sample documents** (30 files across `.txt`, `.json`, `.csv`) are pre-created under:

```
src/scripts/sample_docs/
├── TechCorp/       ← api_reference.txt, product_roadmap.json, server_metrics.csv ...
├── HealthPlus/     ← patient_care_guidelines.txt, drug_inventory.csv ...
└── RetailHub/      ← q1_sales_report.txt, product_catalog.json ...
```

**Run the test:**

```bash
pip install requests
python src/scripts/test_flow.py
```

Results are saved to `src/scripts/test_results.json` with every HTTP status, doc ID, and search hit per tenant.
