from dataclasses import dataclass, field


@dataclass
class SearchHit:
    doc_id:          str
    title:           str
    content_preview: str            # highlighted snippet or plain preview
    tags:            list[str]
    file_type:       str
    file_name:       str
    score:           float
    created_at:      str
    highlights:      dict = field(default_factory=dict)


@dataclass
class SearchResult:
    hits:      list[SearchHit]
    total:     int        # total matching docs (across all pages)
    page:      int
    size:      int
    took_ms:   int        # time Elasticsearch took (ms)
    cache_hit: bool
    query:     str
    tenant_id: str