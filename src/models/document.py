from sqlalchemy import Column, Integer, Index, BigInteger, Text, ForeignKey, String, Enum
from sqlalchemy.orm import relationship

from src.models.genricmodel import BaseModel
from src.utils.constants import DocumentStatus


class Document(BaseModel):
    """
    Represents the metadata of an indexed document.

    The full document content lives in Elasticsearch.
    This table stores lightweight metadata, indexing status,
    and a short preview for quick lookups without hitting ES.

    Relationships:
      - tenant : the tenant who owns this document
    """

    __tablename__ = "documents"

    # UUID that matches the Elasticsearch document _id
    doc_uuid = Column(
        String(36),
        unique=True,
        nullable=False,
        index=True,
        comment="UUID matching the Elasticsearch document _id",
    )

    # FK → tenants.id
    tenant_id = Column(
        Integer,
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
        comment="FK to the owning tenant",
    )

    # Original file name (e.g. "Q3_Report.pdf")
    file_name = Column(
        String(512),
        nullable=False,
        comment="Original uploaded file name",
    )

    # File extension without the dot (e.g. "pdf", "docx", "xlsx")
    file_type = Column(
        String(20),
        nullable=False,
        index=True,
        comment="File extension / type: pdf | docx | xlsx | csv | txt …",
    )

    # File size in bytes
    file_size = Column(
        BigInteger,
        nullable=True,
        default=0,
        comment="File size in bytes",
    )

    # Human-readable document title (defaults to file_name)
    title = Column(
        String(512),
        nullable=False,
        comment="Document title shown in search results",
    )

    # Short plain-text preview extracted from the file (first ~300 chars)
    content_preview = Column(
        Text,
        nullable=True,
        comment="First ~300 characters of extracted text, for quick previews",
    )

    # Comma-separated tags (e.g. "finance,2024,Q3")
    # Stored as a plain string here; the full list lives in ES as keyword array
    tags = Column(
        Text,
        nullable=True,
        default="[]",
        comment="JSON array of tags, e.g. [\"finance\", \"2024\"]",
    )

    # Name of the Elasticsearch index this document was written to
    es_index = Column(
        String(255),
        nullable=True,
        comment="Elasticsearch index name: documents_{tenant_uuid}",
    )

    # Current indexing status
    status = Column(
        Enum(DocumentStatus),
        nullable=False,
        default=DocumentStatus.QUEUED,
        index=True,
        comment="Indexing pipeline status: queued | indexed | failed",
    )

    # Error message if indexing failed (null on success)
    error_msg = Column(
        Text,
        nullable=True,
        comment="Error detail when status=failed",
    )

    # ── Relationships ──────────────────────────────────────────────────────────
    tenant = relationship(
        "Tenant",
        back_populates="documents",
        lazy="select",
    )

    # ── Indexes ────────────────────────────────────────────────────────────────
    __table_args__ = (
        # Most common query pattern: all docs for a tenant
        Index("ix_documents_tenant_id",          "tenant_id"),
        # Filter by status (e.g. all failed docs for a tenant)
        Index("ix_documents_tenant_status",      "tenant_id", "status"),
        # Filter by file type per tenant
        Index("ix_documents_tenant_file_type",   "tenant_id", "file_type"),
        # Lookup by ES doc UUID
        Index("ix_documents_doc_uuid",           "doc_uuid"),
    )

    def __repr__(self) -> str:
        return (
            f"<Document id={self.id} doc_uuid='{self.doc_uuid}' "
            f"title='{self.title}' status={self.status}>"
        )

    @property
    def tags_list(self) -> list[str]:
        """Parse the JSON tags string into a Python list."""
        import json
        try:
            return json.loads(self.tags or "[]")
        except (ValueError, TypeError):
            return []

    @tags_list.setter
    def tags_list(self, value: list[str]) -> None:
        """Set tags from a Python list — serialises to JSON string."""
        import json
        self.tags = json.dumps(value or [])