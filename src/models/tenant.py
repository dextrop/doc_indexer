from sqlalchemy import Column, Integer, Index, String, Enum
from sqlalchemy.orm import relationship

from src.models.genricmodel import BaseModel
from src.utils.constants import TenantTier


class Tenant(BaseModel):
    """
    Represents a registered tenant (a company or API client).

    Each tenant:
      - has a unique UUID used in the X-Tenant-ID header
      - owns a dedicated Elasticsearch index: documents_{tenant_uuid}
      - has a rate limit and tier controlling API quotas
      - authenticates via a hashed API key

    Relationships:
      - documents : all documents belonging to this tenant
    """

    __tablename__ = "tenants"

    tenant_uuid = Column(
        String(36),
        unique=True,
        nullable=False,
        index=True,
        comment="Public UUID used in X-Tenant-ID header and ES index name",
    )

    name = Column(
        String(255),
        nullable=False,
        comment="Display name of the tenant / organisation",
    )

    email = Column(
        String(255),
        unique=True,
        nullable=False,
        index=True,
        comment="Primary contact email for this tenant",
    )

    password_hash  = Column( String(255), nullable=True, comment="bcrypt hash of the tenant's API key")
    password_salt  = Column( String(255), nullable=True, comment="bcrypt hash of the tenant's API key")

    key_hash = Column( String(255), nullable=True, comment="bcrypt hash of the tenant's API key")
    key_salt = Column(String(255), nullable=True, comment="bcrypt hash of the tenant's API key")

    tier = Column(
        Enum(TenantTier),
        nullable=False,
        default=TenantTier.FREE,
        comment="Subscription tier: free | starter | pro | enterprise",
    )

    rate_limit_rpm = Column(
        Integer,
        nullable=False,
        default=1000,
        comment="Max API requests per minute for this tenant",
    )

    # Max documents this tenant can index
    max_documents = Column(
        Integer,
        nullable=False,
        default=10_000,
        comment="Maximum number of documents this tenant can index",
    )

    documents = relationship(
        "Document",
        back_populates="tenant",
        cascade="all, delete-orphan",
        lazy="select",
    )

    __table_args__ = (
        Index("ix_tenants_tenant_uuid", "tenant_uuid"),
        Index("ix_tenants_email",       "email"),
    )

    def __repr__(self) -> str:
        return f"<Tenant id={self.id} name='{self.name}' tier={self.tier}>"

    @property
    def es_index_name(self) -> str:
        """The Elasticsearch index name for this tenant's documents."""
        return f"documents_{self.tenant_uuid.replace('-', '_')}"