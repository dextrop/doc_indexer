import enum

ALGORITHM = "HS256"

class TenantTier(str, enum.Enum):
    FREE       = "FREE"
    STARTER    = "STARTER"
    PRO        = "PRO"
    ENTERPRISE = "ENTERPRISE"


class DocumentStatus(str, enum.Enum):
    QUEUED  = "QUEUED"    # received by API, waiting in RabbitMQ
    INDEXED = "INDEXED"   # successfully written to Elasticsearch
    FAILED  = "FAILED"    # indexing failed after all retries