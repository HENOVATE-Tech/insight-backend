
from pydantic import BaseModel
from typing import List, Optional, Dict
from datetime import datetime

class SourceCreate(BaseModel):
    name: str
    type: str # 'API', 'SFTP', 'UPLOAD'
    config: dict = {}
    schema_type: str = "RELATIONAL"
    source_type: str = "TRANSACTION"
    category: Optional[str] = None
    field_mapping: Optional[dict] = {}
    automation_config: Optional[dict] = {}
    pipeline_config: Optional[dict] = {}
    is_active: bool = True

class SourceResponse(BaseModel):
    id: str
    name: str
    type: str
    category: Optional[str] = None
    status: str
    lastSync: Optional[datetime]
    latency: str
    uptime: str
    config: Optional[dict] = {}
    field_mapping: Optional[dict] = {}
    api_key: Optional[str] = None
    schema_type: str = "RELATIONAL"
    automation_config: Optional[dict] = {}
    pipeline_config: Optional[dict] = {}
    is_active: bool = True

class CanonicalTransactionResponse(BaseModel):
    trace_id: str
    external_ref_id: Optional[str] = None
    source_id: Optional[str] = None
    amount_major: float
    currency: str
    transaction_timestamp: datetime
    flow_direction: str
    status: str
    sender_id: Optional[str] = None
    receiver_id: Optional[str] = None
    category: Optional[str] = None
    quality_score: float = 1.0
    commission_amount: Optional[float] = 0.0
    settlement_splits: Optional[List[Dict]] = []
    ip_address: Optional[str] = None
    device_fingerprint: Optional[str] = None
    location_country: Optional[str] = None
    channel: Optional[str] = None # Source/Type
    description: Optional[str] = None
    account_number: Optional[str] = None
    bank_code: Optional[str] = None
    merchant_id: Optional[str] = None
    network_latency: Optional[int] = None
    ledger_partition: Optional[str] = None
    settlement_id: Optional[str] = None
    
    class Config:
        from_attributes = True

class TransactionSearchRequest(BaseModel):
    page: int = 1
    limit: int = 50
    search: Optional[str] = None
    status: Optional[str] = None
    category: Optional[str] = None
    min_amount: Optional[float] = None
    max_amount: Optional[float] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    source_id: Optional[str] = None
    min_quality: Optional[float] = None
    max_quality: Optional[float] = None
    location_country: Optional[str] = None

class PaginatedTransactionResponse(BaseModel):
    data: List[CanonicalTransactionResponse]
    total: int
    page: int
    limit: int
