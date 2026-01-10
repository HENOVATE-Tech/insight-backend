from pydantic import BaseModel, Field, field_validator
from typing import Optional, Literal
from datetime import datetime
from uuid import UUID, uuid4

class RawTransaction(BaseModel):
    """
    The universal data structure for a transaction as it enters the system.
    Regardless of source (Push/Pull/Upload), data maps to this before queuing.
    """
    trace_id: UUID = Field(default_factory=uuid4, description="Internal unique trace ID")
    tenant_id: str = Field(..., description="The unique identifier for the client (e.g., GOV_LAGOS)")
    source_type: str # Literal["push", "pull", "upload"] - Relaxed
    
    # Raw Data (As received)
    raw_payload: dict = Field(..., description="The original untouched data from the client")
    
    # Identification
    external_ref_id: str = Field(..., description="The client's unique ID for this transaction")
    
    # Financials (Normalized)
    amount_major: float = Field(..., description="Transaction amount in major units")
    currency: str = Field("NGN", max_length=3)
    flow_direction: Literal["INFLOW", "OUTFLOW"] = Field(..., description="Direction of movement relative to entity")
    
    timestamp: datetime = Field(..., description="When the transaction actually happened")
    
    # Data Quality Metadata (Populated by Adapter)
    quality_score: float = Field(1.0, ge=0.0, le=1.0)
    ingestion_mode: str # Literal["PUSH", "PULL", "UPLOAD", "API", "FILE_UPLOAD"] - Relaxed to str for now to avoid crashes
    
    # Entities
    sender_id: Optional[str] = None
    receiver_id: Optional[str] = None
    
    # Enrichment Fields
    description: Optional[str] = None
    category: Optional[str] = None
    channel: Optional[str] = None
    status: Literal["SUCCESS", "FAILED", "PENDING"] = "SUCCESS"
    
    # Financial Breakdown
    tax_amount: Optional[float] = None
    fee_amount: Optional[float] = None
    
    # Geography
    location_city: Optional[str] = None
    location_country: Optional[str] = None
    ip_address: Optional[str] = None
    
    # Banking (Enterprise & Retail)
    bank_name: Optional[str] = None
    bank_code: Optional[str] = None
    account_number: Optional[str] = None
    account_type: Optional[str] = None
    swift_bic: Optional[str] = None
    sort_code: Optional[str] = None
    ledger_balance_after: Optional[float] = None
    
    # Fintech & Digital Payments
    wallet_id: Optional[str] = None
    gateway_name: Optional[str] = None
    merchant_id: Optional[str] = None
    pos_terminal_id: Optional[str] = None
    device_fingerprint: Optional[str] = None
    payment_method_type: Optional[str] = None
    
    # Revenue Management (Government & Tax)
    revenue_head: Optional[str] = None
    agency_code: Optional[str] = None
    assessment_id: Optional[str] = None
    tax_payer_id: Optional[str] = None
    payment_item_code: Optional[str] = None

    # Settlement & Commission
    commission_amount: Optional[float] = 0.0
    settlement_splits: Optional[list] = []
    settlement_amount: Optional[float] = None
    settlement_ref: Optional[str] = None

    @field_validator('amount_major')
    def validate_amount(cls, v):
        if v < 0:
            raise ValueError('Amount cannot be negative')
        return v
