
from pydantic import BaseModel
from typing import List, Optional
from datetime import datetime

class ReconTxnResponse(BaseModel):
    id: str
    batchId: str
    date: datetime
    type: str 
    source: str
    ledgerAmount: float
    bankAmount: float
    variance: float
    internalRef: str
    externalRef: str
    status: str
    description: str
    explanation: Optional[str] = None
    splits: Optional[List[dict]] = None
    commission: Optional[float] = None
    matchQuality: Optional[str] = None

class ReconSummaryResponse(BaseModel):
    totalLedgerVolume: float
    totalStatementVolume: float
    netVariance: float
    autoMatchRate: float
    unmatchedCount: int
    pendingSyncs: int

class BatchVerifyRequest(BaseModel):
    batchId: str
    expectedTotal: float
    expectedCount: int

class BatchVerifyResponse(BaseModel):
    batchId: str
    isMatched: bool
    variance: float
    dbTotal: float
    dbCount: int
    timestamp: datetime

# --- Reconciliation Rules ---

class RuleBase(BaseModel):
    priority: int = 0
    rule_type: Optional[str] = "EXACT_MATCH" # EXACT_MATCH, FUZZY_MATCH
    logic_expression: Optional[dict] = {}

class RuleCreate(RuleBase):
    pass

class RuleResponse(RuleBase):
    rule_id: str
    rule_set_id: str
    created_at: datetime
    
    class Config:
        from_attributes = True

class RuleSetBase(BaseModel):
    name: str
    description: Optional[str] = None
    recon_type: str = "API" # "FILE" or "API"
    tolerance_amount: float = 0.0
    tolerance_percent: float = 0.0
    grouping_keys: Optional[List[str]] = []
    fuzzy_date_window: int = 2
    cross_sector_target: Optional[str] = None

class RuleSetCreate(RuleSetBase):
    pass

class RuleSetResponse(RuleSetBase):
    rule_set_id: str
    is_active: bool = True
    version: int = 1
    created_at: datetime
    rules: List[RuleResponse] = []
    
    class Config:
        from_attributes = True
