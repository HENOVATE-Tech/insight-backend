
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text, UniqueConstraint, Numeric, Index, text
from sqlalchemy.orm import relationship
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

# --- 1. Reconciliation Configuration (Logic) ---

class ReconciliationRuleSet(Base):
    __tablename__ = "reconciliation_rule_sets"
    rule_set_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    name = Column(String, nullable=False)
    description = Column(String)
    
    version = Column(Integer, default=1)
    is_active = Column(Boolean, default=True)
    recon_type = Column(String, default="API") # 'FILE' or 'API'
    
    # Configuration
    tolerance_amount = Column(Float, default=0.0)
    tolerance_percent = Column(Float, default=0.0)
    grouping_keys = Column(JSON) # ["transaction_ref", "date"]
    fuzzy_date_window = Column(Integer, default=2) # +/- Days for Pass 2 Match
    
    # [CROSS-SECTOR UPGRADE]
    # If set, reconciles against this specific table regardless of tenant sector.
    # Options: canonical_transactions, government_transactions, fintech_transactions, bank_transactions
    cross_sector_target = Column(String, nullable=True) 
    
    created_at = Column(DateTime, default=datetime.utcnow)

    rules = relationship("ReconciliationRule", back_populates="rule_set", cascade="all, delete-orphan")

class ReconciliationRule(Base):
    __tablename__ = "reconciliation_rules"
    rule_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    rule_set_id = Column(String, ForeignKey("reconciliation_rule_sets.rule_set_id"), index=True)
    
    priority = Column(Integer, default=0)
    rule_type = Column(String) # EXACT_MATCH, FUZZY_MATCH, ONE_TO_MANY
    logic_expression = Column(JSON) # JSON Logic for match
    
    created_at = Column(DateTime, default=datetime.utcnow)

    rule_set = relationship("ReconciliationRuleSet", back_populates="rules")

# --- 2. Reconciliation Execution (Results) ---

class ReconciliationRun(Base):
    __tablename__ = "reconciliation_runs"
    __table_args__ = {'extend_existing': True}
    run_id = Column(String, primary_key=True, default=lambda: str(uuid4()))

class ReconciliationException(Base):
    """
    Items that failed hard-rule reconciliation and require human/AI investigation.
    This is the repository for "Guesses" versus "Facts".
    """
    __tablename__ = "reconciliation_exceptions"
    __table_args__ = {'extend_existing': True}
    
    exception_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    batch_id = Column(String, index=True)
    
    # Context
    side = Column(String) # 'LEDGER' or 'BANK'
    source_record_id = Column(String, index=True) # trace_id or statement_id
    
    # Financial Details for quick UI display
    amount = Column(Float)
    reference = Column(String)
    transaction_date = Column(DateTime)
    
    # The Investigation Brain
    failure_reason = Column(String) # e.g., "Reference Mismatch", "Amount Outside Tolerance"
    
    # THE POWER FEATURE: AI Suggestions (Non-binding)
    # Format: [{"record_id": "...", "score": 0.95, "reason": "Name Similarity"}]
    ai_suggestions = Column(JSON, nullable=True) 
    top_suggestion_score = Column(Float, default=0.0)
    
    # Resolution Status (Human-in-the-loop)
    status = Column(String, default="OPEN") # OPEN, PENDING_APPROVAL, RESOLVED, DISPUTED
    resolution_type = Column(String, nullable=True) # MANUAL_MATCH, ADJUSTMENT_POSTED
    resolved_by = Column(String, nullable=True)
    resolved_at = Column(DateTime, nullable=True)
    
    created_at = Column(DateTime, default=datetime.utcnow)

# --- 3. Canonical Business Tables (The Truth) ---

class ReconciledTransaction(Base):
    """
    The Post-Reconciliation, Business-Ready Transaction.
    HOT REQUESTS go here.
    """
    __tablename__ = "reconciled_transactions"
    __table_args__ = {'extend_existing': True}
    transaction_id = Column(String, primary_key=True) # Usually mapped from Source Ref
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    batch_id = Column(String, index=True, nullable=True) # Link to Source File/Batch

    # Financials
    amount = Column(Numeric(18, 2), nullable=False)
    currency = Column(String, default="USD")
    direction = Column(String) # DEBIT, CREDIT
    
    # Dimensions
    channel = Column(String, index=True)
    region = Column(String, index=True)
    status = Column(String, index=True) # SUCCESS, FAILED, PENDING
    
    # Dates
    transaction_date = Column(DateTime, index=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class CanonicalSettlement(Base):
    __tablename__ = "canonical_settlements"
    __table_args__ = {'extend_existing': True}
    settlement_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    
    # Aggregate Fields
    total_volume = Column(Integer)
    total_value = Column(Numeric(18, 2))
    variance_value = Column(Numeric(18, 2), default=0.0)
    
    period_start = Column(DateTime)
    period_end = Column(DateTime)
    status = Column(String) # MATCHED, MISMATCHED, PENDING
    
    created_at = Column(DateTime, default=datetime.utcnow)

class BankStatement(Base):
    __tablename__ = "bank_statements"
    __table_args__ = (
        Index('idx_bank_recon', 'tenant_id', 'is_matched', 'amount'),
        Index('idx_bank_matched', 'tenant_id', 'matched_trace_id'),
        # Invariant: A ledger transaction can only be matched ONCE.
        Index('uq_matched_trace_id', 'matched_trace_id', unique=True, postgresql_where=text("matched_trace_id IS NOT NULL")),
        {'extend_existing': True}
    )
    statement_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    dataset_id = Column(String, index=True, nullable=True) # Group Binding
    bank_name = Column(String)
    account_number = Column(String)
    amount = Column(Float)
    value_date = Column(DateTime)
    description = Column(String, nullable=True)
    bank_ref = Column(String, index=True)
    
    # Tiered Classification
    role_category = Column(String) # e.g. COUNTERPARTY_RECORD
    role_type = Column(String)     # e.g. BANK_STATEMENT
    role_subtype = Column(String)  # e.g. DAILY_SNAPSHOT

    source_type = Column(String, default="BANK_STATEMENT") # Legacy/High-level
    
    is_matched = Column(Boolean, default=False)
    matched_trace_id = Column(String, nullable=True) # Logic link
    match_quality = Column(String, nullable=True) # EXACT_REF, FUZZY_DATE
    
    created_at = Column(DateTime, default=datetime.utcnow)

class ReconJob(Base):
    """User-initiated Recon Job"""
    __tablename__ = "recon_jobs"
    __table_args__ = {'extend_existing': True}
    job_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    user_id = Column(String, index=True)
    status = Column(String, default="PROCESSING")
    total_records = Column(Integer, default=0)
    matched_records = Column(Integer, default=0)
    start_time = Column(DateTime, default=datetime.utcnow)
    end_time = Column(DateTime, nullable=True)

class PeerGroupBaseline(Base):
    """Stats for Risk Scoring"""
    __tablename__ = "peer_group_baselines"
    __table_args__ = {'extend_existing': True}
    baseline_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    entity_type = Column(String)
    avg_tx_amount = Column(Float, default=0.0)
    std_tx_amount = Column(Float, default=0.0)
    updated_at = Column(DateTime, default=datetime.utcnow)

# --- 4. Settlement Configuration (Dynamic Splitting) ---

class SettlementRuleSet(Base):
    __tablename__ = "settlement_rule_sets"
    rule_set_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    scenario_code = Column(String, unique=True, index=True) # e.g., GOV_SMARTAIRS
    name = Column(String, nullable=False)
    description = Column(String)
    
    version = Column(Integer, default=1)
    is_active = Column(Boolean, default=True)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    
    splits = relationship("SettlementSplitRule", back_populates="rule_set", cascade="all, delete-orphan")

class SettlementSplitRule(Base):
    __tablename__ = "settlement_split_rules"
    split_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    rule_set_id = Column(String, ForeignKey("settlement_rule_sets.rule_set_id"), index=True)
    
    target_account = Column(String, nullable=False) # e.g. ABIA_STATE_TREASURY
    split_type = Column(String, default="PERCENTAGE") # PERCENTAGE, FIXED_AMOUNT, RESIDUAL
    value = Column(Float, nullable=False) # e.g. 0.70 for 70% or 50.00 for $50
    category = Column(String, default="REVENUE") # REVENUE, TAX, FEE
    
    priority = Column(Integer, default=0) # 0 executes first
    
    created_at = Column(DateTime, default=datetime.utcnow)
    
    rule_set = relationship("SettlementRuleSet", back_populates="splits")

class ReconState(Base):
    """System State for Reconciliation"""
    __tablename__ = "recon_state"
    __table_args__ = {'extend_existing': True}
    state_id = Column(String, primary_key=True, default="1")
    last_sync = Column(DateTime)
    status = Column(String)
