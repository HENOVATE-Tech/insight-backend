
from pydantic import BaseModel, Field, field_validator
from typing import List, Optional, Dict, Literal
from datetime import datetime
from uuid import UUID, uuid4

class Dataset(BaseModel):
    dataset_id: str
    tenant_id: str
    user_id: str
    name: str
    tag_id: Optional[str]
    type: str # SINGLE, BATCH
    source_type: Optional[str]
    status: str
    file_manifest: List[Dict]
    processing_notes: Optional[str] = None
    created_at: datetime
    
    class Config:
        from_attributes = True

class IngestionResult(BaseModel):
    status: str
    dataset_name: str
    metrics: dict

class RawTransaction(BaseModel):
    """
    The universal data structure for a transaction as it enters the system.
    Regardless of source (Push/Pull/Upload), data maps to this before queuing.
    """
    trace_id: UUID = Field(default_factory=uuid4, description="Internal unique trace ID")
    tenant_id: str = Field(..., description="The unique identifier for the client (e.g., GOV_LAGOS)")
    source_type: Literal["push", "pull", "upload"]
    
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
    ingestion_mode: Literal["PUSH", "PULL", "UPLOAD"]
    
    # Entities
    sender_id: Optional[str] = None
    receiver_id: Optional[str] = None
    
    # Enrichment Fields
    description: Optional[str] = None
    category: Optional[str] = None
    channel: Optional[str] = None
    status: Literal["SUCCESS", "FAILED", "PENDING"] = "SUCCESS"
    
    # Settlement Fields
    settlement_amount: Optional[float] = None
    settlement_ref: Optional[str] = None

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
    # Revenue Management (Government & Tax)
    revenue_head: Optional[str] = None
    revenue_head_name: Optional[str] = None # Added for GovTech
    agency_code: Optional[str] = None
    mda_id: Optional[str] = None # Added for GovTech
    mda_name: Optional[str] = None # Added for GovTech
    assessment_id: Optional[str] = None
    tax_payer_id: Optional[str] = None
    payer_type: Optional[str] = None # Added for GovTech
    payment_item_code: Optional[str] = None
    
    # Identity (GovTech)
    nin: Optional[str] = None
    bvn: Optional[str] = None
    business_reg_no: Optional[str] = None
    
    # Deep Government Semantics
    rrr_number: Optional[str] = None
    fiscal_year: Optional[str] = None
    economic_segment: Optional[str] = None
    admin_segment: Optional[str] = None
    programme_segment: Optional[str] = None
    location_segment: Optional[str] = None

    # Financials (GovTech)
    net_amount: Optional[float] = None # Added for GovTech
    exchange_rate: Optional[float] = None # Fintech
    transaction_purpose: Optional[str] = None # Fintech

    # Wallet / Account Mapping (Fintech)
    source_account_id: Optional[str] = None
    destination_account_id: Optional[str] = None
    source_account_type: Optional[str] = None
    destination_account_type: Optional[str] = None
    opening_balance: Optional[float] = None
    closing_balance: Optional[float] = None
    available_balance_after: Optional[float] = None

    # User & KYC (Fintech)
    customer_type: Optional[str] = None
    kyc_level: Optional[str] = None

    # Risk & Compliance
    velocity_flag: Optional[str] = None
    aml_flag: Optional[str] = None
    sanction_check_status: Optional[str] = None
    compliance_status: Optional[str] = None

    # Disputes
    dispute_id: Optional[str] = None
    chargeback_status: Optional[str] = None
    support_ticket_id: Optional[str] = None

    # --- EXTENDED CANONICAL FIELDS (Matching Gov Schema) ---
    
    # 2. Transaction Identity
    internal_transaction_id: Optional[str] = None
    batch_reference: Optional[str] = None
    
    # 3. Monetary Amounts (Extended)
    gross_amount: Optional[float] = None
    expected_amount: Optional[float] = None
    settled_amount: Optional[float] = None
    variance_amount: Optional[float] = None
     
    # 4. Dates
    transaction_date: Optional[datetime] = None
    posting_date: Optional[datetime] = None
    reversal_date: Optional[datetime] = None

    # 5. Flow & Status
    debit_credit_indicator: Optional[str] = None
    transaction_type: Optional[str] = None
    reversal_flag: Optional[bool] = None
    partial_flag: Optional[bool] = None

    # 6. Channel
    collection_channel: Optional[str] = None
    payment_gateway: Optional[str] = None
    agent_id: Optional[str] = None 

    # 7. Actors
    payer_identifier: Optional[str] = None
    collector_identifier: Optional[str] = None
    merchant_identifier: Optional[str] = None
    beneficiary_identifier: Optional[str] = None
    organization_unit: Optional[str] = None
    location_code: Optional[str] = None

    # 8. Revenue Classification
    revenue_stream: Optional[str] = None
    legal_basis_code: Optional[str] = None
    revenue_category: Optional[str] = None
    revenue_code: Optional[str] = None
    revenue_name: Optional[str] = None

    # 9. Revenue Ownership
    revenue_owner_entity: Optional[str] = None
    collecting_entity: Optional[str] = None
    beneficiary_entity: Optional[str] = None
    revenue_account_type: Optional[str] = None
    fiscal_jurisdiction: Optional[str] = None

    # 10. Revenue Recognition
    revenue_recognition_status: Optional[str] = None
    revenue_recognition_date: Optional[datetime] = None
    recognition_trigger: Optional[str] = None
    recognition_method: Optional[str] = None

    # 11. Revenue Splitting
    revenue_gross_amount: Optional[float] = None
    revenue_net_amount: Optional[float] = None
    revenue_retained_amount: Optional[float] = None
    revenue_shared_amount: Optional[float] = None
    revenue_leakage_amount: Optional[float] = None
    revenue_split_rule_id: Optional[str] = None
    revenue_split_ratio: Optional[float] = None
    revenue_split_amount: Optional[float] = None
    revenue_split_beneficiary: Optional[str] = None
    revenue_split_status: Optional[str] = None

    # 12. Fiscal Budget
    budget_code: Optional[str] = None
    appropriation_code: Optional[str] = None
    fiscal_period: Optional[str] = None

    # 13. Settlement Assurance
    settlement_account_type: Optional[str] = None
    settlement_channel: Optional[str] = None
    is_confirmed_in_gifmis: Optional[bool] = None
    leakage_alert: Optional[bool] = None
    settlement_confidence_score: Optional[int] = None
    
    transaction_status: Optional[str] = None
    economic_intent: Optional[str] = None

    # Fintech Specifics
    service_charge_amount: Optional[float] = None
    fx_spread: Optional[float] = None
    msp_name: Optional[str] = None # PSP Name
    provider_reference: Optional[str] = None
    session_id: Optional[str] = None
    device_id: Optional[str] = None

    # Wallet
    wallet_type: Optional[str] = None
    wallet_balance_before: Optional[float] = None
    wallet_balance_after: Optional[float] = None
    float_account_indicator: Optional[bool] = None

    # Lending
    loan_id: Optional[str] = None
    loan_type: Optional[str] = None
    principal_amount: Optional[float] = None
    interest_rate: Optional[float] = None
    interest_amount: Optional[float] = None
    repayment_amount: Optional[float] = None
    outstanding_balance: Optional[float] = None
    loan_status: Optional[str] = None

    # Investment
    investment_account_id: Optional[str] = None
    investment_type: Optional[str] = None
    instrument_code: Optional[str] = None
    units_quantity: Optional[float] = None
    unit_price: Optional[float] = None
    market_value: Optional[float] = None
    yield_amount: Optional[float] = None
    maturity_date: Optional[datetime] = None

    # Trading
    trade_id: Optional[str] = None
    asset_class: Optional[str] = None
    symbol: Optional[str] = None
    order_type: Optional[str] = None
    order_quantity: Optional[float] = None
    executed_price: Optional[float] = None
    executed_value: Optional[float] = None
    trade_status: Optional[str] = None

    # Regulatory
    regulator_code: Optional[str] = None
    reporting_category: Optional[str] = None
    reporting_period: Optional[str] = None

    # Banking Specifics
    rrn: Optional[str] = None
    swift_mt_reference: Optional[str] = None
    vat_amount: Optional[float] = None
    stamp_duty_amount: Optional[float] = None
    reversal_reason: Optional[str] = None
    channel_reference: Optional[str] = None
    atm_terminal_id: Optional[str] = None
    branch_code: Optional[str] = None
    
    # Banking Accounts
    source_account_number: Optional[str] = None
    destination_account_number: Optional[str] = None
    account_status: Optional[str] = None
    nostro_account: Optional[str] = None
    
    # Cards
    card_pan_masked: Optional[str] = None
    card_network: Optional[str] = None
    authorization_code: Optional[str] = None
    chargeback_flag: Optional[bool] = None

    # Treasury & FX
    fx_transaction_type: Optional[str] = None
    treasury_book: Optional[str] = None
    hedging_indicator: Optional[bool] = None

    # Trade Finance
    trade_reference: Optional[str] = None
    issuing_bank: Optional[str] = None
    # instrument_type shared with Fintech
    # beneficiary_name shared with Gov

    # Clearing
    clearing_system: Optional[str] = None
    clearing_reference: Optional[str] = None
    settlement_bank: Optional[str] = None

    # Banking Reg
    cash_reserve_impact: Optional[float] = None
    liquidity_ratio_impact: Optional[float] = None
    sanctions_screening_status: Optional[str] = None

    # MFB
    mfb_classification: Optional[str] = None
    group_lending_indicator: Optional[bool] = None
    agent_banking_flag: Optional[bool] = None
    
    # Settlement (Standard)
    settlement_status: Optional[str] = None
    settlement_batch_id: Optional[str] = None
    settlement_account: Optional[str] = None
    settlement_date: Optional[datetime] = None

    # Core Banking (Ledger)
    transaction_code: Optional[str] = None
    posting_type: Optional[str] = None
    debit_account_no: Optional[str] = None
    credit_account_no: Optional[str] = None
    debit_gl_account: Optional[str] = None
    credit_gl_account: Optional[str] = None
    instrument_type: Optional[str] = None
    instrument_reference: Optional[str] = None
    value_date: Optional[datetime] = None
    posting_date: Optional[datetime] = None
    authorized_by: Optional[str] = None

    # Inter-Bank (Switch / NIBSS)
    network_transaction_id: Optional[str] = None
    sending_bank_code: Optional[str] = None
    receiving_bank_code: Optional[str] = None
    message_type_indicator: Optional[str] = None # MTI
    processing_code: Optional[str] = None
    response_code: Optional[str] = None
    retrieval_reference_number: Optional[str] = None # RRN
    trace_audit_number: Optional[str] = None # STAN

    # Central Bank / Regulatory
    rtgs_reference: Optional[str] = None
    finality_flag: Optional[str] = None
    pep_flag: Optional[str] = None
    
    # Forensic & Traceability
    network_latency: Optional[int] = None
    ledger_partition: Optional[str] = None
    settlement_id: Optional[str] = None

    # Settlement & Commission
    commission_amount: Optional[float] = 0.0
    settlement_splits: Optional[list] = []

    # Source Integrity
    api_event_id: Optional[str] = None
    data_hash: Optional[str] = None
    absence_classification: Optional[str] = None
    confidence_reason: Optional[str] = None

    @field_validator('amount_major')
    def validate_amount(cls, v):
        if v < 0:
            raise ValueError('Amount cannot be negative')
        return v
