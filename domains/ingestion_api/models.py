
from sqlalchemy import Column, String, Float, Boolean, DateTime, Date, Integer, Text, ForeignKey, BigInteger, JSON
from sqlalchemy.orm import relationship
from infrastructure.database.base import Base
from datetime import datetime
import uuid

def generate_uuid():
    return str(uuid.uuid4())

class CanonicalTransaction(Base):
    __tablename__ = "canonical_transactions"
    trace_id = Column(String, primary_key=True, index=True)
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    dataset_id = Column(String, index=True)
    source_id = Column(String, ForeignKey("source_configs.source_id"), index=True)
    batch_id = Column(String, index=True)
    external_ref_id = Column(String, index=True)
    
    amount_major = Column(Float, default=0.0)
    currency = Column(String, default="NGN")
    flow_direction = Column(String)
    event_type = Column(String)
    quality_score = Column(Float, default=1.0)
    
    transaction_timestamp = Column(DateTime)
    ingestion_timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    
    sender_id = Column(String, index=True)
    receiver_id = Column(String, index=True)
    description = Column(String)
    category = Column(String)
    channel = Column(String)
    status = Column(String)
    
    is_derived = Column(Boolean, default=False)
    parent_trace_id = Column(String)
    
    # Details
    location_city = Column(String)
    location_country = Column(String)
    ip_address = Column(String)
    bank_name = Column(String)
    bank_code = Column(String)
    account_number = Column(String)
    
    commission_amount = Column(Float, default=0.0)
    settlement_splits = Column(JSON)
    raw_payload = Column(JSON)
    error_message = Column(String)

class SourceConfig(Base):
    __tablename__ = "source_configs"
    source_id = Column(String, primary_key=True)
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    source_name = Column(String)
    transport_mode = Column(String) # API, FILE, DB
    source_type = Column(String) # TRANSACTION, MASTER_DATA
    category = Column(String)
    connection_config = Column(JSON)
    field_mapping = Column(JSON)
    schema_type = Column(String, default="RELATIONAL")
    automation_config = Column(JSON)
    pipeline_config = Column(JSON)
    is_active = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    deleted_at = Column(DateTime, nullable=True)

class ApiCredential(Base):
    __tablename__ = "api_credentials"
    cred_id = Column(String, primary_key=True)
    source_id = Column(String, ForeignKey("source_configs.source_id"), index=True)
    key_value = Column(String, index=True)
    scopes = Column(JSON)
    is_active = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class SourceHealthEvent(Base):
    __tablename__ = "source_health_events"
    event_id = Column(String, primary_key=True)
    source_id = Column(String, ForeignKey("source_configs.source_id"), index=True)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    status = Column(String) # UP, DOWN
    latency_ms = Column(Integer)
    error_message = Column(Text)
    stage_health = Column(JSON)


class GovernmentTransaction(Base):
    __tablename__ = "government_transactions"
    
    # 1. Primary Identity
    id = Column(String, primary_key=True, default=generate_uuid)
    tenant_id = Column(String, index=True, nullable=False)
    
    # 2. Transaction Identity & Linkage
    transaction_reference = Column(String, index=True)
    external_reference = Column(String, index=True)
    internal_transaction_id = Column(String)
    rrr_number = Column(String, index=True) # Remita/Gov specific
    trace_id = Column(String, index=True)
    batch_id = Column(String, index=True)
    batch_reference = Column(String)
    settlement_reference = Column(String)
    is_derived = Column(Boolean, default=False)
    parent_trace_id = Column(String, index=True, nullable=True)
    
    # 3. Monetary Amounts
    transaction_amount = Column(Float, nullable=False, default=0.0)
    gross_amount = Column(Float, default=0.0)
    net_amount = Column(Float, default=0.0)
    fee_amount = Column(Float, default=0.0)
    commission_amount = Column(Float, default=0.0)
    tax_amount = Column(Float, default=0.0)
    expected_amount = Column(Float, default=0.0)
    settled_amount = Column(Float, default=0.0)
    variance_amount = Column(Float, default=0.0)
    currency = Column(String, default="NGN")

    # 4. Date & Time
    transaction_timestamp = Column(DateTime, index=True)
    transaction_date = Column(Date)
    value_date = Column(Date)
    posting_date = Column(Date)
    settlement_date = Column(Date)
    reversal_date = Column(Date)
    
    # 5. Flow, Status & Intent
    debit_credit_indicator = Column(String(10)) # DEBIT / CREDIT
    transaction_type = Column(String) # PAYMENT, REFUND, ADJUSTMENT
    transaction_status = Column(String) # SUCCESS, FAILED, PENDING
    settlement_status = Column(String) # PENDING, PARTIAL, SETTLED
    reversal_flag = Column(Boolean, default=False)
    partial_flag = Column(Boolean, default=False)
    
    # 6. Channel & Routing
    collection_channel = Column(String) # POS, USSD, WEB
    payment_gateway = Column(String) # REMITA, INTERSWITCH, SYSTEMSPECS
    bank_code = Column(String)
    account_number = Column(String)
    terminal_id = Column(String)
    agent_id = Column(String)
    
    # 7. Actors & Ownership
    payer_identifier = Column(String)
    collector_identifier = Column(String)
    merchant_identifier = Column(String)
    beneficiary_identifier = Column(String)
    organization_unit = Column(String) # MDA, Department
    location_code = Column(String)
    
    # 8. Revenue Identification (Gov Specific)
    revenue_code = Column(String, index=True)
    revenue_name = Column(String)
    revenue_category = Column(String) # TAX, FINE, FEE
    revenue_head = Column(String)
    revenue_stream = Column(String)
    legal_basis_code = Column(String)
    
    # 9. Revenue Ownership
    revenue_owner_entity = Column(String)
    collecting_entity = Column(String)
    beneficiary_entity = Column(String)
    revenue_account_type = Column(String) # TSA, DEDICATED
    fiscal_jurisdiction = Column(String) # FEDERAL, STATE, LGA
    
    # 10. Revenue Recognition
    revenue_recognition_status = Column(String)
    revenue_recognition_date = Column(Date)
    recognition_trigger = Column(String)
    recognition_method = Column(String)
    
    # 11. Revenue Splitting
    revenue_gross_amount = Column(Float, default=0.0)
    revenue_net_amount = Column(Float, default=0.0)
    revenue_retained_amount = Column(Float, default=0.0)
    revenue_shared_amount = Column(Float, default=0.0)
    revenue_leakage_amount = Column(Float, default=0.0)
    revenue_split_rule_id = Column(String)
    revenue_split_ratio = Column(Float)
    revenue_split_amount = Column(Float)
    revenue_split_beneficiary = Column(String)
    revenue_split_status = Column(String)
    
    # 12. Fiscal Context (Gov Budgeting)
    fiscal_year = Column(Integer)
    fiscal_period = Column(String)
    budget_code = Column(String)
    appropriation_code = Column(String)
    
    # 13. NCOA / Compliance
    admin_segment = Column(String)
    economic_segment = Column(String)
    programme_segment = Column(String)
    location_segment = Column(String)
    
    # 14. Settlement Assurance
    settlement_account_type = Column(String)
    settlement_channel = Column(String)
    is_confirmed_in_gifmis = Column(Boolean, default=False)
    leakage_alert = Column(Boolean, default=False)
    settlement_confidence_score = Column(Integer, default=0)
    
    # 15. Audit Trail
    source_system_name = Column(String)
    source_record_id = Column(String)
    api_event_id = Column(String)
    file_row_number = Column(Integer)
    ingestion_timestamp = Column(DateTime, default=datetime.utcnow)
    data_hash = Column(String)
    
    # 16. Confidence & Absence
    confidence_score = Column(Integer, default=100)
    confidence_reason = Column(String)
    absence_classification = Column(String)
    
    raw_payload = Column(JSON) # Store original raw data for fidelity

    # Foreign Keys
    # dataset_id = Column(String, ForeignKey("datasets.dataset_id"), nullable=True) # Optional for now

class FintechTransaction(Base):
    __tablename__ = "fintech_transactions"
    
    # 1. Primary Identity
    id = Column(String, primary_key=True, default=generate_uuid)
    tenant_id = Column(String, index=True, nullable=False)
    
    # 2. Transaction Identity
    transaction_reference = Column(String, index=True)
    external_reference = Column(String, index=True)
    internal_transaction_id = Column(String)
    provider_reference = Column(String)
    trace_id = Column(String, index=True)
    session_id = Column(String)
    batch_id = Column(String, index=True)
    batch_reference = Column(String)
    is_derived = Column(Boolean, default=False)
    parent_trace_id = Column(String, index=True, nullable=True)

    # 3. Monetary & Currency
    transaction_amount = Column(Float, nullable=False, default=0.0)
    gross_amount = Column(Float, default=0.0)
    net_amount = Column(Float, default=0.0)
    fee_amount = Column(Float, default=0.0)
    service_charge_amount = Column(Float, default=0.0)
    commission_amount = Column(Float, default=0.0)
    tax_amount = Column(Float, default=0.0)
    currency_code = Column(String, default="NGN")
    exchange_rate = Column(Float)
    fx_spread = Column(Float)

    # 4. Time & Lifecycle
    transaction_timestamp = Column(DateTime, index=True)
    transaction_date = Column(Date)
    value_date = Column(Date)
    posting_date = Column(Date)
    settlement_date = Column(Date)
    maturity_date = Column(Date)
    reversal_date = Column(Date)

    # 5. Flow & Status
    debit_credit_indicator = Column(String(10))
    transaction_type = Column(String)
    transaction_status = Column(String)
    settlement_status = Column(String)
    economic_intent = Column(String)
    reversal_flag = Column(Boolean, default=False)
    partial_flag = Column(Boolean, default=False)

    # 6. Payments & PSP
    payment_channel = Column(String)
    payment_method = Column(String)
    psp_name = Column(String)
    gateway_name = Column(String)
    bank_code = Column(String)
    account_number = Column(String)
    terminal_id = Column(String)
    device_id = Column(String)
    ip_address = Column(String)

    # 7. Wallet & Stored Value
    wallet_id = Column(String, index=True)
    wallet_type = Column(String)
    wallet_balance_before = Column(Float)
    wallet_balance_after = Column(Float)
    float_account_indicator = Column(Boolean)

    # 8. Lending & Credit
    loan_id = Column(String, index=True)
    loan_type = Column(String)
    principal_amount = Column(Float)
    interest_rate = Column(Float)
    interest_amount = Column(Float)
    repayment_amount = Column(Float)
    outstanding_balance = Column(Float)
    loan_status = Column(String)

    # 9. Wealth Management & Investment
    investment_account_id = Column(String)
    investment_type = Column(String)
    instrument_code = Column(String)
    units_quantity = Column(Float)
    unit_price = Column(Float)
    market_value = Column(Float)
    yield_amount = Column(Float)

    # 10. Trading & Market Operations
    trade_id = Column(String)
    asset_class = Column(String)
    symbol = Column(String)
    order_type = Column(String)
    order_quantity = Column(Float)
    executed_price = Column(Float)
    executed_value = Column(Float)
    trade_status = Column(String)

    # 11. Risk, Fraud & Compliance
    risk_score = Column(Integer)
    fraud_flag = Column(Boolean, default=False)
    aml_flag = Column(Boolean, default=False)
    kyc_level = Column(String)
    compliance_status = Column(String)

    # 12. Regulatory & Reporting
    regulator_code = Column(String)
    reporting_category = Column(String)
    reporting_period = Column(String)

    # 13. Source & Integrity
    source_system_name = Column(String)
    source_record_id = Column(String)
    api_event_id = Column(String)
    ingestion_timestamp = Column(DateTime, default=datetime.utcnow)
    data_hash = Column(String)

    # 14. Confidence & Absence
    confidence_score = Column(Integer, default=100)
    confidence_reason = Column(String)
    absence_classification = Column(String)

    raw_payload = Column(JSON)

class BankTransaction(Base):
    __tablename__ = "bank_transactions"
    
    # 1. Primary Identity
    id = Column(String, primary_key=True, default=generate_uuid)
    tenant_id = Column(String, index=True, nullable=False)
    
    # 2. Transaction Identity
    transaction_reference = Column(String, index=True)
    external_reference = Column(String, index=True)
    internal_transaction_id = Column(String)
    rrn = Column(String, index=True)
    swift_mt_reference = Column(String)
    trace_id = Column(String, index=True)
    batch_id = Column(String, index=True)
    batch_reference = Column(String)
    is_derived = Column(Boolean, default=False)
    parent_trace_id = Column(String, index=True, nullable=True)
    
    # 3. Monetary & Currency
    transaction_amount = Column(Float, nullable=False, default=0.0)
    debit_amount = Column(Float, default=0.0)
    credit_amount = Column(Float, default=0.0)
    fee_amount = Column(Float, default=0.0)
    vat_amount = Column(Float, default=0.0)
    stamp_duty_amount = Column(Float, default=0.0)
    interest_amount = Column(Float, default=0.0)
    currency_code = Column(String, default="NGN")
    exchange_rate = Column(Float)
    fx_spread = Column(Float)

    # 4. Time & Lifecycle
    transaction_timestamp = Column(DateTime, index=True)
    transaction_date = Column(Date)
    value_date = Column(Date)
    posting_date = Column(Date)
    settlement_date = Column(Date)
    maturity_date = Column(Date)
    reversal_date = Column(Date)

    # 5. Nature & Status
    debit_credit_indicator = Column(String(10))
    transaction_type = Column(String)
    transaction_status = Column(String)
    settlement_status = Column(String)
    reversal_flag = Column(Boolean, default=False)
    reversal_reason = Column(String)

    # 6. Channels
    channel = Column(String)
    channel_reference = Column(String)
    atm_terminal_id = Column(String)
    pos_terminal_id = Column(String)
    branch_code = Column(String)

    # 7. Account & Deposit
    source_account_number = Column(String)
    destination_account_number = Column(String)
    account_type = Column(String) # For the primary account in context
    account_balance_before = Column(Float)
    account_balance_after = Column(Float)
    account_status = Column(String)

    # 8. Cards & Electronic
    card_pan_masked = Column(String)
    card_type = Column(String)
    card_network = Column(String)
    authorization_code = Column(String)
    chargeback_flag = Column(Boolean, default=False)

    # 9. Loans & Credit
    loan_id = Column(String, index=True)
    loan_type = Column(String)
    principal_amount = Column(Float) # Overlaps with Fintech but kept for completeness
    interest_rate = Column(Float)
    outstanding_balance = Column(Float)
    loan_status = Column(String)

    # 10. Treasury & FX
    fx_transaction_type = Column(String)
    nostro_account = Column(String)
    treasury_book = Column(String)
    hedging_indicator = Column(Boolean)

    # 11. Trade Finance
    trade_reference = Column(String)
    instrument_type = Column(String)
    issuing_bank = Column(String)
    beneficiary_name = Column(String)

    # 12. Interbank & Clearing
    clearing_system = Column(String)
    clearing_reference = Column(String)
    settlement_bank = Column(String)
    
    # 13. Regulatory & Central Bank
    regulator = Column(String)
    cash_reserve_impact = Column(Float)
    liquidity_ratio_impact = Column(Float)

    # 14. Microfinance & Inclusive
    mfb_classification = Column(String)
    group_lending_indicator = Column(Boolean)
    agent_banking_flag = Column(Boolean)

    # 15. Risk & Compliance
    transaction_risk_score = Column(Integer)
    fraud_flag = Column(Boolean, default=False)
    aml_flag = Column(Boolean, default=False)
    sanctions_screening_status = Column(String)

    # 16. Audit
    source_system = Column(String)
    source_record_id = Column(String)
    ingestion_timestamp = Column(DateTime, default=datetime.utcnow)
    data_hash = Column(String)
    
    # 17. Confidence
    confidence_score = Column(Integer, default=100)
    confidence_reason = Column(String)
    absence_classification = Column(String)

    raw_payload = Column(JSON)
