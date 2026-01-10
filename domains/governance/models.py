from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text, UniqueConstraint, Enum
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

# --- 1. Tenant & Capacity (The Foundation) ---

class TenantConfig(Base):
    __tablename__ = "tenants"
    __table_args__ = {'extend_existing': True}
    tenant_id = Column(String, primary_key=True, index=True)
    name = Column(String, nullable=False)
    is_active = Column(Boolean, default=True)
    
    # Business Details
    tax_id = Column(String, nullable=True)
    primary_domain = Column(String, nullable=True)
    region = Column(String, default="US-East (N. Virginia)")
    base_currency = Column(String, default="NGN")
    sector = Column(String, default="GOVERNMENT")
    website = Column(String, nullable=True)
    country = Column(String, nullable=True)
    monthly_volume = Column(String, nullable=True)
    recon_currencies = Column(JSON, nullable=True)
    address = Column(String, nullable=True)
    company_size = Column(String, nullable=True)
    referral_source = Column(String, nullable=True)
    use_case = Column(String, nullable=True)
    
    # Status
    status = Column(String, default="TRIAL") # TRIAL, ACTIVE, SUSPENDED, DELINQUENT
    
    # Metadata
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class TenantCapacityPlan(Base):
     __tablename__ = "tenant_capacity_plans"
     __table_args__ = {'extend_existing': True}
     plan_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
     tenant_id = Column(String, ForeignKey("tenants.tenant_id"))
     
     tier_level = Column(String, default="STARTER")
     max_users = Column(Integer, default=5)
     max_storage_gb = Column(Integer, default=10)
     max_api_rps = Column(Integer, default=10)
     max_ingest_tps = Column(Integer, default=50)

class TenantRateLimit(Base):
     __tablename__ = "tenant_rate_limits"
     __table_args__ = {'extend_existing': True}
     limit_id = Column(String, primary_key=True)

class TenantFeatureFlags(Base):
     __tablename__ = "tenant_feature_flags"
     __table_args__ = {'extend_existing': True}
     flag_id = Column(String, primary_key=True)

# --- 2. Users & Access (RBAC) ---

class UserAccount(Base):
    __tablename__ = "users"
    # __table_args__ = {'extend_existing': True} # REMOVED TO PREVENT AMBIGUITY
    user_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    
    # Identity
    email = Column(String, unique=True, index=True)
    custom_id = Column(String, unique=True, index=True, nullable=True) # e.g. staff_001
    supabase_id = Column(String, unique=True, index=True, nullable=True) # Supabase UUID
    password_hash = Column(String, nullable=True)
    auth_provider = Column(String, default="EMAIL")
    
    # Profile
    name = Column(String, nullable=True)
    phone = Column(String, nullable=True)
    job_title = Column(String, nullable=True)
    department = Column(String, nullable=True)
    theme = Column(String, default="light")
    
    # Access
    role = Column(String, default="VIEWER") # High-level role
    is_active = Column(Boolean, default=True)
    is_locked = Column(Boolean, default=False)
    status = Column(String, default="PENDING") # PENDING, ACTIVE, SUSPENDED
    
    # Security
    last_login = Column(DateTime, nullable=True)
    mfa_enabled = Column(Boolean, default=False)
    mfa_secret = Column(String, nullable=True)
    
    created_at = Column(DateTime, default=datetime.utcnow)

# --- 3. Others (Restored) ---

class ApiKey(Base):
    __tablename__ = "api_keys"
    __table_args__ = {'extend_existing': True}
    key_id = Column(String, primary_key=True)

class ApiSource(Base):
    __tablename__ = "api_sources"
    __table_args__ = {'extend_existing': True}
    source_id = Column(String, primary_key=True)

class SystemPolicy(Base):
    __tablename__ = "compliance_policies"
    __table_args__ = {'extend_existing': True}
    policy_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    name = Column(String, nullable=False)
    category = Column(String, nullable=True) # Access Control, Data Governance
    description = Column(String, nullable=True)
    status = Column(String, default="COMPLIANT") # COMPLIANT, NON_COMPLIANT, AT_RISK
    risk_level = Column(String, default="LOW") # LOW, MEDIUM, HIGH, CRITICAL
    created_at = Column(DateTime, default=datetime.utcnow)

class EvidenceItem(Base):
    __tablename__ = "evidence_items"
    __table_args__ = {'extend_existing': True}
    item_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    section_id = Column(String, nullable=True) # Linking to frontend sections like 'sec-1'
    name = Column(String, nullable=False)
    description = Column(String, nullable=True)
    status = Column(String, default="PENDING") # VERIFIED, PENDING, MISSING
    owner = Column(String, nullable=True)
    last_updated = Column(DateTime, default=datetime.utcnow)

class ComplianceReport(Base):
    __tablename__ = "compliance_reports"
    __table_args__ = {'extend_existing': True}
    report_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    title = Column(String, nullable=False)
    type = Column(String, nullable=True) # SOC2, GDPR, etc
    file_url = Column(String, nullable=True)
    file_size = Column(String, nullable=True)
    status = Column(String, default="DRAFT") # DRAFT, FINAL
    generated_at = Column(DateTime, default=datetime.utcnow)

class RegulatoryGrant(Base):
    __tablename__ = "regulatory_grants"
    __table_args__ = {'extend_existing': True}
    grant_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    grantee_name = Column(String, nullable=False)
    grantee_email = Column(String, nullable=False)
    role = Column(String, default="AUDITOR")
    status = Column(String, default="ACTIVE") # ACTIVE, EXPIRED
    expires_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class AuditLog(Base):
    __tablename__ = "audit_logs"
    __table_args__ = {'extend_existing': True}
    log_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    user_id = Column(String, index=True)
    action = Column(String, nullable=False)
    details = Column(JSON, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class Subscription(Base):
    __tablename__ = "subscriptions"
    __table_args__ = {'extend_existing': True}
    subscription_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True, unique=True)
    plan_id = Column(String, index=True)
    plan_name = Column(String)
    status = Column(String, default="trial")
    billing_cycle = Column(String, default="monthly")
    price_per_month = Column(Float)
    currency = Column(String, default="USD")
    trial_start = Column(DateTime, nullable=True)
    trial_end = Column(DateTime, nullable=True)
    current_period_start = Column(DateTime, nullable=True)
    current_period_end = Column(DateTime, nullable=True)
    cancelled_at = Column(DateTime, nullable=True)
    payment_method = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class Payment(Base):
    __tablename__ = "payments"
    __table_args__ = {'extend_existing': True}
    payment_id = Column(String, primary_key=True)
