
from infrastructure.database.base import Base
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text, UniqueConstraint, Numeric
from sqlalchemy.orm import relationship
from datetime import datetime
from uuid import uuid4

class MetricDefinition(Base):
    __tablename__ = "metric_definitions"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    name = Column(String, unique=True, index=True)
    category = Column(String)  # Operational, Risk, Financial, etc.
    definition = Column(Text)
    formula = Column(String)
    query = Column(Text)
    unit = Column(String)
    owner = Column(String)
    trend = Column(String, default="neutral")
    impact = Column(String) # Critical, High, Medium, Low
    frequency = Column(String)
    source = Column(String)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)

class UserLoginHistory(Base):
    __tablename__ = "user_login_history"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    user_id = Column(String, index=True)
    ip_address = Column(String)
    user_agent = Column(String)
    success = Column(Boolean)
    login_at = Column(DateTime, default=datetime.utcnow)

class DataChangeLog(Base):
    __tablename__ = "data_change_logs"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    table_name = Column(String)
    record_id = Column(String)
    field_name = Column(String)
    old_value = Column(Text)
    new_value = Column(Text)
    changed_at = Column(DateTime, default=datetime.utcnow)

class SystemConfigChange(Base):
     __tablename__ = "system_config_changes"
     id = Column(String, primary_key=True, default=lambda: str(uuid4()))
     tenant_id = Column(String, index=True)
     config_key = Column(String)
     old_config = Column(JSON)
     new_config = Column(JSON)
     updated_by = Column(String)
     updated_at = Column(DateTime, default=datetime.utcnow)

class AmlRiskProfile(Base):
    __tablename__ = "aml_risk_profiles"
    entity_id = Column(String, primary_key=True)
    tenant_id = Column(String, index=True)
    risk_score = Column(Float)
    risk_level = Column(String) # LOW, MEDIUM, HIGH, CRITICAL
    last_assessed_at = Column(DateTime, default=datetime.utcnow)

class AmlScreeningHit(Base):
    __tablename__ = "aml_screening_hits"
    hit_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    entity_name = Column(String)
    match_confidence = Column(Float)
    watchlist_source = Column(String)
    status = Column(String) # PENDING, CLEARED, DISMISSED
    hit_timestamp = Column(DateTime, default=datetime.utcnow)

class ReconMatch(Base):
    __tablename__ = "recon_matches"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    rule_set_id = Column(String)
    trace_id_a = Column(String)
    trace_id_b = Column(String)
    confidence_score = Column(Float)
    matched_at = Column(DateTime, default=datetime.utcnow)

class SystemDataLog(Base):
    __tablename__ = "system_data_logs"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    status = Column(String)          # SUCCESS, FAILED, WARNING, PENDING
    event_type = Column(String)      # INGESTION, RECON, ANOMALY, SYSTEM
    connector_source = Column(String)# e.g. API_GATEWAY_V1, SFTP_SECURE_SERVER
    payment_type = Column(String)    # BANK_TRANSFER, CARD_MASTERCARD, CRYPTO_USDT etc.
    category = Column(String)        # REVENUE, DISBURSEMENT, INTERNAL_TRANSFER
    amount = Column(Float, nullable=True)
    message = Column(Text)
    metadata_json = Column(JSON, nullable=True)

class Dashboard(Base):
    __tablename__ = "dashboards"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    title = Column(String)
    description = Column(Text)
    is_shared = Column(Boolean, default=False)
    tags = Column(JSON, default=list)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)
    widgets = relationship("DashboardWidget", cascade="all, delete-orphan", lazy="selectin")

class DashboardWidget(Base):
    __tablename__ = "dashboard_widgets"
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    dashboard_id = Column(String, ForeignKey("dashboards.id", ondelete="CASCADE"), index=True)
    title = Column(String)
    type = Column(String) # metric, chart-line, chart-bar, chart-area
    size = Column(String) # sm, md, lg, full
    metric_id = Column(String, nullable=True)
    data_key = Column(String, nullable=True)
    value = Column(String, nullable=True)
    change = Column(Float, nullable=True)
    description = Column(String, nullable=True)
    order = Column(Integer, default=0)
