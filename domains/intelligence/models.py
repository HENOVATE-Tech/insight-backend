
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text, UniqueConstraint
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

# --- Feature Store (Hot) ---
class OnlineFeature(Base):
    """
    Online Feature Store. 
    Served from Redis usually, but persisted here for recovery.
    """
    __tablename__ = "online_features"
    __table_args__ = {'extend_existing': True}
    feature_key = Column(String, primary_key=True) # tenant_id:entity_type:entity_id:feature_name
    tenant_id = Column(String, index=True) 
    
    entity_type = Column(String) # transaction, account
    entity_id = Column(String)
    feature_name = Column(String)
    
    value = Column(Float) # Or JSON for complex features
    version = Column(Integer, default=1)
    
    computed_at = Column(DateTime, default=datetime.utcnow)

class FeatureDefinition(Base):
    """Metadata about features"""
    __tablename__ = "feature_definitions"
    __table_args__ = {'extend_existing': True}
    feature_code = Column(String, primary_key=True)
    description = Column(String)
    aggregation_window = Column(String) # 1h, 7d
    logic_sql = Column(Text) # The defining logic
    is_active = Column(Boolean, default=True)

class EntityProfile(Base):
    """Profile for Risk Scoring"""
    __tablename__ = "entity_profiles"
    __table_args__ = {'extend_existing': True}
    profile_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    entity_id = Column(String, index=True) # e.g. user_id or account_id
    entity_type = Column(String) # USER, MERCHANT, ACCOUNT
    
    # Statistical Baselines
    avg_daily_volume = Column(Float, default=0.0)
    std_dev_volume = Column(Float, default=0.0)
    avg_transaction_size = Column(Float, default=0.0)
    
    risk_score = Column(Float, default=0.0)
    last_updated = Column(DateTime, default=datetime.utcnow)
    created_at = Column(DateTime, default=datetime.utcnow)

# --- AI Model Registry (Control) ---
class AiModel(Base):
    __tablename__ = "ai_model_registry"
    __table_args__ = {'extend_existing': True}
    model_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True, nullable=True) # Null for Global Models
    
    name = Column(String, nullable=False)
    version = Column(String, nullable=False) # v1.0.0
    type = Column(String, default="ANOMALY_DETECTION") # FORECAST, CLASSIFICATION
    
    # Artifacts
    artifact_path = Column(String) # S3 Path to .pkl or .onnx
    requirements = Column(JSON) # {"gpu": true, "min_ram_gb": 8}
    
    # Performance Stats
    accuracy = Column(Float)
    latency_p95_ms = Column(Float)
    
    # Status
    status = Column(String, default="STAGING") # CANARY, ACTIVE, RETIRED
    
    created_at = Column(DateTime, default=datetime.utcnow)
    promoted_at = Column(DateTime, nullable=True)

class ModelDriftMetric(Base):
    """Tracks accuracy decay over time"""
    __tablename__ = "model_drift_metrics"
    __table_args__ = {'extend_existing': True}
    metric_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    model_id = Column(String, ForeignKey("ai_model_registry.model_id"), index=True)
    
    drift_type = Column(String) # DATA_DRIFT, PREDICTION_DRIFT
    metric_value = Column(Float)
    threshold = Column(Float)
    
    measured_at = Column(DateTime, default=datetime.utcnow)

# --- Legacy/Compat Models ---
class AnomalyEvent(Base):
    __tablename__ = "anomaly_events"
    __table_args__ = {'extend_existing': True}
    event_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
# ... [lines 98-116]
    created_at = Column(DateTime, default=datetime.utcnow)

class DecisionIntelligenceRule(Base):
    """
    User-defined heuristics for Risk and Business Intelligence.
    e.g., "Revenue Leakage" detection or "Suspicious Velocity" thresholds.
    """
    __tablename__ = "decision_intelligence_rules"
    __table_args__ = {'extend_existing': True}
    rule_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    
    name = Column(String, nullable=False) # e.g. "Gov Revenue Leakage"
    type = Column(String) # REVENUE_LEAKAGE, SUSPICIOUS_VELOCITY, COMPLIANCE_BREACH
    
    # Logic: {"threshold": 1000, "window_minutes": 60, "metric": "count"}
    logic_config = Column(JSON) 
    
    is_active = Column(Boolean, default=True)
    severity = Column(String, default="MEDIUM") # LOW, MEDIUM, HIGH, CRITICAL
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class QuarantinedRecord(Base):
    """Data that failed validation"""
    __tablename__ = "quarantined_records"
    __table_args__ = {'extend_existing': True}
    record_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    batch_id = Column(String, index=True, nullable=True) # If from a batch
    source_id = Column(String, index=True, nullable=True) # Added for API/File linkage
    
    source = Column(String) # e.g. "API", "CSV"
    filename = Column(String, nullable=True) # Added
    raw_payload = Column(JSON) # Changed from raw_data for consistency with Ingestion Service
    failure_reason = Column(Text)
    
    status = Column(String, default="OPEN") # Added: OPEN, RESOLVED, DISMISSED
    is_resolved = Column(Boolean, default=False)
    resolved_at = Column(DateTime, nullable=True)
    resolved_by = Column(String, nullable=True)
    
    created_at = Column(DateTime, default=datetime.utcnow)

# Alias for backward compatibility
ModelRegistry = AiModel
