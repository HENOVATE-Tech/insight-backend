
from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from datetime import datetime

# --- Dashboard Schemas ---
class DashboardStats(BaseModel):
    total_transactions: int
    anomalies_detected: int
    critical_alerts: int
    system_status: str
    total_volume: float
    active_users: int
    detection_rate: float
    total_commission: float
    quarantined_records: int
    ingestion_success_rate: float
    velocity_tpm: float
    risk_exposure_index: float
    anomaly_density: float
    confidence_calibration: float
    regional_health_score: float
    audit_log_count: int

class AlertItem(BaseModel):
    event_id: str
    created_at: datetime
    entity_id: str
    severity: str
    anomaly_type: str
    human_explanation: str
    confidence_score: float
    rule_version: str

    class Config:
        from_attributes = True

class TimeSeriesData(BaseModel):
    timestamp: str
    inflow: int
    outflow: int
    anomalies: int

class TopEntity(BaseModel):
    entity_id: str
    transaction_count: int
    total_amount: float
    risk_score: float

class SystemHealth(BaseModel):
    component: str
    status: str
    latency: str
    uptime: str
    buffer_health: Optional[str] = None

class OverviewResponse(BaseModel):
    stats: DashboardStats
    time_series: List[TimeSeriesData]
    recent_alerts: List[AlertItem]
    top_entities: List[TopEntity]
    system_health: List[SystemHealth]
    subscription_info: Optional[Dict[str, Any]]

# --- Risk Schemas ---
class RiskScoreResponse(BaseModel):
    overall_risk_score: float
    risk_level: str
    risk_factors: dict
    flags: list
    evaluated_at: str

class EntityRiskResponse(BaseModel):
    entity_id: str
    risk_level: str
    total_transactions: int
    total_volume: float
    anomaly_count: int
    anomaly_ratio: float
    evaluated_at: str

# --- Feedback Loop Schemas ---
class FeatureImpact(BaseModel):
    name: str
    impact: float

class EnsembleVerdict(BaseModel):
    model: str
    score: float

class AnomalyFeedbackItem(BaseModel):
    event_id: str
    trace_id: Optional[str]
    entity_id: str
    anomaly_type: str
    severity: str
    human_explanation: str
    confidence_score: float
    status: str
    created_at: datetime
    model_version: Optional[str]
    
    # Optional detailed fields
    features: List[FeatureImpact] = []
    ensemble_scores: List[EnsembleVerdict] = []
    
    class Config:
        from_attributes = True

class FeedbackSubmission(BaseModel):
    human_label: str # TRUE_POSITIVE, FALSE_POSITIVE
    internal_notes: Optional[str] = None
    status: str = "LEARNED"
