
from pydantic import BaseModel
from typing import List, Optional, Any, Dict
from datetime import datetime

class QueryRequest(BaseModel):
    query: str
    limit: int = 100

class QueryResult(BaseModel):
    columns: List[str]
    rows: List[Dict[str, Any]]
    execution_time_ms: float
    total_rows: int

class MetricBase(BaseModel):
    name: str
    category: str
    definition: str
    formula: str
    query: str
    unit: str
    owner: str
    trend: str = "neutral"
    impact: str # Critical, High, Medium, Low
    frequency: str
    source: str

class MetricCreate(MetricBase):
    pass

class MetricUpdate(BaseModel):
    name: Optional[str] = None
    category: Optional[str] = None
    definition: Optional[str] = None
    formula: Optional[str] = None
    query: Optional[str] = None
    unit: Optional[str] = None
    owner: Optional[str] = None
    trend: Optional[str] = None
    impact: Optional[str] = None
    frequency: Optional[str] = None
    source: Optional[str] = None

class MetricResponse(MetricBase):
    id: str
    tenant_id: Optional[str] = None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True

class DashboardWidgetBase(BaseModel):
    title: str
    type: str
    size: str
    metric_id: Optional[str] = None
    data_key: Optional[str] = None
    value: Optional[str] = None
    change: Optional[float] = None
    description: Optional[str] = None
    order: Optional[int] = 0

class DashboardWidgetCreate(DashboardWidgetBase):
    pass

class DashboardWidgetResponse(DashboardWidgetBase):
    id: str
    dashboard_id: str

    class Config:
        from_attributes = True

class DashboardBase(BaseModel):
    title: str
    description: str
    is_shared: bool = False
    tags: List[str] = []

class DashboardCreate(DashboardBase):
    widgets: List[DashboardWidgetCreate] = []

class DashboardUpdate(BaseModel):
    title: Optional[str] = None
    description: Optional[str] = None
    is_shared: Optional[bool] = None
    tags: Optional[List[str]] = None
    widgets: Optional[List[DashboardWidgetCreate]] = None

class DashboardResponse(DashboardBase):
    id: str
    tenant_id: str
    created_at: datetime
    updated_at: datetime
    widgets: List[DashboardWidgetResponse] = []

    class Config:
        from_attributes = True

class DashboardListResponse(BaseModel):
    dashboards: List[DashboardResponse]

class MetricListResponse(BaseModel):
    metrics: List[MetricResponse]
