from pydantic import BaseModel
from typing import List, Optional
from datetime import datetime

class ScheduledReportBase(BaseModel):
    name: str
    description: Optional[str] = None
    query: str
    schedule_type: str = "DAILY"
    cron_expression: Optional[str] = None
    delivery_method: str = "EMAIL"
    recipients: List[str] = []
    is_active: bool = True

class ScheduledReportCreate(ScheduledReportBase):
    pass

class ScheduledReportUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    query: Optional[str] = None
    schedule_type: Optional[str] = None
    cron_expression: Optional[str] = None
    delivery_method: Optional[str] = None
    recipients: Optional[List[str]] = None
    is_active: Optional[bool] = None

class ScheduledReport(ScheduledReportBase):
    id: str
    tenant_id: str
    last_run_at: Optional[datetime] = None
    next_run_at: Optional[datetime] = None
    created_at: datetime
    
    class Config:
        from_attributes = True

class ReportExecution(BaseModel):
    id: str
    report_id: str
    status: str
    executed_at: datetime
    execution_time_ms: Optional[int] = None
    result_summary: Optional[dict] = None
    error_message: Optional[str] = None
    file_path: Optional[str] = None

    class Config:
        from_attributes = True
