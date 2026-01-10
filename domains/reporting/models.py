from sqlalchemy import Column, String, Integer, JSON, Boolean, DateTime, ForeignKey
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

class ScheduledReport(Base):
    __tablename__ = "scheduled_reports"
    
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    name = Column(String, nullable=False)
    description = Column(String, nullable=True)
    
    # Query logic
    query = Column(String, nullable=False)
    
    # Scheduling (Cron format or simple frequency)
    schedule_type = Column(String, default="DAILY") # HOURLY, DAILY, WEEKLY, MONTHLY
    cron_expression = Column(String, nullable=True) # Optional advanced scheduling
    
    # Status
    is_active = Column(Boolean, default=True)
    last_run_at = Column(DateTime, nullable=True)
    next_run_at = Column(DateTime, nullable=True)
    
    # Delivery
    delivery_method = Column(String, default="EMAIL") # EMAIL, WEBHOOK, STORAGE
    recipients = Column(JSON, default=[]) # List of emails or webhook URLs
    
    # Metadata
    created_at = Column(DateTime, default=datetime.utcnow)
    created_by = Column(String, nullable=True) # User ID

class ReportExecution(Base):
    __tablename__ = "report_executions"
    
    id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    report_id = Column(String, ForeignKey("scheduled_reports.id"), index=True)
    tenant_id = Column(String, index=True)
    
    status = Column(String, default="PENDING") # PENDING, SUCCESS, FAILED
    execution_time_ms = Column(Integer, nullable=True)
    result_summary = Column(JSON, nullable=True) # e.g. {"row_count": 140}
    error_message = Column(String, nullable=True)
    
    file_path = Column(String, nullable=True) # Path to generated Excel/CSV
    executed_at = Column(DateTime, default=datetime.utcnow)
