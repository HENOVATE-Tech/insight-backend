
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text, UniqueConstraint
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

class NotificationLog(Base):
    __tablename__ = "notification_logs"
    __table_args__ = {'extend_existing': True}
    log_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    event_id = Column(String, ForeignKey("anomaly_events.event_id"))
    channel = Column(String)
    status = Column(String)
    sent_at = Column(DateTime, default=datetime.utcnow)

class Notification(Base):
    __tablename__ = "notifications"
    __table_args__ = {'extend_existing': True}
    notification_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    user_id = Column(String, ForeignKey("users.user_id"), index=True)
    title = Column(String)
    message = Column(String)
    type = Column(String, default="INFO")
    is_read = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class ExportJob(Base):
    __tablename__ = "export_jobs"
    __table_args__ = {'extend_existing': True}
    job_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    user_id = Column(String, ForeignKey("users.user_id"))
    tenant_id = Column(String, index=True)
    scope = Column(JSON)
    status = Column(String, default="PROCESSING")
    file_url = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class AnalysisSession(Base):
    __tablename__ = "analysis_sessions"
    __table_args__ = {'extend_existing': True}
    analysis_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    user_id = Column(String, ForeignKey("users.user_id"), index=True)
    tenant_id = Column(String, index=True)
    filename = Column(String)
    status = Column(String, default="PROCESSING")
    result = Column(JSON, nullable=True)
    error_message = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    expires_at = Column(DateTime)
