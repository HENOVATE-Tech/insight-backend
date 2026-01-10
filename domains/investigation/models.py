
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

class InvestigationCase(Base):
    __tablename__ = "investigation_cases"
    __table_args__ = {'extend_existing': True}
    case_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    status = Column(String, default="OPEN") # OPEN, IN_PROGRESS, RESOLVED, CLOSED
    priority = Column(String, default="MEDIUM") # LOW, MEDIUM, HIGH, CRITICAL
    
    title = Column(String)
    description = Column(Text, nullable=True)
    
    assigned_to = Column(String, ForeignKey("users.user_id"), nullable=True)
    created_by_user = Column(String, ForeignKey("users.user_id"), nullable=True)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    resolved_at = Column(DateTime, nullable=True)
    
    evidence_ids = Column(JSON, default=[]) # List of related entity IDs (Txns, Profiles)
    
class CaseComment(Base):
    __tablename__ = "case_comments"
    __table_args__ = {'extend_existing': True}
    comment_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    case_id = Column(String, ForeignKey("investigation_cases.case_id"))
    user_id = Column(String, ForeignKey("users.user_id"))
    content = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)

class CaseAudit(Base):
    __tablename__ = "case_audits"
    __table_args__ = {'extend_existing': True}
    audit_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    case_id = Column(String, ForeignKey("investigation_cases.case_id"))
    user_id = Column(String, ForeignKey("users.user_id"))
    action = Column(String) # e.g., "STATUS_CHANGE", "ASSIGNMENT"
    old_value = Column(String, nullable=True)
    new_value = Column(String, nullable=True)
    timestamp = Column(DateTime, default=datetime.utcnow)
