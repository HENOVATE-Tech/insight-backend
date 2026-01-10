from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc, func, or_
from typing import List, Optional
from datetime import datetime, timedelta
from pydantic import BaseModel

from infrastructure.database.session import get_db
from app.core.dependencies import get_current_user
from domains.governance.models import AuditLog, UserAccount
from app.core.models import AnomalyEvent

router = APIRouter()

# --- Response Models ---

class AuthEventResponse(BaseModel):
    log_id: str
    timestamp: datetime
    user_email: str
    action: str
    status: str
    ip_address: Optional[str]
    location: Optional[str]
    device: Optional[str]
    risk_level: str

    class Config:
        from_attributes = True

class SuspiciousActivityResponse(BaseModel):
    event_id: str
    timestamp: datetime
    description: str
    severity: str
    status: str
    source_ip: Optional[str] = None
    affected_user: Optional[str] = None
    confidence: float

    class Config:
        from_attributes = True

class SecurityStats(BaseModel):
    auth_attempts_24h: int
    failed_logins_24h: int
    active_threats: int
    security_score: int

# --- Endpoints ---

@router.get("/security/auth-events", response_model=List[AuthEventResponse])
async def get_auth_events(
    limit: int = 50,
    user_id: Optional[str] = None,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Returns authentication-related events from the audit log.
    Filters for LOGIN, LOGOUT, REGISTER, MFA_%, FAILED_LOGIN actions.
    """
    tenant_id = current_user.tenant_id
    
    # Define auth-related actions
    auth_actions = ['LOGIN', 'LOGIN_SUCCESS', 'LOGOUT', 'REGISTER', 'FAILED_LOGIN']
    
    query = select(AuditLog).where(
        AuditLog.tenant_id == tenant_id,
        or_(
            AuditLog.action.in_(auth_actions),
            AuditLog.action.like('MFA_%')
        )
    ).order_by(desc(AuditLog.created_at)).limit(limit)
    
    if user_id:
        query = query.where(AuditLog.user_id == user_id)
        
    result = await db.execute(query)
    logs = result.scalars().all()
    
    events = []
    for log in logs:
        # Parse details safely
        details = log.details or {}
        
        # Determine Status and Risk
        status = "SUCCESS"
        risk = "LOW"
        if "FAIL" in log.action or "fail" in str(details).lower():
            status = "FAILED"
            risk = "MEDIUM"
        if "MFA" in log.action: 
            risk = "LOW"
        
        # Construct response
        events.append({
            "log_id": log.log_id,
            "timestamp": log.created_at,
            "user_email": log.user_id, # Assuming user_id is often the email or we'd join User
            "action": log.action,
            "status": status,
            "ip_address": details.get("ip"),
            "location": details.get("location", "Unknown"),
            "device": details.get("user_agent", "Unknown Device"),
            "risk_level": risk
        })
        
    return events

@router.get("/security/suspicious-activity", response_model=List[SuspiciousActivityResponse])
async def get_suspicious_activity(
    limit: int = 20,
    severity: Optional[str] = None,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Returns suspicious activities (Anomalies with High/Critical severity or Security flag).
    """
    tenant_id = current_user.tenant_id
    
    query = select(AnomalyEvent).where(
        AnomalyEvent.tenant_id == tenant_id
    )
    
    if severity:
        query = query.where(AnomalyEvent.severity == severity)
    else:
        # Default to showing everything that isn't just info
        query = query.where(AnomalyEvent.severity.in_(['CRITICAL', 'HIGH', 'WARNING']))
        
    query = query.order_by(desc(AnomalyEvent.created_at)).limit(limit)
    
    result = await db.execute(query)
    anomalies = result.scalars().all()
    
    activities = []
    for anom in anomalies:
        activities.append({
            "event_id": anom.event_id,
            "timestamp": anom.created_at,
            "description": anom.human_explanation or anom.anomaly_type,
            "severity": anom.severity,
            "status": "OPEN", # Default status
            "source_ip": "N/A", # Needs enrichment
            "affected_user": anom.entity_id,
            "confidence": anom.confidence_score or 0.0
        })
        
    return activities

@router.get("/security/stats", response_model=SecurityStats)
async def get_security_stats(
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    tenant_id = current_user.tenant_id
    last_24h = datetime.utcnow() - timedelta(hours=24)
    
    # 1. Total Auth Attempts (24h)
    res_auth = await db.execute(
        select(func.count(AuditLog.log_id))
        .where(
            AuditLog.tenant_id == tenant_id,
            AuditLog.created_at >= last_24h,
            or_(AuditLog.action == 'LOGIN', AuditLog.action == 'FAILED_LOGIN')
        )
    )
    auth_attempts = res_auth.scalar() or 0
    
    # 2. Failed Logins (24h)
    res_failed = await db.execute(
        select(func.count(AuditLog.log_id))
        .where(
            AuditLog.tenant_id == tenant_id,
            AuditLog.created_at >= last_24h,
            AuditLog.action == 'FAILED_LOGIN'
        )
    )
    failed_attempts = res_failed.scalar() or 0
    
    # 3. Active Threats (Open Critical Anomalies)
    res_threats = await db.execute(
        select(func.count(AnomalyEvent.event_id))
        .where(
            AnomalyEvent.tenant_id == tenant_id,
            AnomalyEvent.severity == 'CRITICAL'
            # Assuming we had a status column on anomalies, filtering for 'OPEN'. 
            # For now just count all criticals as proxies for active threats.
        )
    )
    active_threats = res_threats.scalar() or 0
    
    # 4. Security Score (Simple algo)
    # Start 100, subtract for failures and threats
    score = 100 - (failed_attempts * 2) - (active_threats * 10)
    score = max(0, min(100, score))
    
    return {
        "auth_attempts_24h": auth_attempts,
        "failed_logins_24h": failed_attempts,
        "active_threats": active_threats,
        "security_score": score
    }
