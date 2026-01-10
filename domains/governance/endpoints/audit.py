import random
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc, func
from typing import List, Optional
from pydantic import BaseModel
from datetime import datetime, timedelta

from app.core.database import get_db
from app.core.models import AuditLog, UserAccount, SystemPolicy, EvidenceItem
from app.core.dependencies import get_current_user

router = APIRouter()

class AuditLogResponse(BaseModel):
    id: str
    tenant_id: str
    user_id: Optional[str]
    action: str
    details: dict
    timestamp: datetime

    class Config:
        from_attributes = True # Updated for Pydantic V2 compatibility

@router.get("/audit/logs", response_model=List[AuditLogResponse])
async def get_audit_logs(
    limit: int = 50,
    user_id: Optional[str] = None,
    action: Optional[str] = None,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_user)
):
    query = select(AuditLog).where(AuditLog.tenant_id == current_user.tenant_id)

    if user_id:
        query = query.where(AuditLog.user_id == user_id)
    if action:
        query = query.where(AuditLog.action.ilike(f"%{action}%"))
    if start_date:
        query = query.where(AuditLog.created_at >= start_date)
    if end_date:
        query = query.where(AuditLog.created_at <= end_date)

    result = await db.execute(
        query.order_by(desc(AuditLog.created_at)).limit(limit)
    )
    logs = result.scalars().all()
    
    return [
        {
            "id": log.log_id,
            "tenant_id": log.tenant_id,
            "user_id": log.user_id,
            "action": log.action,
            "details": log.details or {},
            "timestamp": log.created_at
        }
        for log in logs
    ]

# --- New Endpoints ---

from sqlalchemy import func
from datetime import timedelta

class AuditStats(BaseModel):
    total_logs_24h: int
    failed_actions_24h: int
    unique_users_24h: int
    most_frequent_action: str

class ComplianceFramework(BaseModel):
    name: str # e.g. PCI-DSS
    status: str # e.g. COMPLIANT, AT_RISK
    score: float # 0-100
    last_audit: datetime
    controls_passed: int
    total_controls: int

@router.get("/audit/stats", response_model=AuditStats)
async def get_audit_stats(
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_user)
):
    tenant_id = current_user.tenant_id
    last_24h = datetime.utcnow() - timedelta(hours=24)
    
    # 1. Total Logs 24h
    res_total = await db.execute(
        select(func.count(AuditLog.log_id))
        .where(AuditLog.tenant_id == tenant_id, AuditLog.created_at >= last_24h)
    )
    total_24h = res_total.scalar() or 0
    
    # 2. Failed Actions (Simple logic: action name contains failure keywords)
    # Note: ILIKE is Postgres specific, use like with % for compat if needed, but we assume PG for production.
    # SQLite supports LIKE (case insensitive by default often but safer to be explicit or just standard like)
    res_failed = await db.execute(
        select(func.count(AuditLog.log_id))
        .where(
            AuditLog.tenant_id == tenant_id, 
            AuditLog.created_at >= last_24h,
            (AuditLog.action.ilike("%FAIL%")) | (AuditLog.action.ilike("%DENIED%")) | (AuditLog.action.ilike("%ERROR%"))
        )
    )
    failed_24h = res_failed.scalar() or 0
    
    # 3. Unique Users
    res_users = await db.execute(
        select(func.count(func.distinct(AuditLog.user_id)))
        .where(AuditLog.tenant_id == tenant_id, AuditLog.created_at >= last_24h)
    )
    unique_users = res_users.scalar() or 0
    
    # 4. Frequent Action
    res_freq = await db.execute(
        select(AuditLog.action, func.count(AuditLog.log_id))
        .where(AuditLog.tenant_id == tenant_id, AuditLog.created_at >= last_24h)
        .group_by(AuditLog.action)
        .order_by(func.count(AuditLog.log_id).desc())
        .limit(1)
    )
    row_freq = res_freq.first()
    freq_action = row_freq[0] if row_freq else "None"
    
    return AuditStats(
        total_logs_24h=total_24h,
        failed_actions_24h=failed_24h,
        unique_users_24h=unique_users,
        most_frequent_action=freq_action
    )

@router.get("/audit/compliance", response_model=List[ComplianceFramework])
async def get_compliance_summary(
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_user)
):
    """
    Returns data-driven compliance status for standard frameworks.
    Dynamic scores based on system policies and evidence status.
    """
    tenant_id = current_user.tenant_id
    
    # Fetch real stats to influence scores
    # 1. Policies status
    res_policies = await db.execute(
        select(SystemPolicy.status, func.count(SystemPolicy.policy_id))
        .where(SystemPolicy.tenant_id == tenant_id)
        .group_by(SystemPolicy.status)
    )
    policy_stats = {row[0]: row[1] for row in res_policies.all()}
    total_policies = sum(policy_stats.values()) or 1
    policy_compliant_ratio = policy_stats.get('COMPLIANT', 0) / total_policies
    
    # 2. Evidence status
    res_evidence = await db.execute(
        select(EvidenceItem.status, func.count(EvidenceItem.item_id))
        .where(EvidenceItem.tenant_id == tenant_id)
        .group_by(EvidenceItem.status)
    )
    evidence_stats = {row[0]: row[1] for row in res_evidence.all()}
    total_evidence = sum(evidence_stats.values()) or 1
    evidence_verified_ratio = evidence_stats.get('VERIFIED', 0) / total_evidence

    # 3. Failed logs penalty
    last_24h = datetime.utcnow() - timedelta(hours=24)
    res_failed = await db.execute(
        select(func.count(AuditLog.log_id))
        .where(
            AuditLog.tenant_id == tenant_id, 
            AuditLog.created_at >= last_24h,
            (AuditLog.action.ilike("%FAIL%")) | (AuditLog.action.ilike("%DENIED%"))
        )
    )
    failed_count = res_failed.scalar() or 0
    penalty = min(failed_count * 2, 15) # Max 15% penalty for recent failures

    now = datetime.utcnow()
    
    # Define frameworks with base logic
    frameworks = [
        {
            "name": "PCI-DSS v4.0",
            "base_score": 95,
            "weight_policy": 0.7,
            "weight_evidence": 0.3,
            "total_controls": 12
        },
        {
            "name": "GDPR",
            "base_score": 90,
            "weight_policy": 0.8,
            "weight_evidence": 0.2,
            "total_controls": 50
        },
        {
            "name": "SOC 2 Type II",
            "base_score": 100,
            "weight_policy": 0.4,
            "weight_evidence": 0.6,
            "total_controls": 5
        },
        {
            "name": "NIST 800-53",
            "base_score": 98,
            "weight_policy": 0.5,
            "weight_evidence": 0.5,
            "total_controls": 256
        }
    ]

    results = []
    has_any_data = sum(policy_stats.values()) > 0 or sum(evidence_stats.values()) > 0

    for fw in frameworks:
        if not has_any_data:
            # Be honest: if no policies/evidence defined, compliance is 0%
            final_score = 0.0
            controls_passed = 0
            status = "NOT_STARTED"
        else:
            # Calculate score: components + penalty
            dynamic_score = (
                (fw["weight_policy"] * policy_compliant_ratio * 100) + 
                (fw["weight_evidence"] * evidence_verified_ratio * 100)
            )
            final_score = max(0, min(100, dynamic_score - penalty))
            controls_passed = int((final_score / 100) * fw["total_controls"])
            status = "COMPLIANT" if final_score > 85 else ("AT_RISK" if final_score > 70 else "NON_COMPLIANT")
        
        # Get real last audit date if available
        last_audit = now
        
        # Simple heuristic: last audit date is the last time an audit log was created for this tenant
        # We could also use specific log types like "COMPLIANCE_CHECK"
        # For now, let's just use the latest audit log time (or now if none)
        try:
             res_last = await db.execute(
                select(AuditLog.created_at)
                .where(AuditLog.tenant_id == tenant_id)
                .order_by(AuditLog.created_at.desc())
                .limit(1)
             )
             latest_log = res_last.scalar()
             if latest_log:
                 last_audit = latest_log
        except:
             pass

        results.append({
            "name": fw["name"],
            "status": status,
            "score": round(final_score, 1),
            "last_audit": last_audit,
            "controls_passed": controls_passed,
            "total_controls": fw["total_controls"]
        })

    return results
