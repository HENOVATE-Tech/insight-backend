from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update, delete, desc
from typing import List, Optional
from datetime import datetime

from infrastructure.database.session import get_db
from app.core.dependencies import get_current_user, log_audit_action
from domains.governance.models import UserAccount, SystemPolicy, EvidenceItem, ComplianceReport, RegulatoryGrant, AuditLog
from domains.governance.schemas import (
    PolicyCreate, PolicyUpdate, PolicyResponse,
    EvidenceCreate, EvidenceUpdate, EvidenceResponse,
    ReportCreate, ReportResponse,
    GrantCreate, GrantResponse,
    AuditLogResponse
)
from uuid import uuid4

router = APIRouter()

# --- 1. Policy Enforcement ---

@router.get("/compliance/policies", response_model=List[PolicyResponse])
async def get_policies(
    category: Optional[str] = None,
    status: Optional[str] = None,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(SystemPolicy).where(SystemPolicy.tenant_id == current_user.tenant_id)
    if category:
        stmt = stmt.where(SystemPolicy.category == category)
    if status:
        stmt = stmt.where(SystemPolicy.status == status)
    
    result = await db.execute(stmt)
    return result.scalars().all()

@router.post("/compliance/policies", response_model=PolicyResponse)
async def create_policy(
    policy: PolicyCreate,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    new_policy = SystemPolicy(
        policy_id=str(uuid4()),
        tenant_id=current_user.tenant_id,
        **policy.dict(),
        created_at=datetime.utcnow()
    )
    db.add(new_policy)
    await db.commit()
    await db.refresh(new_policy)
    await log_audit_action(db, current_user.user_id, current_user.tenant_id, "CREATE_POLICY", {"policy": policy.name})
    await db.commit()
    return new_policy

@router.put("/compliance/policies/{policy_id}", response_model=PolicyResponse)
async def update_policy(
    policy_id: str,
    updates: PolicyUpdate,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(SystemPolicy).where(SystemPolicy.policy_id == policy_id, SystemPolicy.tenant_id == current_user.tenant_id)
    result = await db.execute(stmt)
    policy = result.scalars().first()
    if not policy:
        raise HTTPException(status_code=404, detail="Policy not found")

    for key, value in updates.dict(exclude_unset=True).items():
        setattr(policy, key, value)
    
    await db.commit()
    await db.refresh(policy)
    return policy

# --- 2. Evidence Locker ---

@router.get("/compliance/evidence", response_model=List[EvidenceResponse])
async def get_evidence(
    section_id: Optional[str] = None,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(EvidenceItem).where(EvidenceItem.tenant_id == current_user.tenant_id)
    if section_id:
        stmt = stmt.where(EvidenceItem.section_id == section_id)
    result = await db.execute(stmt)
    return result.scalars().all()

@router.post("/compliance/evidence", response_model=EvidenceResponse)
async def create_evidence(
    evidence: EvidenceCreate,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    new_evidence = EvidenceItem(
        item_id=str(uuid4()),
        tenant_id=current_user.tenant_id,
        **evidence.dict(),
        last_updated=datetime.utcnow()
    )
    db.add(new_evidence)
    await db.commit()
    await db.refresh(new_evidence)
    return new_evidence

@router.put("/compliance/evidence/{item_id}", response_model=EvidenceResponse)
async def update_evidence(
    item_id: str,
    updates: EvidenceUpdate,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(EvidenceItem).where(EvidenceItem.item_id == item_id, EvidenceItem.tenant_id == current_user.tenant_id)
    result = await db.execute(stmt)
    item = result.scalars().first()
    if not item:
        raise HTTPException(status_code=404, detail="Evidence item not found")

    for key, value in updates.dict(exclude_unset=True).items():
        setattr(item, key, value)
    item.last_updated = datetime.utcnow()
    
    await db.commit()
    await db.refresh(item)
    return item

# --- 3. Compliance Reports ---

@router.get("/compliance/reports", response_model=List[ReportResponse])
async def get_reports(
    type: Optional[str] = None,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(ComplianceReport).where(ComplianceReport.tenant_id == current_user.tenant_id).order_by(desc(ComplianceReport.generated_at))
    if type:
        stmt = stmt.where(ComplianceReport.type == type)
    result = await db.execute(stmt)
    return result.scalars().all()

# --- 4. Regulatory Access ---

@router.get("/compliance/grants", response_model=List[GrantResponse])
async def get_grants(
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(RegulatoryGrant).where(RegulatoryGrant.tenant_id == current_user.tenant_id)
    result = await db.execute(stmt)
    return result.scalars().all()

@router.post("/compliance/grants", response_model=GrantResponse)
async def create_grant(
    grant: GrantCreate,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    if current_user.role not in ['ORG_OWNER', 'COMPLIANCE_OFFICER']:
         raise HTTPException(status_code=403, detail="Unauthorized")

    new_grant = RegulatoryGrant(
        grant_id=str(uuid4()),
        tenant_id=current_user.tenant_id,
        **grant.dict(),
        status="ACTIVE",
        created_at=datetime.utcnow()
    )
    db.add(new_grant)
    await db.commit()
    await db.refresh(new_grant)
    await log_audit_action(db, current_user.user_id, current_user.tenant_id, "grant_ACCESS", {"grantee": grant.grantee_email})
    await db.commit()
    return new_grant

@router.delete("/compliance/grants/{grant_id}")
async def revoke_grant(
    grant_id: str,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
     if current_user.role not in ['ORG_OWNER', 'COMPLIANCE_OFFICER']:
         raise HTTPException(status_code=403, detail="Unauthorized")
     
     stmt = select(RegulatoryGrant).where(RegulatoryGrant.grant_id == grant_id, RegulatoryGrant.tenant_id == current_user.tenant_id)
     result = await db.execute(stmt)
     grant = result.scalars().first()
     if grant:
         grant.status = "REVOKED" # Soft delete
         await db.commit()
     
     return {"message": "Access revoked"}

# --- 5. Audit Logs (Filtered) ---
@router.get("/compliance/audit-logs", response_model=List[AuditLogResponse])
async def get_compliance_audit_logs(
    limit: int = 50,
    action: Optional[str] = None,
    exclude_system: bool = True,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    stmt = select(AuditLog).where(AuditLog.tenant_id == current_user.tenant_id).order_by(desc(AuditLog.created_at)).limit(limit)
    
    if action:
        stmt = stmt.where(AuditLog.action == action)
        
    if exclude_system:
        # Filter out system generated logs if any, or specific internal actions
        stmt = stmt.where(AuditLog.action.not_in(['SYSTEM_HEARTBEAT', 'MIGRATION', 'INTERNAL_SYNC', 'CACHE_WARMUP']))
        # Also maybe filter out 'system' user if user_id is 'system'
        stmt = stmt.where(AuditLog.user_id != 'system')

    result = await db.execute(stmt)
    return result.scalars().all()
