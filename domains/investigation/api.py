
from fastapi import APIRouter, Depends, HTTPException, Body
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from infrastructure.database.session import get_db
from domains.investigation.models import InvestigationCase
from domains.governance.models import UserAccount
from app.core.dependencies import get_current_user
from datetime import datetime
from uuid import uuid4

router = APIRouter()

@router.post("/cases")
async def create_case(
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Create a new investigation case.
    """
    new_case = InvestigationCase(
        case_id=f"CASE-{uuid4().hex[:8].upper()}",
        tenant_id=user.tenant_id,
        title=payload.get("title"),
        description=payload.get("description"),
        priority=payload.get("priority", "MEDIUM"),
        created_by_user=user.user_id,
        status="OPEN",
        evidence_ids=payload.get("evidence_ids", [])
    )
    db.add(new_case)
    await db.commit()
    await db.refresh(new_case)
    return new_case

@router.get("/cases")
async def list_cases(
    status: str = None,
    priority: str = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    query = select(InvestigationCase).where(InvestigationCase.tenant_id == user.tenant_id)
    
    if status:
        query = query.where(InvestigationCase.status == status)
    if priority:
        query = query.where(InvestigationCase.priority == priority)
        
    result = await db.execute(query.order_by(InvestigationCase.created_at.desc()))
    return result.scalars().all()

@router.get("/cases/{case_id}")
async def get_case(
    case_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(InvestigationCase).where(InvestigationCase.case_id == case_id, InvestigationCase.tenant_id == user.tenant_id)
    )
    case = result.scalars().first()
    if not case:
        raise HTTPException(status_code=404, detail="Case not found")
    return case

@router.put("/cases/{case_id}/assign")
async def assign_case(
    case_id: str,
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(InvestigationCase).where(InvestigationCase.case_id == case_id, InvestigationCase.tenant_id == user.tenant_id)
    )
    case = result.scalars().first()
    if not case:
        raise HTTPException(status_code=404, detail="Case not found")
        
    old_assignee = case.assigned_to
    new_assignee = payload.get("assigned_to")
    
    case.assigned_to = new_assignee
    
    # Audit trail
    from domains.investigation.services import InvestigationService
    await InvestigationService.log_audit(db, case.case_id, user.user_id, "ASSIGNMENT_CHANGE", old_assignee, new_assignee)
    
    await db.commit()
    return case

@router.put("/cases/{case_id}/status")
async def update_case_status(
    case_id: str,
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(InvestigationCase).where(InvestigationCase.case_id == case_id, InvestigationCase.tenant_id == user.tenant_id)
    )
    case = result.scalars().first()
    if not case:
        raise HTTPException(status_code=404, detail="Case not found")
        
    old_status = case.status
    new_status = payload.get("status")
    
    if new_status not in ["OPEN", "IN_PROGRESS", "RESOLVED", "CLOSED"]:
        raise HTTPException(status_code=400, detail="Invalid status")
        
    case.status = new_status
    
    # Audit trail
    from domains.investigation.services import InvestigationService
    await InvestigationService.log_audit(db, case.case_id, user.user_id, "STATUS_CHANGE", old_status, new_status)
    
    await db.commit()
    return case


@router.post("/cases/{case_id}/comments")
async def add_case_comment(
    case_id: str,
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from domains.investigation.services import InvestigationService
    # Verify access
    result = await db.execute(
        select(InvestigationCase).where(InvestigationCase.case_id == case_id, InvestigationCase.tenant_id == user.tenant_id)
    )
    if not result.scalars().first():
        raise HTTPException(status_code=404, detail="Case not found")
        
    comment = await InvestigationService.add_comment(db, case_id, user.user_id, payload.get("content"))
    return comment

@router.get("/cases/{case_id}/comments")
async def get_case_comments(
    case_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from domains.investigation.models import CaseComment
    # Verify access
    result = await db.execute(
        select(InvestigationCase).where(InvestigationCase.case_id == case_id, InvestigationCase.tenant_id == user.tenant_id)
    )
    if not result.scalars().first():
        raise HTTPException(status_code=404, detail="Case not found")
        
    result = await db.execute(
        select(CaseComment).where(CaseComment.case_id == case_id).order_by(CaseComment.created_at.asc())
    )
    return result.scalars().all()
