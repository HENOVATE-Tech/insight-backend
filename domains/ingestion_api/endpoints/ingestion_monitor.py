from fastapi import APIRouter, Depends, HTTPException, Body
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from typing import List, Dict, Any, Optional
from datetime import datetime

from app.core.dependencies import get_db, get_current_user, requires_permission
from app.core.models import UserAccount, CanonicalTransaction
from rbac.roles import Permission

router = APIRouter()

@router.get("/events", dependencies=[requires_permission(Permission.VIEW_INGESTION_STATUS)])
async def get_ingestion_events(
    limit: int = 50,
    status: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Fetch recent ingestion events, optionally filtered by status (e.g. FAILED).
    """
    tenant_id = user.tenant_id
    
    query = select(CanonicalTransaction).where(CanonicalTransaction.tenant_id == tenant_id)
    
    if status:
        query = query.where(CanonicalTransaction.status == status)
        
    query = query.order_by(desc(CanonicalTransaction.ingestion_timestamp)).limit(limit)
    
    result = await db.execute(query)
    events = result.scalars().all()
    
    return [
        {
            "trace_id": e.trace_id,
            "source_id": e.source_id,
            "timestamp": e.ingestion_timestamp,
            "status": e.status,
            "amount": e.amount_major,
            "currency": e.currency,
            "error_message": getattr(e, "error_message", None), # Use getattr for safety if model update propagation lags
            "raw_payload": e.raw_payload
        }
        for e in events
    ]

@router.post("/retry/{trace_id}", dependencies=[requires_permission(Permission.MANAGE_INGESTION)])
async def retry_transaction(
    trace_id: str,
    payload: Dict[str, Any] = Body(None), # Optional new payload
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Retry a failed transaction, optionally with an updated payload.
    """
    tenant_id = user.tenant_id
    
    result = await db.execute(select(CanonicalTransaction).where(
        CanonicalTransaction.trace_id == trace_id,
        CanonicalTransaction.tenant_id == tenant_id
    ))
    txn = result.scalars().first()
    
    if not txn:
        raise HTTPException(status_code=404, detail="Transaction not found")
        
    # Update payload if provided
    if payload:
        txn.raw_payload = payload
        txn.error_message = None # Clear error
        txn.status = "PENDING_RETRY" # Mark for retry
        
        # Here we would re-trigger the ingestion pipeline logic.
        # For this demo, we'll simulate a retry success or failure.
        # Since we don't have a real upstream to retry against in this environment,
        # we will mark it as FAILED with a specific message.
        # In a real system, this would queue a job.
        txn.status = "FAILED"
        txn.error_message = "Retry not supported in this environment (No Upstream)."

    await db.commit()
    await db.refresh(txn)
    
    return {
        "trace_id": txn.trace_id,
        "status": txn.status,
        "message": "Retry processed"
    }
