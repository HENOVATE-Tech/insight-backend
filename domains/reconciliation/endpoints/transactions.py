from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc, func
from typing import List, Optional
from app.core.database import get_db
from app.core.models import CanonicalTransaction, UserAccount
from app.core.dependencies import get_current_user
from pydantic import BaseModel
from datetime import datetime

router = APIRouter()

# Response Model matching Frontend expectations
class TransactionItem(BaseModel):
    id: str
    refId: Optional[str] = None
    amount: float
    currency: str
    sender: str
    receiver: str
    date: datetime
    status: str
    risk_score: float = 0.0
    commission: float = 0.0
    splits: List[dict] = []

@router.get("/transactions")
async def list_transactions(
    page: int = 1,
    limit: int = 20,
    status: Optional[str] = None,
    min_amount: Optional[float] = Query(None, alias="minAmount"),
    search: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    offset = (page - 1) * limit
    tenant_id = user.tenant_id

    # Base Query
    query = select(CanonicalTransaction).where(CanonicalTransaction.tenant_id == tenant_id)

    # Filters
    if min_amount:
        query = query.where(CanonicalTransaction.amount_major >= min_amount)
    
    if search:
        # Search in sender or receiver
        query = query.where(
            (CanonicalTransaction.sender_id.ilike(f"%{search}%")) | 
            (CanonicalTransaction.receiver_id.ilike(f"%{search}%"))
        )

    # Total Count
    count_query = select(func.count(CanonicalTransaction.trace_id)).where(CanonicalTransaction.tenant_id == tenant_id)
    if min_amount:
        count_query = count_query.where(CanonicalTransaction.amount_major >= min_amount)
    
    count_res = await db.execute(count_query)
    total_records = count_res.scalar() or 0

    # Data Query
    query = query.order_by(desc(CanonicalTransaction.transaction_timestamp))
    query = query.offset(offset).limit(limit)

    result = await db.execute(query)
    txs = result.scalars().all()

    # Mapped Response
    data = []
    for tx in txs:
        data.append({
            "id": tx.trace_id,
            "refId": tx.external_ref_id,
            "amount": float(tx.amount_major),
            "currency": tx.currency,
            "sender": tx.sender_id or "Unknown",
            "receiver": tx.receiver_id or "Unknown",
            "date": tx.transaction_timestamp,
            "status": "completed", 
            "risk_score": 0.0,
            "commission": tx.commission_amount or 0.0,
            "splits": tx.settlement_splits or []
        })

    return {
        "data": data,
        "total": total_records,
        "page": page,
        "limit": limit
    }

@router.get("/transactions/{tx_id}")
async def get_transaction(
    tx_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    tenant_id = user.tenant_id
    result = await db.execute(select(CanonicalTransaction).where(
        CanonicalTransaction.trace_id == tx_id,
        CanonicalTransaction.tenant_id == tenant_id
    ))
    tx = result.scalars().first()
    
    if not tx:
        return {"error": "Not found"}

    return {
        "id": tx.trace_id,
        "refId": tx.external_ref_id,
        "amount": float(tx.amount_major),
        "sender": tx.sender_id,
        "receiver": tx.receiver_id,
        "metadata": tx.raw_payload or {},
        "commission": tx.commission_amount or 0.0,
        "splits": tx.settlement_splits or []
    }
