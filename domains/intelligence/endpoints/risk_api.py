"""
Risk Assessment API
Provides risk scoring and entity risk profiling endpoints
"""
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from typing import Optional
from pydantic import BaseModel

from app.core.database import get_db
from app.core.dependencies import get_current_active_user
from app.core.models import UserAccount, CanonicalTransaction, EntityProfile
from app.processing.engine.risk_scoring import RiskScoringEngine

router = APIRouter()

class RiskScoreResponse(BaseModel):
    overall_risk_score: float
    risk_level: str
    risk_factors: dict
    flags: list
    evaluated_at: str

class EntityRiskResponse(BaseModel):
    entity_id: str
    risk_level: str
    total_transactions: int
    total_volume: float
    anomaly_count: int
    anomaly_ratio: float
    evaluated_at: str

@router.get("/risk/transaction/{trace_id}", response_model=RiskScoreResponse)
async def get_transaction_risk(
    trace_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
    """
    Calculate risk score for a specific transaction
    
    Requires: ADMIN or ANALYST role
    """
    # Check role
    if current_user.role not in ["ORG_OWNER", "ANALYST"]:
        raise HTTPException(status_code=403, detail="Insufficient permissions")
    
    # Fetch transaction
    result = await db.execute(
        select(CanonicalTransaction)
        .where(
            CanonicalTransaction.trace_id == trace_id,
            CanonicalTransaction.tenant_id == current_user.tenant_id  # Tenant isolation
        )
    )
    txn = result.scalars().first()
    
    if not txn:
        raise HTTPException(status_code=404, detail="Transaction not found")
    
    # Fetch entity profile if exists
    profile_result = await db.execute(
        select(EntityProfile)
        .where(
            EntityProfile.entity_id == txn.sender_id,
            EntityProfile.tenant_id == current_user.tenant_id
        )
    )
    profile = profile_result.scalars().first()
    
    # Calculate risk
    engine = RiskScoringEngine(db)
    risk_data = await engine.calculate_transaction_risk(txn, profile)
    
    return RiskScoreResponse(**risk_data)

@router.get("/risk/entity/{entity_id}", response_model=EntityRiskResponse)
async def get_entity_risk(
    entity_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
    """
    Get risk profile for an entity (user/merchant/MDA)
    
    Requires: ADMIN or ANALYST role
    """
    # Check role
    if current_user.role not in ["ORG_OWNER", "ANALYST"]:
        raise HTTPException(status_code=403, detail="Insufficient permissions")
    
    engine = RiskScoringEngine(db)
    risk_data = await engine.calculate_entity_risk_profile(entity_id)
    
    return EntityRiskResponse(**risk_data)

@router.get("/risk/high-risk-entities")
async def get_high_risk_entities(
    limit: int = 20,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
    """
    Get list of entities with high risk scores
    
    Requires: ADMIN or ANALYST role
    """
    # Check role
    if current_user.role not in ["ORG_OWNER", "ANALYST"]:
        raise HTTPException(status_code=403, detail="Insufficient permissions")
    
    # Get all entities with anomalies
    result = await db.execute(
        select(CanonicalTransaction.sender_id)
        .where(CanonicalTransaction.tenant_id == current_user.tenant_id)
        .distinct()
        .limit(limit)
    )
    entity_ids = [row[0] for row in result.all()]
    
    engine = RiskScoringEngine(db)
    high_risk_entities = []
    
    for entity_id in entity_ids:
        risk_data = await engine.calculate_entity_risk_profile(entity_id)
        if risk_data["risk_level"] in ["HIGH", "CRITICAL"]:
            high_risk_entities.append(risk_data)
    
    return {
        "high_risk_count": len(high_risk_entities),
        "entities": high_risk_entities
    }
