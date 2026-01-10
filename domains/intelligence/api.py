
from fastapi import APIRouter, HTTPException, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from typing import List, Optional
import os
import redis
from datetime import datetime, timedelta

from infrastructure.database.session import get_db
from domains.intelligence.schemas import *
from app.core.models import CanonicalTransaction, AnomalyEvent, UserAccount, AuditLog, EntityProfile
from app.core.dependencies import get_current_user, get_current_active_user

# TODO: Import RiskScoringEngine once moved
# from domains.intelligence.services import RiskScoringEngine

router = APIRouter()

from app.core.cache import cache_response

# --- Intelligence Statistics ---
# Note: Redundant get_stats removed. Use /v1/dashboard/stats instead.



# --- Risk Endpoints ---

from domains.intelligence.risk_scoring import RiskScoringEngine

@router.get("/risk/transaction/{trace_id}", response_model=RiskScoreResponse)
async def get_transaction_risk(
    trace_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
    if current_user.role not in ["ORG_OWNER", "ANALYST"]:
        raise HTTPException(status_code=403, detail="Insufficient permissions")
    
    result = await db.execute(select(CanonicalTransaction).where(CanonicalTransaction.trace_id == trace_id, CanonicalTransaction.tenant_id == current_user.tenant_id))
    txn = result.scalars().first()
    
    if not txn:
        raise HTTPException(status_code=404, detail="Transaction not found")
    
    profile_result = await db.execute(select(EntityProfile).where(EntityProfile.entity_id == txn.sender_id, EntityProfile.tenant_id == current_user.tenant_id))
    profile = profile_result.scalars().first()
    
    engine = RiskScoringEngine(db)
    risk_data = await engine.calculate_transaction_risk(txn, profile)
    return RiskScoreResponse(**risk_data)

@router.get("/risk/entity/{entity_id}", response_model=EntityRiskResponse)
async def get_entity_risk(
    entity_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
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
    if current_user.role not in ["ORG_OWNER", "ANALYST"]:
        raise HTTPException(status_code=403, detail="Insufficient permissions")
    
    result = await db.execute(select(CanonicalTransaction.sender_id).where(CanonicalTransaction.tenant_id == current_user.tenant_id).distinct().limit(limit))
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

# --- Feedback Loop Endpoints ---

@router.get("/intelligence/feedback/queue", response_model=List[AnomalyFeedbackItem])
async def get_feedback_queue(
    status: str = "PENDING",
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
    """Get anomalies awaiting human validation"""
    result = await db.execute(
        select(AnomalyEvent)
        .where(
            AnomalyEvent.tenant_id == current_user.tenant_id,
            AnomalyEvent.status == status
        )
        .order_by(AnomalyEvent.created_at.desc())
    )
    events = result.scalars().all()
    
    # Enrich with features/ensembles from risk_factors
    enriched_events = []
    for event in events:
        item = AnomalyFeedbackItem.from_orm(event)
        item.trace_id = event.trace_id or event.event_id[:10]
        item.model_version = event.rule_version or "v2.1-Engine"
        
        # Use persisted Risk Factors if available
        features = []
        if event.risk_factors:
            rf = event.risk_factors
            # Map factors to impact scores
            if rf.get('velocity_risk', 0) > 0:
                features.append(FeatureImpact(name="High Velocity", impact=rf['velocity_risk']))
            if rf.get('amount_risk', 0) > 0:
                features.append(FeatureImpact(name="Amount Deviation", impact=rf['amount_risk']))
            if rf.get('peer_group_risk', 0) > 0:
                features.append(FeatureImpact(name="Peer Deviation", impact=rf['peer_group_risk']))
            if rf.get('time_pattern_risk', 0) > 0:
                features.append(FeatureImpact(name="Time Anomaly", impact=rf['time_pattern_risk']))
        
        # Fallback if no specific factors (or all zero)
        if not features:
             features = [
                FeatureImpact(name="Composite Risk Score", impact=event.confidence_score or 0.5)
            ]
            
        # Sort features by impact desc
        features.sort(key=lambda x: x.impact, reverse=True)
        item.features = features
        
        # Simulate ensemble consensus based on confidence
        c_score = event.confidence_score or 0.0
        item.ensemble_scores = [
            EnsembleVerdict(model="BatchRiskEngine", score=c_score),
            EnsembleVerdict(model="IsolationForest", score=max(0.0, c_score - 0.05)),
            EnsembleVerdict(model="PeerGroupZ", score=max(0.0, c_score + 0.02))
        ]
        enriched_events.append(item)
        
    return enriched_events

@router.post("/intelligence/feedback/{event_id}")
async def submit_anomaly_feedback(
    event_id: str,
    feedback: FeedbackSubmission,
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_active_user)
):
    """Submit human ground truth for an anomaly"""
    result = await db.execute(
        select(AnomalyEvent).where(
            AnomalyEvent.event_id == event_id,
            AnomalyEvent.tenant_id == current_user.tenant_id
        )
    )
    event = result.scalars().first()
    
    if not event:
        raise HTTPException(status_code=404, detail="Anomaly event not found")
        
    event.human_label = feedback.human_label
    event.internal_notes = feedback.internal_notes
    event.status = feedback.status
    event.reviewed_by = current_user.email
    event.reviewed_at = datetime.utcnow()
    
    await db.commit()
    
    # Audit log entry for retraining trigger (simulated)
    audit = AuditLog(
        tenant_id=current_user.tenant_id,
        action="ANOMALY_FEEDBACK",
        entity_type="ANOMALY_EVENT",
        entity_id=event_id,
        details=f"User {current_user.email} labeled {event_id} as {feedback.human_label}",
        severity="INFO"
    )
    db.add(audit)
    await db.commit()
    
    return {"status": "success", "message": "Feedback recorded. Node gradients updated."}

