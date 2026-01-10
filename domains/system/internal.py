
from fastapi import APIRouter, Header, HTTPException, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, text
from typing import List, Optional

from infrastructure.database.session import get_db
# Note: Using models directly here, assuming they are available via facade or imports
# Using facade for simplicity as this is a cross-cutting concern
# from app.core.models import CanonicalTransaction, AnomalyEvent 
# Updated to use domain models:
from domains.ingestion_api.models import CanonicalTransaction
from domains.intelligence.models import AnomalyEvent

router = APIRouter()

# Service-to-Service Authentication
async def verify_service_key(x_service_key: str = Header(...)):
    """Verify service-to-service authentication from BFF"""
    # This should match the PYTHON_SERVICE_KEY in BFF's .env
    expected_key = "henovate-service-key-2024"
    
    if x_service_key != expected_key:
        raise HTTPException(status_code=401, detail="Invalid service key")
    return True


@router.get("/internal/health")
async def internal_health_check(_: bool = Depends(verify_service_key)):
    """Health check for internal endpoints"""
    return {
        "status": "operational",
        "service": "internal-api",
        "authenticated": True
    }


@router.get("/internal/dashboard/stats")
async def get_stats_internal(
    tenant_id: str = Query(..., description="Tenant ID from BFF"),
    db: AsyncSession = Depends(get_db),
    _: bool = Depends(verify_service_key)
):
    """
    Internal endpoint for BFF to fetch dashboard statistics.
    Requires service key authentication.
    """
    try:
        # Use raw SQL for simpler debugging
        # Total Transactions
        result_tx = await db.execute(
            text("SELECT COUNT(*) FROM canonical_transactions WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant_id}
        )
        total_tx = result_tx.scalar() or 0
        
        # Total Volume (using amount_major column)
        result_vol = await db.execute(
            text("SELECT COALESCE(SUM(amount_major), 0) FROM canonical_transactions WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant_id}
        )
        total_volume = result_vol.scalar() or 0
        
        # Total Anomalies
        result_anom = await db.execute(
            text("SELECT COUNT(*) FROM anomaly_events WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant_id}
        )
        total_anoms = result_anom.scalar() or 0
        
        # Critical Alerts
        result_crit = await db.execute(
            text("SELECT COUNT(*) FROM anomaly_events WHERE tenant_id = :tenant_id AND severity = 'CRITICAL'"),
            {"tenant_id": tenant_id}
        )
        crit_alerts = result_crit.scalar() or 0
        
        # High Risk Count
        result_high_risk = await db.execute(
            text("SELECT COUNT(*) FROM anomaly_events WHERE tenant_id = :tenant_id AND severity IN ('HIGH', 'CRITICAL')"),
            {"tenant_id": tenant_id}
        )
        high_risk = result_high_risk.scalar() or 0
        
        # Success Rate
        success_rate = 100.0
        if total_tx > 0:
            success_rate = ((total_tx - total_anoms) / total_tx) * 100
        
        return {
            "totalTransactions": int(total_tx),
            "totalVolume": float(total_volume),
            "anomaliesDetected": int(total_anoms),
            "criticalAlerts": int(crit_alerts),
            "highRiskCount": int(high_risk),
            "successRate": round(success_rate, 1),
            "systemStatus": "OPERATIONAL"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database error: {str(e)}")


@router.get("/internal/dashboard/transactions")
async def get_transactions_internal(
    tenant_id: str = Query(..., description="Tenant ID from BFF"),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db),
    _: bool = Depends(verify_service_key)
):
    """
    Internal endpoint for BFF to fetch transactions.
    Requires service key authentication.
    """
    try:
        # Get total count
        count_result = await db.execute(
            text("SELECT COUNT(*) FROM canonical_transactions WHERE tenant_id = :tenant_id"),
            {"tenant_id": tenant_id}
        )
        total = count_result.scalar() or 0
        
        # Get transactions
        result = await db.execute(
            text("""
                SELECT trace_id, tenant_id, source_id, transaction_timestamp, amount_major, currency,
                       sender_id, receiver_id, flow_direction, external_ref_id
                FROM canonical_transactions
                WHERE tenant_id = :tenant_id
                ORDER BY transaction_timestamp DESC
                LIMIT :limit OFFSET :offset
            """),
            {"tenant_id": tenant_id, "limit": limit, "offset": offset}
        )
        
        transactions_list = []
        for row in result:
            transactions_list.append({
                "trace_id": row[0],
                "tenant_id": row[1],
                "source_id": row[2],
                "timestamp": row[3].isoformat() if row[3] else None,
                "amount": float(row[4]) if row[4] else 0,
                "currency": row[5],
                "sender_id": row[6],
                "receiver_id": row[7],
                "flow_type": row[8],
                "status": row[9] if len(row) > 9 else "COMPLETED",
            })
        
        return {
            "transactions": transactions_list,
            "total": int(total),
            "limit": limit,
            "offset": offset
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database error: {str(e)}")


@router.get("/internal/dashboard/anomalies")
async def get_anomalies_internal(
    tenant_id: str = Query(..., description="Tenant ID from BFF"),
    limit: int = Query(10, ge=1, le=100),
    severity: Optional[str] = Query(None, description="Filter by severity"),
    db: AsyncSession = Depends(get_db),
    _: bool = Depends(verify_service_key)
):
    """
    Internal endpoint for BFF to fetch anomalies.
    Requires service key authentication.
    """
    try:
        # Build query
        if severity:
            result = await db.execute(
                text("""
                    SELECT event_id, tenant_id, entity_id, anomaly_type, severity,
                           confidence_score, human_explanation, created_at
                    FROM anomaly_events
                    WHERE tenant_id = :tenant_id AND severity = :severity
                    ORDER BY created_at DESC
                    LIMIT :limit
                """),
                {"tenant_id": tenant_id, "severity": severity, "limit": limit}
            )
        else:
            result = await db.execute(
                text("""
                    SELECT event_id, tenant_id, entity_id, anomaly_type, severity,
                           confidence_score, human_explanation, created_at
                    FROM anomaly_events
                    WHERE tenant_id = :tenant_id
                    ORDER BY created_at DESC
                    LIMIT :limit
                """),
                {"tenant_id": tenant_id, "limit": limit}
            )
        
        anomalies_list = []
        for row in result:
            anomalies_list.append({
                "event_id": row[0],
                "tenant_id": row[1],
                "entity_id": row[2],
                "anomaly_type": row[3],
                "severity": row[4],
                "confidence_score": float(row[5]) if row[5] else 0,
                "human_explanation": row[6],
                "created_at": row[7].isoformat() if row[7] else None,
            })
        
        return {
            "anomalies": anomalies_list,
            "total": len(anomalies_list)
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database error: {str(e)}")
