from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from typing import List, Dict, Any
from datetime import datetime, timedelta


from app.core.models import UserAccount, SourceConfig
from domains.ingestion_api.models import SourceHealthEvent
from app.services.health_check_service import HealthCheckService
from app.core.dependencies import get_db, get_current_user, requires_permission
from sqlalchemy.sql import text
from rbac.roles import Permission

router = APIRouter()

@router.get("/integrations", dependencies=[requires_permission(Permission.VIEW_INGESTION_STATUS)])
async def get_integration_health(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns the latest health status for all configured data sources.
    """
    tenant_id = user.tenant_id
    
    # Get all sources for this tenant
    print(f"DEBUG: Health check for user {user.email}, tenant {tenant_id}")
    result = await db.execute(
        select(SourceConfig).where(SourceConfig.tenant_id == tenant_id)
    )
    sources = result.scalars().all()
    print(f"DEBUG: Found {len(sources)} sources")
    
    health_data = []
    for source in sources:
        # Get the latest health event for this source
        event_result = await db.execute(
            select(SourceHealthEvent)
            .where(SourceHealthEvent.source_id == source.source_id)
            .order_by(SourceHealthEvent.timestamp.desc())
            .limit(1)
        )
        latest_event = event_result.scalars().first()
        
        # Get historical data for sparkline (last 24 hours)
        # We simulate some points if none exist for premium feel, 
        # but normally we fetch actuals
        history_result = await db.execute(
            select(SourceHealthEvent.latency_ms)
            .where(
                SourceHealthEvent.source_id == source.source_id,
                SourceHealthEvent.timestamp >= datetime.utcnow() - timedelta(hours=24)
            )
            .order_by(SourceHealthEvent.timestamp.asc())
        )
        history = [h for h in history_result.scalars().all() if h is not None]
        
        # Calculate real uptime for this source
        uptime_val = None

        try:
            up_q = await db.execute(
                select(func.count(SourceHealthEvent.event_id))
                .where(SourceHealthEvent.source_id == source.source_id, SourceHealthEvent.status == "UP")
            )
            total_q = await db.execute(
                select(func.count(SourceHealthEvent.event_id))
                .where(SourceHealthEvent.source_id == source.source_id)
            )
            up_c = up_q.scalar() or 0
            total_c = total_q.scalar() or 0
            if total_c > 0:
                uptime_val = round((up_c / total_c) * 100, 2)
        except: pass

        health_data.append({
            "source_id": source.source_id,
            "source_name": source.source_name,
            "transport_mode": source.transport_mode,
            "status": latest_event.status if latest_event else "UNKNOWN",
            "latency": latest_event.latency_ms if latest_event else None,
            "uptime": uptime_val,
            "last_check": latest_event.timestamp.isoformat() if latest_event else None,
            "history": history if history else ([latest_event.latency_ms] if latest_event and latest_event.latency_ms else []),
            "error": latest_event.error_message if latest_event else None
        })
        
    return health_data

@router.get("/system", dependencies=[requires_permission(Permission.VIEW_SYSTEM_HEALTH)])
async def get_system_health(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns high-level system vitality metrics.
    Reuses logic from dashboard but focuses on health specifics.
    """
    # Real System Metrics
    import psutil
    import os
    process = psutil.Process(os.getpid())
    cpu_usage = psutil.cpu_percent(interval=None)
    
    # Real Database Ping
    db_start = datetime.now()
    try:
        await db.execute(text("SELECT 1"))
        db_latency = f"{(datetime.now() - db_start).total_seconds() * 1000:.1f}ms"
        db_status = "UP"
    except:
        db_latency = "0ms"
        db_status = "DOWN"

    # Real Redis Ping
    redis_start = datetime.now()
    try:
        import redis as redis_lib
        redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        r = redis_lib.from_url(redis_url, socket_connect_timeout=1)
        r.ping()
        redis_latency = f"{(datetime.now() - redis_start).total_seconds() * 1000:.1f}ms"
        redis_status = "UP"
    except:
        redis_latency = "0ms"
        redis_status = "DOWN"

    # Calculate global system uptime
    uptime_val = "N/A"

    try:
        up_q = await db.execute(select(func.count(SourceHealthEvent.event_id)).where(SourceHealthEvent.status == "UP"))
        total_q = await db.execute(select(func.count(SourceHealthEvent.event_id)))
        up_c = up_q.scalar() or 0
        total_c = total_q.scalar() or 0
        if total_c > 0:
            uptime_val = f"{(up_c / total_c * 100):.2f}%"
    except: pass

    # Real Gateway Latency (DB Ping as proxy)
    gateway_latency = db_latency if db_latency != "0ms" else "Unknown"


    # Real Error Rate (Source Failures in last 24h)
    error_rate = "0.00%"
    try:
        past_24h = datetime.utcnow() - timedelta(days=1)
        fail_q = await db.execute(select(func.count(SourceHealthEvent.event_id)).where(SourceHealthEvent.status != "UP", SourceHealthEvent.timestamp >= past_24h))
        total_24_q = await db.execute(select(func.count(SourceHealthEvent.event_id)).where(SourceHealthEvent.timestamp >= past_24h))
        fail_c = fail_q.scalar() or 0
        total_24_c = total_24_q.scalar() or 0
        if total_24_c > 0:
            error_rate = f"{(fail_c / total_24_c * 100):.2f}%"
    except: pass

    # Active Background Tasks (Active Sources as proxy)
    active_tasks = "0"
    try:
        tasks_q = await db.execute(select(func.count(SourceConfig.source_id)).where(SourceConfig.is_active == True))
        active_tasks = str(tasks_q.scalar() or 0)
    except: pass

    return {
        "services": [
            {
                "component": "API Gateway",
                "status": "UP",
                "latency": gateway_latency,
                "uptime": uptime_val,
                "load": f"{cpu_usage:.1f}%"
            },
            {
                "component": "Database (Supabase)",
                "status": db_status,
                "latency": db_latency,
                "uptime": uptime_val,
                "load": "-"
            },


            {
                "component": "Redis / Celery Cluster",
                "status": redis_status,
                "latency": redis_latency,
                "uptime": uptime_val,
                "load": "-"
            }
        ],
        "stats": {
            "uptime": uptime_val,
            "latency": gateway_latency,
            "error_rate": error_rate,
            "active_tasks": active_tasks
        }
    }

@router.post("/trigger", dependencies=[requires_permission(Permission.VIEW_SYSTEM_HEALTH)])
async def trigger_health_check(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Manually triggers a health check for all sources.
    """
    try:
        results = await HealthCheckService.check_all_sources(db)
        return {"status": "success", "checks_performed": len(results)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/cache/clear", dependencies=[requires_permission(Permission.CONFIGURE_SYSTEM)])
async def clear_system_cache(
    user: UserAccount = Depends(get_current_user)
):
    """
    Clears the Redis cache (Simulated for safety in this demo, or real if Redis connected).
    """
    import os
    try:
        redis_url = os.getenv("REDIS_URL")
        if redis_url:
            import redis
            r = redis.from_url(redis_url, socket_connect_timeout=1)
            r.flushdb() # CAUTION: Flushes entire DB
            return {"status": "success", "message": "Cache cleared successfully"}
        return {"status": "success", "message": "Cache cleared (simulated - no redis)"}
    except Exception as e:
        # Don't fail hard on cache clear
        return {"status": "warning", "message": f"Cache clear partial: {str(e)}"}
