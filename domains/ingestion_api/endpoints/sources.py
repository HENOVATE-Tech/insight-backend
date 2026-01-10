from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, case
from typing import List, Optional
from uuid import uuid4
from pydantic import BaseModel
from datetime import datetime

from app.core.database import get_db
from app.core.models import SourceConfig, UserAccount, CanonicalTransaction, ApiCredential
from app.core.dependencies import get_current_user

router = APIRouter()

@router.delete("/sources/")
async def catch_delete_no_id():
    raise HTTPException(status_code=400, detail="Missing Source ID in deletion request")

class SourceCreate(BaseModel):
    name: str
    type: str # 'API', 'SFTP', 'UPLOAD'
    source_type: str = "TRANSACTION" # Treat As
    config: dict = {} # Connection Config
    field_mapping: dict = {} # Schema Mapping
    schema_type: str = "RELATIONAL"
    category: Optional[str] = "UNASSIGNED"

class SourceResponse(BaseModel):
    id: str
    name: str
    type: str
    source_type: str
    status: str
    lastSync: Optional[datetime]
    latency: str
    uptime: str
    config: Optional[dict] = {}
    field_mapping: Optional[dict] = {}
    api_key: Optional[str] = None
    schema_type: str = "RELATIONAL"
    category: str = "UNASSIGNED"

from sqlalchemy import func

from app.core.cache import cache_response, invalidate_cache

@router.get("/sources", response_model=List[SourceResponse])
@cache_response(expire=60, key_prefix="sources:list")
async def list_sources(
    request: Request,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    # Get Configs
    result = await db.execute(
        select(SourceConfig).where(SourceConfig.tenant_id == user.tenant_id)
    )
    sources = result.scalars().all()
    
    import sys
    sys.stderr.write(f"\n[DEBUG] LIST ATTEMPT: tenant={user.tenant_id}, found={len(sources)}\n")
    for s in sources:
        sys.stderr.write(f" - ID: {s.source_id}, NAME: {s.source_name}\n")
    sys.stderr.flush()
    
    response = []
    
    # Optimize: Get all max timestamps in one query (Group By)
    # This avoids N+1 queries loop
    source_ids = [s.source_id for s in sources]
    last_sync_map = {}
    
    if source_ids:
        # Check if we have transaction_timestamp index
        # (Assuming optimization in place, if not, this is still better than N queries)
        sync_result = await db.execute(
            select(
                CanonicalTransaction.source_id,
                func.max(CanonicalTransaction.transaction_timestamp)
            )
            .where(CanonicalTransaction.source_id.in_(source_ids))
            .group_by(CanonicalTransaction.source_id)
        )
        for row in sync_result:
             last_sync_map[row[0]] = row[1]
    
    response = []
    for s in sources:
        # Get Last Sync Time from Memory
        last_sync = last_sync_map.get(s.source_id)
        
        from domains.ingestion_api.models import SourceHealthEvent
        
        # Get real metrics for this source (last 24h)
        metrics_res = await db.execute(
            select(
                func.count(SourceHealthEvent.event_id),
                func.sum(case((SourceHealthEvent.status == 'UP', 1), else_=0)),
                func.avg(SourceHealthEvent.latency_ms)
            ).where(
                SourceHealthEvent.source_id == s.source_id,
                SourceHealthEvent.timestamp >= datetime.utcnow() - timedelta(days=1)
            )
        )
        total_checks, up_checks, avg_latency = metrics_res.first()
        
        is_active = s.is_active
        uptime = "100%"
        if total_checks and total_checks > 0:
            uptime = f"{(up_checks / total_checks * 100):.1f}%"
        
        latency = f"{int(avg_latency)}ms" if avg_latency else "-"
        
        if last_sync:
            delta = (datetime.utcnow() - last_sync).total_seconds()
            if delta < 300: # Active in last 5 mins
                is_active = True
            else:
                latency = "-"
                # is_active = False # Keep config status, but maybe show warning?
        
        # Get API Key if applicable
        api_key_val = None
        if s.transport_mode == 'API':
            cred_res = await db.execute(select(ApiCredential).where(ApiCredential.source_id == s.source_id))
            cred = cred_res.scalars().first()
            if cred:
                api_key_val = cred.key_value

        response.append(SourceResponse(
            id=s.source_id,
            name=s.source_name,
            type=s.transport_mode,
            source_type=s.source_type or "TRANSACTION",
            status="ACTIVE" if is_active else "INACTIVE",
            lastSync=last_sync,
            latency=latency,
            uptime=uptime,
            config=s.connection_config,
            field_mapping=s.field_mapping,
            api_key=None, # Don't expose API key in list
            schema_type=s.schema_type,
            category=s.category or "UNASSIGNED"
        ))
    return response

@router.post("/sources", response_model=SourceResponse)
async def create_source(
    payload: SourceCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    new_source = SourceConfig(
        source_id=str(uuid4()),
        tenant_id=user.tenant_id,
        source_name=payload.name,
        transport_mode=payload.type,
        source_type=payload.source_type,
        connection_config=payload.config,
        field_mapping=payload.field_mapping, 
        schema_type=payload.schema_type,
        category=payload.category or "UNASSIGNED",
        is_active=True
    )
    db.add(new_source)
    await db.flush() # Ensure Source ID is recognized for foreign keys
    
    # Auto-provision API Key for API Sources
    api_key_str = None
    if payload.type == 'API':
        from secrets import token_urlsafe
        api_key_str = f"sk_live_{token_urlsafe(24)}"
        new_cred = ApiCredential(
            cred_id=str(uuid4()),
            source_id=new_source.source_id,
            key_value=api_key_str,
            is_active=True
        )
        db.add(new_cred)
    
    await db.commit()
    await db.refresh(new_source)
    
    # Invalidate Cache
    await invalidate_cache(f"sources:list:{user.tenant_id}*")

    return {
        "id": new_source.source_id,
        "name": new_source.source_name,
        "type": new_source.transport_mode,
        "source_type": new_source.source_type or "TRANSACTION",
        "status": "ACTIVE",
        "lastSync": None,
        "latency": "-",
        "uptime": "-",
        "config": new_source.connection_config,
        "field_mapping": new_source.field_mapping,
        "api_key": api_key_str,
        "schema_type": new_source.schema_type,
        "category": new_source.category or "UNASSIGNED"
    }

@router.put("/sources/{source_id}", response_model=SourceResponse)
async def update_source(
    source_id: str,
    payload: SourceCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Update an existing source configuration"""
    # Get the source
    result = await db.execute(
        select(SourceConfig).where(
            SourceConfig.source_id == source_id,
            SourceConfig.tenant_id == user.tenant_id
        )
    )
    source = result.scalars().first()
    
    if not source:
        raise HTTPException(status_code=404, detail="Source not found")
    
    # Update fields
    source.source_name = payload.name
    source.transport_mode = payload.type
    source.source_type = payload.source_type
    source.connection_config = payload.config
    source.field_mapping = payload.field_mapping
    source.schema_type = payload.schema_type
    source.category = payload.category or "UNASSIGNED"
    
    await db.commit()
    await db.refresh(source)
    
    # Invalidate Cache
    await invalidate_cache(f"sources:list:{user.tenant_id}*")

    # Get last sync
    last_tx = await db.execute(
        select(func.max(CanonicalTransaction.transaction_timestamp)).where(
            CanonicalTransaction.source_id == source.source_id
        )
    )
    last_sync = last_tx.scalar()
    
    return {
        "id": source.source_id,
        "name": source.source_name,
        "type": source.transport_mode,
        "source_type": source.source_type or "TRANSACTION",
        "status": "ACTIVE" if source.is_active else "INACTIVE",
        "lastSync": last_sync,
        "latency": "12ms",
        "uptime": "-",
        "config": source.connection_config,
        "field_mapping": source.field_mapping,
        "schema_type": source.schema_type,
        "category": source.category or "UNASSIGNED"
    }

@router.delete("/sources/{source_id}")
async def delete_source(
    source_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Delete a source configuration and its dependent credentials"""
    import sys
    sys.stderr.write(f"\n[DEBUG] DELETE ATTEMPT: source_id={source_id}, user_tenant={user.tenant_id}\n")
    
    # 1. Verify Existence and Ownership
    exist_check = await db.execute(select(SourceConfig).where(SourceConfig.source_id == source_id))
    source_exists = exist_check.scalars().first()
    
    if not source_exists:
        sys.stderr.write(f"ERROR: Source {source_id} not found in DB.\n")
        sys.stderr.flush()
        raise HTTPException(status_code=404, detail=f"Source {source_id} not found in database.")
    
    if source_exists.tenant_id != user.tenant_id:
        sys.stderr.write(f"ERROR: Tenant mismatch. Source owner={source_exists.tenant_id}, Req user={user.tenant_id}\n")
        sys.stderr.flush()
        raise HTTPException(status_code=403, detail="Permission denied: Source belongs to another tenant.")

    sys.stderr.flush()
    source = source_exists
    
    try:
        from sqlalchemy import update, delete

        # 2. Delete linked API Credentials
        await db.execute(delete(ApiCredential).where(ApiCredential.source_id == source_id))

        # 3. Nullify linkage in Transactions (Lineage Preservation)
        await db.execute(
            update(CanonicalTransaction)
            .where(CanonicalTransaction.source_id == source_id)
            .values(source_id=None)
        )

        # 4. Delete the source itself
        await db.delete(source)
        await db.commit()
        
        # Invalidate Cache
        await invalidate_cache(f"sources:list:{user.tenant_id}*")

        return {"message": "Source and dependencies removed successfully", "source_id": source_id}
    except Exception as e:
        await db.rollback()
        print(f"❌ Deletion failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to delete source: {str(e)}")

@router.patch("/sources/{source_id}/toggle")
async def toggle_source(
    source_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Toggle source active status"""
    # Get the source
    result = await db.execute(
        select(SourceConfig).where(
            SourceConfig.source_id == source_id,
            SourceConfig.tenant_id == user.tenant_id
        )
    )
    source = result.scalars().first()
    
    if not source:
        raise HTTPException(status_code=404, detail="Source not found")
    
    # Toggle active status
    source.is_active = not source.is_active
    await db.commit()
    
    return {
        "message": "Source status updated",
        "source_id": source_id,
        "is_active": source.is_active
    }
