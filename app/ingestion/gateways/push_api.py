from fastapi import APIRouter, HTTPException, BackgroundTasks, Depends
from typing import List, Dict, Any
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from uuid import uuid4

from app.core.database import get_db
from app.core.models import TenantConfig, SourceConfig, CanonicalTransaction, ApiCredential
from app.ingestion.adapters.universal_adapter import IngestionAdapter
from app.core.dependencies import verify_source_api_key

router = APIRouter()

@router.post("/ingest/push/{tenant_id}/{source_id}", status_code=202)
async def push_gateway(
    tenant_id: str, 
    source_id: str, 
    payload: List[Dict[str, Any]], 
    background_tasks: BackgroundTasks,
    flow_direction: str = None, # Optional: INFLOW, OUTFLOW overrides config
    db: AsyncSession = Depends(get_db),
    credential: ApiCredential = Depends(verify_source_api_key)
):
    """
    Enterprise Push Gateway.
    Secured by X-API-KEY.
    Separated logic: Now uses ApiConnectivityIngestionService.
    """
    if credential.source_id != source_id:
         raise HTTPException(status_code=403, detail="API Key does not match Source ID")

    result = await db.execute(
        select(SourceConfig).where(
            SourceConfig.tenant_id == tenant_id,
            SourceConfig.source_id == source_id,
            SourceConfig.is_active == True
        )
    )
    source_config = result.scalars().first()
    
    if not source_config:
        raise HTTPException(status_code=404, detail="Source not found or inactive")

    t_result = await db.execute(select(TenantConfig).where(TenantConfig.tenant_id == tenant_id))
    tenant_config = t_result.scalars().first()
    
    caps = tenant_config.capabilities or {}
    if not caps.get("can_ingest", False):
         raise HTTPException(status_code=403, detail="Ingestion capability disabled for this tenant.")

    if len(payload) > 5000:
        raise HTTPException(status_code=413, detail="Batch size limit 5000")

    mapping = source_config.field_mapping
    transformations = source_config.transformations
    
    if flow_direction in ["INFLOW", "OUTFLOW"]:
        mapping["default_flow_type"] = flow_direction
    else:
        mapping["default_flow_type"] = source_config.default_flow_direction

    try:
        from workflows.ingestion_tasks import process_batch_task
        task = process_batch_task.delay(tenant_id, source_id, mapping, transformations, payload)
        
        return {
            "status": "accepted", 
            "message": "Ingestion queued for processing (API Connectivity)", 
            "records_received": len(payload),
            "task_id": task.id 
        }
    except Exception as e:
        print(f"⚠️ Celery not available, falling back to inline processing: {e}")
        background_tasks.add_task(process_batch, tenant_id, source_id, mapping, transformations, payload)
        
        return {"status": "accepted", "message": "Ingestion started (inline)", "records_received": len(payload)}

async def process_batch(tenant_id: str, source_id: str, mapping: dict, transformations: dict, raw_records: List[Dict]):
    """
    Background Worker (Inline Fallback):
    Uses the specialized ApiConnectivityIngestionService.
    """
    from app.core.database import AsyncSessionLocal
    from app.ingestion.services import ApiConnectivityIngestionService
    
    async with AsyncSessionLocal() as db:
        result = await ApiConnectivityIngestionService.ingest_stream(
            db=db,
            tenant_id=tenant_id,
            source_id=source_id,
            payload=raw_records,
            mapping=mapping,
            transformations=transformations
        )
        print(f"✅ [API Connect] Processed batch: {result}")
