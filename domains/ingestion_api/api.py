
from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, update, delete, desc, case, and_
from typing import List, Optional
from uuid import uuid4
from datetime import datetime, timedelta
from secrets import token_urlsafe

from infrastructure.database.session import get_db
from domains.ingestion_api.models import SourceConfig, ApiCredential, CanonicalTransaction, SourceHealthEvent
from domains.governance.models import UserAccount, AuditLog
from app.core.dependencies import get_current_user
from domains.ingestion_api.schemas import (
    SourceCreate, SourceResponse, CanonicalTransactionResponse,
    TransactionSearchRequest, PaginatedTransactionResponse
)
from app.core.cache import cache_response, invalidate_cache

router = APIRouter()

@router.delete("/sources/")
async def catch_delete_no_id():
    raise HTTPException(status_code=400, detail="Missing Source ID in deletion request")

@router.get("/sources", response_model=List[SourceResponse])
# @cache_response(expire=60, key_prefix="sources:list")  <-- DISABLED CACHE FOR NOW TO FIX CREATE/DELETE LATENCY
async def list_sources(
    request: Request,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    # Get Configs
    result = await db.execute(
        select(SourceConfig).where(
            SourceConfig.tenant_id == user.tenant_id,
            SourceConfig.deleted_at == None # Exclude deleted
        )
    )
    sources = result.scalars().all()
    
    response = []
    
    # Get all max timestamps for sync
    source_ids = [s.source_id for s in sources]
    last_sync_map = {}
    health_stats_map = {}
    
    if source_ids:
        # 1. Sync Timestamps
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

        # 2. Health Metrics (Real Calculation)
        from domains.ingestion_api.models import SourceHealthEvent
        from datetime import timedelta
        
        # Fetch events from last 24 hours
        cutoff = datetime.utcnow() - timedelta(hours=24)
        
        health_result = await db.execute(
            select(SourceHealthEvent)
            .where(
                SourceHealthEvent.source_id.in_(source_ids),
                SourceHealthEvent.timestamp >= cutoff
            )
            .order_by(SourceHealthEvent.timestamp.asc()) 
        )
        all_events = health_result.scalars().all()
        
        # Process events in memory
        for event in all_events:
            sid = event.source_id
            if sid not in health_stats_map:
                health_stats_map[sid] = {"events": []}
            health_stats_map[sid]["events"].append(event)
            
    
    def mask_sensitive(config):
        if not config: return {}
        masked = config.copy()
        SENSITIVE_KEYS = {'password', 'secret', 'key', 'private_key', 'auth_token', 'api_key', 'access_token'}
        for k in masked:
            if any(s in k.lower() for s in SENSITIVE_KEYS):
                masked[k] = '********'
        return masked

    for s in sources:
        # Get Last Sync
        last_sync = last_sync_map.get(s.source_id)
        
        # Metrics Logic
        is_active = s.is_active
        latency = "-"
        uptime = "N/A" 
        
        # Real Health Data
        stats = health_stats_map.get(s.source_id)
        if stats and stats["events"]:
            events = stats["events"]
            total_checks = len(events)
            up_checks = len([e for e in events if e.status == 'UP'])
            
            # Calculate Uptime
            if total_checks > 0:
                uptime_val = (up_checks / total_checks) * 100
                uptime = f"{uptime_val:.1f}%"
            
            # Calculate Latency (Latest UP event)
            # Iterate backwards to find last UP
            latest_valid_latency = None
            for e in reversed(events):
                if e.status == 'UP' and e.latency_ms is not None:
                    latest_valid_latency = e.latency_ms
                    break
            
            if latest_valid_latency is not None:
                latency = f"{latest_valid_latency}ms"
            
            # Determine Status based on latest event
            latest_event = events[-1]
            if latest_event.status == 'DOWN':
                pass
        else:
             uptime = "N/A"

        
        if last_sync and not stats:
            delta = (datetime.utcnow() - last_sync).total_seconds()
            if delta < 300: 
                 is_active = True
        
        response.append({
            "id": s.source_id,
            "name": s.source_name,
            "type": s.transport_mode,
            "category": s.category,
            "status": "ACTIVE" if is_active else "INACTIVE",
            "lastSync": last_sync,
            "latency": latency,
            "uptime": uptime,
            "config": mask_sensitive(s.connection_config),
            "field_mapping": s.field_mapping,
            "api_key": None, # Security: Don't leak keys in list
            "schema_type": s.schema_type or "RELATIONAL",
            "automation_config": s.automation_config,
            "pipeline_config": s.pipeline_config,
            "is_active": s.is_active
        })


    # --- FETCH DATASETS (FILE UPLOADS) ---
    from domains.ingestion_file.models import Dataset
    ds_result = await db.execute(
        select(Dataset).where(
            Dataset.tenant_id == user.tenant_id
        ).order_by(Dataset.created_at.desc())
    )
    datasets = ds_result.scalars().all()
    
    # Dataset Metadata Cache (Similar to sources)
    ds_last_sync_map = {}
    if datasets:
        ds_ids = [d.dataset_id for d in datasets]
        ds_sync_result = await db.execute(
            select(
                CanonicalTransaction.batch_id,
                func.max(CanonicalTransaction.transaction_timestamp)
            )
            .where(CanonicalTransaction.batch_id.in_(ds_ids))
            .group_by(CanonicalTransaction.batch_id)
        )
        for row in ds_sync_result:
             ds_last_sync_map[row[0]] = row[1]
             
    # Append Datasets to Response
    for ds in datasets:
        # Determine status based on dataset status
        status = "ACTIVE" if ds.status in ["Processed", "Ingested"] else "INACTIVE"
        last_sync = ds_last_sync_map.get(ds.dataset_id) or ds.created_at
        
        response.append({
            "id": ds.dataset_id,
            "name": ds.name or "Untitled Upload",
            "type": "UPLOAD",
            "category": "File Ingestion",
            "status": status,
            "lastSync": last_sync,
            "latency": "0ms", # Local files have 0 latency
            "uptime": "100%", # Available
            "config": {},
            "field_mapping": {}, # Could extract from manifest
            "api_key": None,
            "schema_type": "RELATIONAL",
            "automation_config": ds.automation_config or {},
            "pipeline_config": {},
            "is_active": True
        })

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
        connection_config=payload.config, 
        schema_type=payload.schema_type,
        source_type=payload.source_type,
        category=payload.category,
        field_mapping=payload.field_mapping,
        automation_config=payload.automation_config,
        pipeline_config=payload.pipeline_config,
        is_active=True

    )
    db.add(new_source)
    await db.flush() # Ensure Source ID is recognized for foreign keys
    
    # Auto-provision API Key for API Sources
    api_key_str = None
    if payload.type == 'API':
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
        "category": new_source.category,
        "status": "ACTIVE",
        "lastSync": None,
        "latency": "-",
        "uptime": "0%",
        "config": new_source.connection_config,
        "field_mapping": new_source.field_mapping,
        "api_key": api_key_str,
        "schema_type": new_source.schema_type,
        "automation_config": new_source.automation_config,
        "pipeline_config": new_source.pipeline_config,
        "is_active": new_source.is_active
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
    
    # 1. Handle Masked Secrets in Config
    new_config = payload.config
    current_config = source.connection_config or {}
    
    for k, v in new_config.items():
        if v == "********" and k in current_config:
            new_config[k] = current_config[k] # Restore original secret
            
    source.source_name = payload.name
    source.transport_mode = payload.type
    source.connection_config = new_config
    source.schema_type = payload.schema_type
    source.source_type = payload.source_type
    source.category = payload.category
    source.field_mapping = payload.field_mapping
    source.automation_config = payload.automation_config
    source.pipeline_config = payload.pipeline_config
    source.is_active = payload.is_active
    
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
        "category": source.category,
        "status": "ACTIVE" if source.is_active else "INACTIVE",
        "lastSync": last_sync,
        "latency": "12ms",
        "uptime": "99.9%",
        "config": source.connection_config,
        "field_mapping": source.field_mapping,
        "schema_type": source.schema_type,
        "automation_config": source.automation_config,
        "pipeline_config": source.pipeline_config,
        "is_active": source.is_active
    }
@router.delete("/sources/{source_id}")
async def delete_source(
    source_id: str,
    strategy: str = "SOFT", # SOFT, HARD, PARTIAL (Archive)
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Delete source with intelligent strategy.
    
    Strategies:
    - HARD: Wipe configuration and ALL transactions immediately.
    - PARTIAL (Archive): Take record out of system operation (Hide from UI) but keep everything.
    - SOFT: Default. Delete connector, but keep existing records in operation/analysis (NULL source_id).
    """
    # 1. Fetch Source
    result = await db.execute(
        select(SourceConfig).where(
            SourceConfig.source_id == source_id,
            SourceConfig.tenant_id == user.tenant_id
        )
    )
    source = result.scalars().first()
    
    if not source:
        raise HTTPException(status_code=404, detail="Source not found")

    try:
        from domains.ingestion_api.models import ApiCredential, SourceHealthEvent, CanonicalTransaction
        from sqlalchemy import update, delete

        if strategy == "HARD":
            # Wipe EVERYTHING
            await db.execute(delete(CanonicalTransaction).where(CanonicalTransaction.source_id == source_id))
            await db.execute(delete(ApiCredential).where(ApiCredential.source_id == source_id))
            await db.execute(delete(SourceHealthEvent).where(SourceHealthEvent.source_id == source_id))
            await db.delete(source)
            msg = "Source and all associated data purged permanently."

        elif strategy == "PARTIAL":
            # Archive Only (Set deleted_at)
            source.deleted_at = datetime.utcnow()
            source.is_active = False
            msg = "Source archived. Data preserved in 'Deleted Connectors' subsection."

        else: # SOFT (Default)
            # Detach Transactions then delete config
            await db.execute(
                update(CanonicalTransaction)
                .where(CanonicalTransaction.source_id == source_id)
                .values(source_id=None)
            )
            await db.execute(delete(ApiCredential).where(ApiCredential.source_id == source_id))
            await db.execute(delete(SourceHealthEvent).where(SourceHealthEvent.source_id == source_id))
            await db.delete(source)
            msg = "Connector deleted. Records retained in operational dashboard for analysis."

        await db.commit()
    except Exception as e:
        await db.rollback()
        import traceback
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=f"Operation failed: {str(e)}")
    
    # Invalidate Cache
    await invalidate_cache(f"sources:list:{user.tenant_id}*")
    
    return {"status": "success", "message": msg}

@router.get("/sources/archived", response_model=List[SourceResponse])
async def get_archived_sources(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """List soft-deleted/archived sources"""
    result = await db.execute(
        select(SourceConfig).where(
            SourceConfig.tenant_id == user.tenant_id,
            SourceConfig.deleted_at != None
        )
    )
    sources = result.scalars().all()
    
    # Minimal response for archived list
    return [
        {
            "id": s.source_id,
            "name": s.source_name,
            "type": s.transport_mode,
            "category": s.category,
            "status": "ARCHIVED",
            "lastSync": s.last_poll_time,
            "latency": "N/A",
            "uptime": "0%",
            "config": s.connection_config,
            "field_mapping": s.field_mapping,
            "is_active": False,
            "schema_type": s.schema_type or "RELATIONAL"
        } 
        for s in sources
    ]


@router.post("/hooks/{source_id}")
async def receive_webhook(
    source_id: str,
    payload: Request,
    db: AsyncSession = Depends(get_db)
    # Note: No user auth dependency as webhooks are external/public.
    # Security is handled via source_id obscurity + signature logic (TODO)
):
    """
    Public Access Point for Real-time Data Ingestion.
    Requires: Valid active source_id.
    Ensures: Data flows through Cleaning & Gatekeeper Engines.
    """
    
    # 1. Fetch Source Config
    result = await db.execute(
        select(SourceConfig).where(SourceConfig.source_id == source_id)
    )
    source = result.scalars().first()
    
    if not source:
        raise HTTPException(status_code=404, detail="Source Endpoint Not Found")
        
    if not source.is_active:
        raise HTTPException(status_code=503, detail="Ingestion Source Paused")
        
    try:
        # 2. Parse Payload
        data = await payload.json()
        
        # Ensure list format for processing
        if isinstance(data, dict):
            records = [data]
        elif isinstance(data, list):
            records = data
        else:
            raise HTTPException(status_code=400, detail="Invalid JSON Payload Format")
            
        # 3. Construct Transformations (Cleaning Rules)
        # Check if settings are in source.transformations (legacy) or pipeline_config (new)
        pipeline_config = (source.pipeline_config or {})
        transformations = (source.transformations or {}).copy()
        
        # Merge new transformation settings from UI
        nested_trans = pipeline_config.get('transformations', {})
        transformations.update(nested_trans)
        
        # Merge Pipeline Toggles into adapter rules if necessary
        stages = pipeline_config.get('stages', {})
        is_cleaning = stages.get('cleaning', True)
        
        # Map UI toggles to Adapter Rules (Legacy/Adapter Internal)
        transformations['cleaning_rules'] = {
            "null_normalization": True,
            "trim_whitespace": True,
            "text_case_standardization": is_cleaning,
            "negative_value_handling": False,
            "currency_normalization": True
        }
        
        # 4. Trigger Ingestion Service (The Pipeline)
        # Lazy import to avoid circulars
        from domains.ingestion_file.services import ApiConnectivityIngestionService
        
        metrics = await ApiConnectivityIngestionService.ingest_stream(
            db=db,
            tenant_id=source.tenant_id,
            source_id=source_id,
            payload=records,
            mapping=source.field_mapping or {},
            transformations=transformations,
            pipeline_config=source.pipeline_config
        )
        
        return {
            "status": "accepted",
            "ingested": metrics.get("valid", 0),
            "quarantined": metrics.get("quarantined", 0)
        }
        
    except Exception as e:
        import traceback
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=f"Ingestion Failure: {str(e)}")
async def delete_source(
    source_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Delete a source configuration and its dependent credentials"""
    
    # 1. Verify Existence and Ownership
    exist_check = await db.execute(select(SourceConfig).where(SourceConfig.source_id == source_id))
    source_exists = exist_check.scalars().first()
    
    if not source_exists:
        raise HTTPException(status_code=404, detail=f"Source {source_id} not found in database.")
    
    if source_exists.tenant_id != user.tenant_id:
        raise HTTPException(status_code=403, detail="Permission denied: Source belongs to another tenant.")

    source = source_exists
    
    try:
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

@router.get("/ingestion/canonical-schema")
async def get_canonical_schema(sector: str = "GOVTECH"):
    """
    Returns the System's Required Data Model (Canonical Targets).
    Filtered by sector: GOVTECH, FINTECH, BANKING.
    """
    base_groups = [
        {
            "name": "1. Core Transaction Identity",
            "fields": ['transaction_id', 'external_reference', 'transaction_type', 'transaction_status', 'transaction_channel']
        },
        {
            "name": "2. Financial & Monetary",
            "fields": ['gross_amount', 'net_amount', 'currency_code', 'fee_amount', 'tax_amount']
        },
        {
            "name": "6. Time, Lifecycle & Control",
            "fields": ['initiated_at', 'completed_at', 'business_date']
        },
        {
            "name": "8. Audit Trail & Evidence",
            "fields": ['audit_hash', 'audit_action', 'audit_actor', 'audit_timestamp']
        }
    ]

    sector_specific = []
    
    if sector.upper() == "GOVTECH":
        sector_specific = [
            {
                "name": "3. Payer / Citizen Identity",
                "fields": ['payer_type', 'payer_id', 'nin', 'bvn', 'business_reg_no']
            },
            {
                "name": "4. MDA & Revenue Mapping",
                "fields": ['mda_id', 'mda_name', 'revenue_head_code', 'revenue_head_name', 'sub_revenue_code']
            },
            {
                "name": "9. Analytics & Reporting",
                "fields": ['revenue_category', 'sector_tag', 'policy_program_id']
            }
        ]
    elif sector.upper() == "FINTECH":
        sector_specific = [
            {
                "name": "10. Wallet & Account Mapping",
                "fields": ['source_account_id', 'destination_account_id', 'source_account_type', 'opening_balance', 'closing_balance']
            },
            {
                "name": "3. Customer Identity (KYC)",
                "fields": ['customer_type', 'kyc_level', 'phone_number', 'email_address']
            },
            {
                "name": "7. Compliance & Risk",
                "fields": ['risk_score', 'fraud_flag', 'velocity_flag', 'aml_flag']
            }
        ]
    elif sector.upper() == "BANKING":
        sector_specific = [
            {
                "name": "11. Core Banking Ledger",
                "fields": ['debit_account_no', 'credit_account_no', 'debit_gl_account', 'credit_gl_account', 'value_date', 'transaction_code']
            },
            {
                "name": "12. Inter-Bank & Switch Layer",
                "fields": ['network_transaction_id', 'sending_bank_code', 'receiving_bank_code', 'retrieval_reference_number', 'trace_audit_number', 'message_type_indicator']
            }
        ]

    return {"groups": base_groups + sector_specific}

@router.api_route("/ingestion/adapter-schema", methods=["GET", "POST"])
async def get_adapter_schema(
    type: str,
    source_id: Optional[str] = None,
    payload: Optional[dict] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns the 'Detected Source Fields' for a specific adapter type.
    Priority:
    1. Direct 'config' in POST payload (for unsaved/draft connectors)
    2. 'source_id' lookup (for existing connectors)
    """
    from app.ingestion.services import ApiConnectivityIngestionService
    
    try:
        config = {}
        
        # 1. Use config from body if provided (POST)
        if payload and 'config' in payload:
            config = payload['config']
        # 2. Otherwise use source_id to fetch from DB
        elif source_id:
            res = await db.execute(
                select(SourceConfig).where(
                    SourceConfig.source_id == source_id,
                    SourceConfig.tenant_id == user.tenant_id
                )
            )
            source = res.scalars().first()
            if source and source.connection_config:
                config = source.connection_config

        if not config and not source_id:
             # Basic fallback if no config/id provided
             return {"fields": []}

        service = ApiConnectivityIngestionService()
        driver = service._get_driver(SourceConfig(transport_mode=type, connection_config=config))
        
        if not driver:
            return {"fields": []}
            
        if hasattr(driver, 'get_schema'):
             return driver.get_schema()
        
        return {"fields": []}
        
    except Exception as e:
        import traceback
        traceback.print_exc()
        return {"fields": []}

@router.get("/gateway/metrics")
async def get_gateway_metrics(
    db: AsyncSession = Depends(get_db),
    current_user: UserAccount = Depends(get_current_user)
):
    """
    Get real-time metrics for the API Gateway Dashboard.
    Aggregates data from AuditLogs and SourceHealthEvents.
    """
    now = datetime.utcnow()
    last_24h = now - timedelta(hours=24)

    # 1. Traffic Data (Last 24h grouped by hour)
    # We fetch relevant logs and aggregate in memory
    stmt = (
        select(AuditLog)
        .where(AuditLog.created_at >= last_24h)
        # Filter for ingestion related logs if possible, or all for now
        # .where(AuditLog.action.ilike("INGEST%")) 
    )
    result = await db.execute(stmt)
    logs = result.scalars().all()

    traffic_map = {}
    total_requests = 0
    threats_blocked = 0
    security_events = []

    for log in logs:
        # Time bucket
        t_key = log.created_at.strftime("%H:00")
        if t_key not in traffic_map:
            traffic_map[t_key] = {"time": t_key, "requests": 0, "errors": 0}
        
        traffic_map[t_key]["requests"] += 1
        total_requests += 1

        details = log.details or {}
        # Count errors
        if isinstance(details, dict) and details.get('status') in ['failed', 'error']:
            traffic_map[t_key]["errors"] += 1
        
        # Count threats
        if log.action in ['SSRF_BLOCK', 'MAGIC_NUMBER_FAIL', 'AUTH_FAIL']:
            threats_blocked += 1
            
    # Fill gaps for 24h chart
    chart_data = []
    # We want exact 24 slots ending at current hour
    current_hour_dt = now.replace(minute=0, second=0, microsecond=0)
    for i in range(24):
        # Go backwards or forwards. Let's go backwards 23h to now.
        dt = current_hour_dt - timedelta(hours=23-i) 
        k = dt.strftime("%H:00")
        chart_data.append(traffic_map.get(k, {"time": k, "requests": 0, "errors": 0}))

    # 2. Security Events Feed (Latest 10)
    sec_stmt = (
        select(AuditLog)
        .where(AuditLog.action.in_(['SSRF_BLOCK', 'MAGIC_NUMBER_FAIL', 'AUTH_FAIL', 'INGEST_FILE_FAIL', 'INGEST_API_FAIL']))
        .order_by(desc(AuditLog.created_at))
        .limit(10)
    )
    sec_res = await db.execute(sec_stmt)
    sec_logs = sec_res.scalars().all()
    
    for log in sec_logs:
        details = log.details or {}
        sev = "LOW"
        if log.action == 'SSRF_BLOCK': sev = "HIGH"
        elif log.action == 'MAGIC_NUMBER_FAIL': sev = "MEDIUM"
        
        security_events.append({
            "id": log.log_id,
            "type": log.action,
            "target": str(details.get('filename') or details.get('endpoint') or "System"),
            "source": str(details.get('file_type') or details.get('ip') or "Unknown"),
            "time": log.created_at.strftime("%I:%M %p"),
            "severity": sev
        })

    # 3. Health Stats (Avg Latency, Node Status & Availability)
    # Get active sources
    sources_res = await db.execute(select(SourceConfig).where(SourceConfig.is_active == True))
    active_sources = sources_res.scalars().all()
    
    total_latency = 0
    latency_count = 0
    active_nodes_count = 0
    node_status = []
    
    # Calculate global availability (UP events / Total checks in last 24h)
    availability_stats = await db.execute(
        select(
            func.count(SourceHealthEvent.event_id),
            func.sum(case((SourceHealthEvent.status == 'UP', 1), else_=0))
        ).where(SourceHealthEvent.timestamp >= last_24h)
    )
    total_checks, up_checks = availability_stats.first()
    
    availability = 0.0
    if total_checks and total_checks > 0:
        availability = (up_checks / total_checks) * 100

    for src in active_sources:
        # Get latest event
        ev_res = await db.execute(
            select(SourceHealthEvent)
            .where(SourceHealthEvent.source_id == src.source_id)
            .order_by(desc(SourceHealthEvent.timestamp))
            .limit(1)
        )
        ev = ev_res.scalars().first()
        
        status_str = ev.status if ev else "UNKNOWN"
        lat = ev.latency_ms if ev else 0
        
        if status_str == 'UP':
            active_nodes_count += 1
            if lat > 0:
                total_latency += lat
                latency_count += 1
                
        node_status.append({
            "name": src.source_name,
            "status": status_str,
            "latency": lat
        })
        
    avg_latency = round(total_latency / latency_count) if latency_count > 0 else 0

    return {
        "metrics": {
            "total_requests_24h": total_requests,
            "avg_latency": avg_latency,
            "threats_blocked": threats_blocked,
            "active_nodes": active_nodes_count,
            "total_nodes": len(active_sources),
            "availability": round(availability, 2)
        },
        "traffic_data": chart_data,
        "security_events": security_events,
        "node_status": node_status
    }
@router.get("/sources/{source_id}/health")
async def get_source_health(
    source_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Get latest health status for a specific source"""
    # 1. Verify Ownership
    res = await db.execute(
        select(SourceConfig).where(
            SourceConfig.source_id == source_id,
            SourceConfig.tenant_id == user.tenant_id
        )
    )
    if not res.scalars().first():
        raise HTTPException(status_code=404, detail="Source not found")

    # 2. Get latest event
    ev_res = await db.execute(
        select(SourceHealthEvent)
        .where(SourceHealthEvent.source_id == source_id)
        .order_by(desc(SourceHealthEvent.timestamp))
        .limit(1)
    )
    ev = ev_res.scalars().first()
    
    if not ev:
        return {
            "status": "UNKNOWN",
            "latency": 0,
            "error": None,
            "stages": {}
        }
        
    return {
        "status": ev.status,
        "latency": ev.latency_ms,
        "error": ev.error_message,
        "stages": ev.stage_health or {},
        "timestamp": ev.timestamp
    }

@router.get("/ingestion/clean-data", response_model=List[CanonicalTransactionResponse])
async def get_clean_data(
    limit: int = 100,
    offset: int = 0,
    category: Optional[str] = None,
    status: Optional[str] = None,
    min_amount: Optional[float] = None,
    max_amount: Optional[float] = None,
    min_quality: Optional[float] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Fetch cleaned, canonical transactions for the 'Clean Data Views' dashboard with filtering.
    """
    stmt = select(CanonicalTransaction).where(CanonicalTransaction.tenant_id == user.tenant_id)
    
    if category:
        stmt = stmt.where(CanonicalTransaction.category == category)
    if status:
        stmt = stmt.where(CanonicalTransaction.status == status)
    if min_amount is not None:
        stmt = stmt.where(CanonicalTransaction.amount_major >= min_amount)
    if max_amount is not None:
        stmt = stmt.where(CanonicalTransaction.amount_major <= max_amount)
    if min_quality is not None:
        stmt = stmt.where(CanonicalTransaction.quality_score >= min_quality)
    if start_date:
        stmt = stmt.where(CanonicalTransaction.transaction_timestamp >= start_date)
    if end_date:
        stmt = stmt.where(CanonicalTransaction.transaction_timestamp <= end_date)
        
    result = await db.execute(
        stmt.order_by(desc(CanonicalTransaction.transaction_timestamp))
        .offset(offset)
        .limit(limit)
    )
    return result.scalars().all()

@router.post("/ingestion/transactions/search", response_model=PaginatedTransactionResponse)
async def search_transactions(
    payload: TransactionSearchRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Advanced search for transactions with pagination and filtering.
    """
    # Base query
    stmt = select(CanonicalTransaction).where(CanonicalTransaction.tenant_id == user.tenant_id)
    count_stmt = select(func.count()).select_from(CanonicalTransaction).where(CanonicalTransaction.tenant_id == user.tenant_id)

    # Dynamic Filters
    filters = []
    if payload.status and payload.status != 'All':
        filters.append(CanonicalTransaction.status == payload.status)
    
    if payload.category and payload.category != 'All':
        filters.append(CanonicalTransaction.category == payload.category)
        
    if payload.min_amount is not None:
        filters.append(CanonicalTransaction.amount_major >= payload.min_amount)
        
    if payload.max_amount is not None:
        filters.append(CanonicalTransaction.amount_major <= payload.max_amount)
        
    if payload.start_date:
        filters.append(CanonicalTransaction.transaction_timestamp >= datetime.fromisoformat(payload.start_date.replace('Z', '')))
    
    if payload.end_date:
        filters.append(CanonicalTransaction.transaction_timestamp <= datetime.fromisoformat(payload.end_date.replace('Z', '')))
        
    if payload.search:
        search_pattern = f"%{payload.search}%"
        filters.append(
            (CanonicalTransaction.external_ref_id.ilike(search_pattern)) | 
            (CanonicalTransaction.sender_id.ilike(search_pattern)) | 
            (CanonicalTransaction.receiver_id.ilike(search_pattern))
        )

    if payload.source_id and payload.source_id != 'All':
        if payload.source_id.startswith('DS-'):
            # Filter by File Upload Batch
            filters.append(CanonicalTransaction.batch_id == payload.source_id)
        else:
            # Filter by API Source
            filters.append(CanonicalTransaction.source_id == payload.source_id)

    if payload.min_quality is not None:
        filters.append(CanonicalTransaction.quality_score >= payload.min_quality)
    
    if payload.max_quality is not None:
        filters.append(CanonicalTransaction.quality_score <= payload.max_quality)
        
    if payload.location_country and payload.location_country != 'All':
        filters.append(CanonicalTransaction.location_country == payload.location_country)

    if filters:
        stmt = stmt.where(and_(*filters))
        count_stmt = count_stmt.where(and_(*filters))

    # Calculate Total
    total_res = await db.execute(count_stmt)
    total = total_res.scalar() or 0
    
    # Pagination
    offset = (payload.page - 1) * payload.limit
    result = await db.execute(
        stmt.order_by(desc(CanonicalTransaction.transaction_timestamp))
        .offset(offset)
        .limit(payload.limit)
    )
    
    return {
        "data": result.scalars().all(),
        "total": total,
        "page": payload.page,
        "limit": payload.limit
    }

@router.get("/ingestion/credentials")
async def list_credentials(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """List all API credentials for the tenant"""
    # Join with SourceConfig to ensure tenant isolation
    stmt = (
        select(ApiCredential, SourceConfig.source_name)
        .join(SourceConfig, ApiCredential.source_id == SourceConfig.source_id)
        .where(SourceConfig.tenant_id == user.tenant_id)
    )
    result = await db.execute(stmt)
    
    # Format response
    creds = []
    for cred, source_name in result:
        creds.append({
            "cred_id": cred.cred_id,
            "source_id": cred.source_id,
            "source_name": source_name,
            "key_prefix": cred.key_value[:8] + "..." if cred.key_value else "N/A",
            "created_at": "2024-01-01", # Todo: Add created_at to model
            "is_active": cred.is_active,
            "scopes": cred.scopes or ["ingest:write"]
        })
    return creds

@router.post("/ingestion/credentials")
async def create_credential(
    payload: dict, # { "source_id": "..." }
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Generate a new API Key for a source"""
    source_id = payload.get("source_id")
    if not source_id:
        raise HTTPException(status_code=400, detail="source_id is required")
        
    # Verify source ownership
    src = await db.get(SourceConfig, source_id)
    if not src or src.tenant_id != user.tenant_id:
        raise HTTPException(status_code=404, detail="Source not found")
        
    # Generate Key
    new_key = f"sk_live_{token_urlsafe(24)}"
    cred = ApiCredential(
        cred_id=str(uuid4()),
        source_id=source_id,
        key_value=new_key,
        is_active=True,
        scopes=["ingest:write"]
    )
    db.add(cred)
    await db.commit()
    
    return {
        "cred_id": cred.cred_id,
        "key_value": new_key, # Return full key only once
        "source_id": source_id
    }

@router.delete("/ingestion/credentials/{cred_id}")
async def revoke_credential(
    cred_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Revoke an API Key"""
    # Check ownership via join
    stmt = (
        select(ApiCredential)
        .join(SourceConfig)
        .where(
            ApiCredential.cred_id == cred_id,
            SourceConfig.tenant_id == user.tenant_id
        )
    )
    result = await db.execute(stmt)
    cred = result.scalars().first()
    
    if not cred:
        raise HTTPException(status_code=404, detail="Credential not found")
        
    await db.delete(cred)
    await db.commit()
    return {"status": "revoked"}

@router.get("/ingestion/transactions/{trace_id}", response_model=CanonicalTransactionResponse)
async def get_transaction_detail(
    trace_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Get full details of a single transaction including metadata, splits, and device info.
    """
    stmt = select(CanonicalTransaction).where(
        CanonicalTransaction.trace_id == trace_id,
        CanonicalTransaction.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    tx = result.scalars().first()
    
    if not tx:
        raise HTTPException(status_code=404, detail="Transaction not found")
        
    return tx
