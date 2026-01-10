
from fastapi import APIRouter, Depends, HTTPException, Body, UploadFile, File, Form
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from infrastructure.database.session import get_db
from domains.ingestion_file.models import Dataset
from domains.governance.models import UserAccount
from app.core.dependencies import get_current_user
from datetime import datetime
from typing import List, Dict, Any, Optional
from domains.ingestion_file.services import FileUploadIngestionService, DatasetService

router = APIRouter()

@router.post("/datasets")
async def create_dataset(
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Delegates to DatasetService.
    """
    try:
        new_dataset = await DatasetService.create_dataset_entity(db, user, payload)
        
        return {
            "dataset_id": new_dataset.dataset_id,
            "name": new_dataset.name,
            "tenant_id": new_dataset.tenant_id,
            "status": new_dataset.status,
            "created_at": new_dataset.created_at.isoformat() if new_dataset.created_at else None
        }
    except Exception as e:
        import traceback
        error_msg = traceback.format_exc()
        # Logging could be moved to a logger utility
        raise HTTPException(status_code=500, detail=f"Dataset creation failed: {str(e)}")

@router.get("/datasets")
async def list_datasets(
    limit: int = 50,
    offset: int = 0,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(Dataset)
        .where(Dataset.tenant_id == user.tenant_id)
        .order_by(Dataset.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    return result.scalars().all()
    
@router.get("/datasets/{dataset_id}")
async def get_dataset(
    dataset_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
    )
    dataset = result.scalars().first()
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")
    return dataset

@router.delete("/datasets/{dataset_id}")
async def delete_dataset(
    dataset_id: str,
    cleanup_mode: str = "WIPE", # WIPE, UNLIST, QUARANTINE, AUDIT_ONLY
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
    )
    dataset = result.scalars().first()
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")
    
    # Imports
    from domains.ingestion_file.models import IngestionBatch
    from domains.ingestion_api.models import CanonicalTransaction
    from sqlalchemy import delete, update
    
    # Get linked batch IDs
    batch_result = await db.execute(
        select(IngestionBatch.batch_id).where(IngestionBatch.dataset_id == dataset_id)
    )
    batch_ids = list(batch_result.scalars().all())
    target_ids = batch_ids + [dataset_id] # Include dataset_id legacy fallback

    print(f"🗑️ [Delete Dataset] Mode: {cleanup_mode}, Target Batches: {len(target_ids)}")

    if cleanup_mode == "UNLIST":
        # Strategy: "Delete from file upload" (Archive)
        # Keep data active in core system, but hide file from active list
        dataset.status = "ARCHIVED"
        await db.commit()
        return {"status": "success", "message": "File archived. Data remains in History."}

    elif cleanup_mode == "QUARANTINE":
        # Strategy: "Quarantine data for audit"
        # Mark dataset as QUARANTINED
        dataset.status = "QUARANTINED"
        
        if target_ids:
            # Mark all transactions as QUARANTINED (or FLAGGED)
            # This keeps them in system but marks them as suspicious/audit-only
            await db.execute(
                update(CanonicalTransaction)
                .where(CanonicalTransaction.batch_id.in_(target_ids))
                .values(status="QUARANTINED")
            )
        
        await db.commit()
        return {"status": "success", "message": "Data moved to Quarantine for Audit."}

    else:
        # Strategy: "Clean from the system" (WIPE - Default)
        if target_ids:
            # Delete Canonical Transactions
            await db.execute(
                delete(CanonicalTransaction).where(CanonicalTransaction.batch_id.in_(target_ids))
            )
            # Delete Ingestion Batches
            await db.execute(
                delete(IngestionBatch).where(IngestionBatch.batch_id.in_(target_ids))
            )

        # Delete the Dataset Manifest
        await db.delete(dataset)
        await db.commit()
        return {"status": "success", "message": "System Deep Clean Complete."}

@router.put("/datasets/{dataset_id}")
async def update_dataset(
    dataset_id: str,
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from sqlalchemy.orm.attributes import flag_modified
    result = await db.execute(
        select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
    )
    dataset = result.scalars().first()
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")
    
    if "files" in payload:
        dataset.file_manifest = payload["files"]
    if "name" in payload:
        dataset.name = payload["name"]
    if "status" in payload:
        dataset.status = payload["status"]
    
    # Support for Bulk Column Mappings (per file ID)
    if "column_mappings" in payload:
        mappings = payload["column_mappings"]
        print(f"DEBUG: [UpdateDataset] Received {len(mappings)} mappings for keys: {list(mappings.keys())}")
        new_manifest = []
        for file_entry in dataset.file_manifest:
            file_id = file_entry.get("id")
            if file_id in mappings:
                file_entry["column_mapping"] = mappings[file_id]
                print(f"DEBUG: [UpdateDataset] ✅ Applied mapping for file_id: {file_id}")
            else:
                print(f"DEBUG: [UpdateDataset] ⚠️ No mapping found for file_id: {file_id}")
            new_manifest.append(file_entry)
        dataset.file_manifest = new_manifest

    # Support for Cleaning Rules (per file ID)
    if "cleaning_rules" in payload:
        rules_map = payload["cleaning_rules"]
        # If manifest was already rebuilt above, use it. Otherwise use current.
        # Note: manifest assignment above replaces the object, so we must be careful not to operate on stale copy if we just replaced it.
        # But 'dataset.file_manifest' is updated on line 169. So subsequent reads *should* generally see it, 
        # but SQLAlchemy JSON mutation tracking can be tricky. 
        # Safest is to do one pass or chaining.
        
        current_manifest = dataset.file_manifest # Re-read
        new_manifest = []
        for file_entry in current_manifest:
            file_id = file_entry.get("id")
            if file_id in rules_map:
                file_entry["cleaning_rules"] = rules_map[file_id]
            new_manifest.append(file_entry)
        dataset.file_manifest = new_manifest

    # Fallback for single mapping update
    if "column_mapping" in payload and dataset.file_manifest:
        new_manifest = []
        for file_entry in dataset.file_manifest:
            file_entry["column_mapping"] = payload["column_mapping"]
            new_manifest.append(file_entry)
    if "automation_config" in payload:
        dataset.automation_config = payload["automation_config"]

    # Explicitly flag manifest as modified for SQLAlchemy to detect nested changes
    flag_modified(dataset, "file_manifest")
    
    await db.commit()
    await db.refresh(dataset)
    return dataset

@router.post("/datasets/{dataset_id}/ingest")
async def process_dataset_ingestion(
    dataset_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Trigger the actual data processing for all files in this dataset group.
    """
    print(f"📥 [Ingestion API] Received ingestion request for dataset: {dataset_id}")
    result = await db.execute(
        select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
    )
    dataset = result.scalars().first()
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")

    if dataset.status == "Ingested":
         return {"message": "Dataset already ingested", "result": "PREVIOUSLY_DONE"}

    dataset.status = "Processing"
    await db.commit()

    # Trigger Ingestion via Celery Task
    from workflows.ingestion_tasks import process_dataset_task
    task = process_dataset_task.delay(user.tenant_id, dataset_id)
    print(f"✅ [Ingestion API] Task dispatched: {task.id}")

    return {
        "status": "ACCEPTED",
        "task_id": task.id,
        "message": "Ingestion started in background",
        "dataset_name": dataset.name
    }

@router.post("/datasets/{dataset_id}/files")
async def upload_dataset_file(
    dataset_id: str,
    file: UploadFile = File(...),
    role_category: str = Form(None),
    role_type: str = Form(None),
    role_subtype: str = Form(None),
    sheet_name: str = Form(None),
    skip_rows: int = Form(0),
    source_type: str = Form(None),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Uploads user file via DatasetService.
    """
    try:
        # Higher limit for deep reconciliation testing (1GB)
        MAX_FILE_SIZE = 1024 * 1024 * 1024
        
        # Check Content-Length Header first (fast fail)
        if file.size and file.size > MAX_FILE_SIZE:
             raise HTTPException(status_code=413, detail="File too large (Max 1GB)")

        # Verify logical seek (if spooling happened)
        file.file.seek(0, 2)
        size = file.file.tell()
        file.file.seek(0)
        
        if size > MAX_FILE_SIZE:
             raise HTTPException(status_code=413, detail="File too large (Max 1GB)")
             
        metadata = {
            "role_category": role_category,
            "role_type": role_type,
            "role_subtype": role_subtype,
            "sheet_name": sheet_name,
            "skip_rows": skip_rows,
            "source_type": source_type
        }
        
        new_entries = await DatasetService.handle_file_upload(
            db=db,
            user=user,
            dataset_id=dataset_id,
            file=file,
            metadata=metadata
        )
        
        # --- Automated Ingestion Trigger ---
        # Fetch latest dataset state to check config
        stmt = select(Dataset).where(Dataset.dataset_id == dataset_id)
        result = await db.execute(stmt)
        dataset = result.scalars().first()
        
        if dataset and dataset.automation_config:
            config = dataset.automation_config
            if config.get("isEnabled") and config.get("triggerType") == "event":
                print(f"⚡ [Automation] Event Trigger: Automated ingestion starting for {dataset_id}")
                # Update status and trigger Celery
                dataset.status = "Processing"
                await db.commit()
                
                from workflows.ingestion_tasks import process_dataset_task
                process_dataset_task.delay(user.tenant_id, dataset_id)
        
        return {"status": "success", "files": new_entries}
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Upload failed: {str(e)}")

@router.get("/ingest/analyze/{analysis_id}/search")
async def search_analysis_session(
    analysis_id: str,
    query: str = "",
    limit: int = 50,
    offset: int = 0,
    dataset_id: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Preview file content via DatasetService.
    """
    try:
        data = await DatasetService.get_file_preview(
            db=db,
            user=user,
            file_id=analysis_id,
            dataset_id=dataset_id,
            query=query,
            limit=limit,
            offset=offset
        )
        
        if not data:
            raise HTTPException(status_code=404, detail="File session found")
            
        return data

    except HTTPException:
        raise
    except Exception as e:
        # Production logger usage recommended here
        if "File session found" in str(e): # re-raise 404
             raise HTTPException(status_code=404, detail="File session found")
        raise HTTPException(status_code=500, detail="Preview failed")
