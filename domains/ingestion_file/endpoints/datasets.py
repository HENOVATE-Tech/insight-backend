from fastapi import APIRouter, Depends, HTTPException, Body, UploadFile, File, Form
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.core.database import get_db
from app.core.models import Dataset, UserAccount
from app.core.dependencies import get_current_user
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.services import FileUploadIngestionService
import os
import shutil

router = APIRouter()

@router.post("/datasets/{dataset_id}/files")
async def upload_dataset_file(
    dataset_id: str,
    file: UploadFile = File(...),
    role_category: str = Form(None),
    role_type: str = Form(None),
    role_subtype: str = Form(None),
    sheet_name: str = Form(None),
    skip_rows: int = Form(0),
    source_type: str = Form("transaction"),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Uploads a file to a specific dataset container.
    Updates the manifest.
    """
    try:
        # 1. Fetch Dataset
        result = await db.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
        )
        dataset = result.scalars().first()
        if not dataset:
            raise HTTPException(status_code=404, detail="Dataset not found")

        # 2. Save File to Disk
        upload_dir = f"uploads/{user.tenant_id}/{dataset_id}"
        os.makedirs(upload_dir, exist_ok=True)
        
        file_path = os.path.join(upload_dir, file.filename)
        
        with open(file_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)

        # 3. Extract Metadata (Rows, Cols, Headers)
        row_count = 0
        column_count = 0
        columns = []
        preview_data = []

        try:
            import pandas as pd
            
            ext = os.path.splitext(file.filename)[1].lower()
            df = None
            
            if ext in ['.csv', '.txt']:
                # Read CSV
                df = pd.read_csv(file_path, nrows=1000) # Read sample for speed if large, or full? 
                # To get full row count efficiently for large files, we might need full read or line count
                # For now, let's read distinct headers and a preview.
                # To get accurate row count we should probably just read it.
                df_full = pd.read_csv(file_path)
                df = df_full
                
            elif ext in ['.xlsx', '.xls']:
                # Read Excel
                # If sheet_name provided, use it, else usage first
                target_sheet = sheet_name if sheet_name else 0 
                df = pd.read_excel(file_path, sheet_name=target_sheet)

            if df is not None:
                row_count = len(df)
                column_count = len(df.columns)
                columns = list(df.columns)
                # Convert a few rows to dict for preview if needed later
                # preview_data = df.head(5).to_dict(orient='records')

        except Exception as meta_error:
            print(f"Metadata extraction failed: {meta_error}")
            # Non-fatal, we just continue with 0 counts

        # 4. Update Manifest
        # Create file metadata
        file_meta = {
            "name": file.filename,
            "path": file_path,
            "size": os.path.getsize(file_path),
            "role_category": role_category,
            "role_type": role_type,
            "role_subtype": role_subtype,
            "sheet_name": sheet_name,
            "skip_rows": skip_rows,
            "source_type": source_type,
            "uploaded_at": datetime.utcnow().isoformat(),
            "row_count": row_count,
            "column_count": column_count,
            "columns": columns
        }

        # Clone current manifest to trigger SQLAlchemy mutation tracking if needed, or simply append
        current_manifest = list(dataset.file_manifest) if dataset.file_manifest else []
        current_manifest.append(file_meta)
        
        dataset.file_manifest = current_manifest
        dataset.status = "Uploading"
        
        await db.commit()
        await db.refresh(dataset)

        return {"status": "success", "file": file_meta}
    except Exception as e:
        import traceback
        error_msg = traceback.format_exc()
        try:
            log_path = r"C:\Users\Adeleke Henry\Documents\Henovate Insight Project\backend-core\backend_error_log.txt"
            with open(log_path, "a") as f:
                f.write(f"\n--- UPLOAD ERROR {datetime.utcnow()} ---\n{error_msg}\n")
        except:
            pass
        raise HTTPException(status_code=500, detail=f"Upload processing failed: {str(e)}")


@router.post("/datasets")
async def create_dataset(
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Strictly follows the Dataset Grouping flow.
    Saves a dataset entity which can be a single file or a group.
    """
    try:
        new_dataset = Dataset(
            dataset_id=payload.get("id") or f"DS-{int(datetime.utcnow().timestamp())}",
            tenant_id=user.tenant_id,
            user_id=user.user_id,
            name=payload.get("name"),
            tag_id=payload.get("tag_id"),
            type=payload.get("type", "SINGLE"),
            source_type=payload.get("source_type"),
            status=payload.get("status", "Pending"),
            file_manifest=payload.get("files", []),
            created_at=datetime.utcnow()
        )
        db.add(new_dataset)
        await db.commit()
        await db.refresh(new_dataset)
        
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
        try:
            log_path = r"C:\Users\Adeleke Henry\Documents\Henovate Insight Project\backend-core\backend_error_log.txt"
            with open(log_path, "a") as f:
                f.write(f"\n--- ERROR {datetime.utcnow()} ---\n{error_msg}\n")
        except:
            pass
        raise HTTPException(status_code=500, detail=f"Operation failed: {str(e)}")

@router.get("/datasets")
async def list_datasets(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(Dataset).where(
            Dataset.tenant_id == user.tenant_id,
            Dataset.status.in_(['Pending', 'Active', 'Processed', 'Ingested', 'Ready'])
        ).order_by(Dataset.created_at.desc())
    )
    return result.scalars().all()

@router.delete("/datasets/{dataset_id}")
async def delete_dataset(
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
    
    await db.delete(dataset)
    await db.commit()
    return {"status": "success", "message": "Dataset deleted"}

@router.put("/datasets/{dataset_id}")
async def update_dataset(
    dataset_id: str,
    payload: dict = Body(...),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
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
    # if "history" in payload:
    #     dataset.history = payload["history"]
        
    await db.commit()
    return dataset

@router.post("/datasets/{dataset_id}/ingest")
async def process_dataset_ingestion(
    dataset_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Trigger the actual data processing for all files in this dataset group.
    Separates 'Upload' from 'Ingestion Execution'.
    """
    result = await db.execute(
        select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
    )
    dataset = result.scalars().first()
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")

    if dataset.status == "Ingested":
         return {"message": "Dataset already ingested", "result": "PREVIOUSLY_DONE"}

    # Execute Ingestion via Unified Service
    # Note: file_manifest contains the list of files and their source_types
    ingest_result = await FileUploadIngestionService.ingest_dataset(
        db=db,
        tenant_id=user.tenant_id,
        dataset_id=dataset_id,
        file_manifest=dataset.file_manifest
    )

    # Update status
    dataset.status = "Ingested"
    await db.commit()

    return {
        "status": "SUCCESS",
        "dataset_name": dataset.name,
        "metrics": ingest_result
    }
