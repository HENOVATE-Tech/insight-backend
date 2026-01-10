
from workflows.celery_app import celery_app
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.adapter import IngestionAdapter
from domains.ingestion_api.models import CanonicalTransaction
from domains.ingestion_file.models import IngestionBatch, Dataset # Added IngestionBatch
from domains.governance.models import TenantConfig, UserAccount
from domains.intelligence.models import QuarantinedRecord
from domains.reconciliation.models import BankStatement
from domains.intelligence.models import AiModel
from domains.ingestion_file.gatekeeper import IngestionGatekeeper
from uuid import uuid4
import asyncio
import os
import shutil
import pandas as pd
from datetime import datetime
import hashlib
from sqlalchemy import select
from domains.ingestion_file.models import Dataset

def calculate_file_hash(file_path):
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(8192):
            h.update(chunk)
    return h.hexdigest()

@celery_app.task(bind=True, max_retries=3, name='workflows.ingestion_tasks.process_batch_task')
def process_batch_task(self, tenant_id, source_id, mapping, transformations, payload, batch_id=None):
    """
    Process a batch of transactions asynchronously.
    """
    async def process():
        async with AsyncSessionLocal() as db:
            try:
                adapter = IngestionAdapter(mapping, transformations)
                valid_txns = []
                
                for record in payload:
                    normalized = adapter.normalize(record, tenant_id, source_id, "PUSH")
                    if normalized:
                        is_allowed, reason = IngestionGatekeeper.should_allow(normalized)
                        if not is_allowed:
                            print(f"[Gatekeeper] Record Blocked: {reason}")
                            continue

                        db_txn = CanonicalTransaction(
                            trace_id=str(uuid4()),
                            tenant_id=normalized.tenant_id,
                            source_id=source_id,
                            external_ref_id=normalized.external_ref_id,
                            amount_major=normalized.amount_major,
                            currency=normalized.currency,
                            flow_direction=normalized.flow_direction,
                            quality_score=normalized.quality_score,
                            transaction_timestamp=normalized.timestamp,
                            sender_id=normalized.sender_id,
                            receiver_id=normalized.receiver_id,
                            raw_payload=normalized.raw_payload,
                            batch_id=batch_id # Link to Versioned Batch
                        )
                        valid_txns.append(db_txn)
                
                if valid_txns:
                    db.add_all(valid_txns)
                    await db.commit()
                    
                    # Trigger Intelligent Processing
                    try:
                        from domains.ingestion_api.services import StreamProcessor
                        processor = StreamProcessor()
                        # pipeline_config will be resolved inside process_records or we can pass it if we had it
                        # Since process_batch_task doesn't have it, process_records will load it from DB
                        await processor.process_stream(valid_txns, tenant_id=tenant_id)
                    except Exception as e:
                        print(f"[Brain] Trigger Failed: {e}")
                        
                    return {"status": "success", "processed": len(valid_txns)}
                else:
                    return {"status": "no_valid_data", "processed": 0}
                    
            except Exception as e:
                print(f"[Error] Celery Worker Error: {e}")
                await db.rollback()
                raise self.retry(exc=e, countdown=5)
    
    return asyncio.run(process())

@celery_app.task(bind=True, max_retries=3, name='workflows.ingestion_tasks.process_upload_task')
def process_upload_task(self, tenant_id, source_id, file_path, filename, mapping, transformations, user_id=None):
    """
    Process a file upload asynchronously.
    """
    print(f"[Box] [Celery] Received upload task for {filename} at {file_path}")

    def parse_file_sync(path, fname):
        records = []
        try:
            if not os.path.exists(path):
                print(f"[Error] [Celery] File not found: {path}")
                return []

            if fname.lower().endswith('.csv'):
                try:
                    df = pd.read_csv(path)
                    records = df.where(pd.notnull(df), None).to_dict(orient='records')
                except Exception as e:
                    print(f"[Error] [Celery] CSV Parse Error: {e}")
            else:
                try:
                    excel_file = pd.ExcelFile(path)
                    for sheet_name in excel_file.sheet_names:
                        df = pd.read_excel(excel_file, sheet_name=sheet_name)
                        df = df.where(pd.notnull(df), None)
                        records.extend(df.to_dict(orient='records'))
                except Exception as e:
                    print(f"[Error] [Celery] Excel Parse Error: {e}")
        except Exception as e:
            print(f"[Error] [Celery] General File Error: {e}")
            
        return records

    async def ingest():
        try:
            # 0. Idempotency Check (Hash-based)
            file_hash = calculate_file_hash(file_path)
            
            async with AsyncSessionLocal() as session:
                # Check if this hash exists in any Dataset manifest for this tenant
                # Query last 50 datasets to check for duplicate ingestion
                stmt = select(Dataset).where(Dataset.tenant_id == tenant_id).order_by(Dataset.created_at.desc()).limit(50)
                result = await session.execute(stmt)
                recent_datasets = result.scalars().all()
                
                for ds in recent_datasets:
                    if ds.file_manifest:
                         for f in ds.file_manifest:
                             if f.get('content_hash') == file_hash:
                                 print(f"[Idempotency] Duplicate file detected! Hash: {file_hash} in Dataset {ds.dataset_id}")
                                 return {"status": "duplicate", "reason": f"File already ingested in dataset {ds.name}"}

                print(f"[Box] New File Hash: {file_hash}")
                
                # 1. Create IngestionBatch (Version Control)
                batch_id = str(uuid4())
                new_batch = IngestionBatch(
                    batch_id=batch_id,
                    tenant_id=tenant_id,
                    state="PROCESSING", 
                    is_active=True,
                    version=1,
                    total_chunks=1 
                )
                session.add(new_batch)
                await session.commit() # Commit to generate ID / persistence

            raw_records = await asyncio.get_event_loop().run_in_executor(None, parse_file_sync, file_path, filename)
            
            if not raw_records:
                return {"status": "empty", "processed": 0}

            valid_txns = []
            quarantined_txns = []
            adapter = IngestionAdapter(mapping, transformations)

            for row in raw_records:
                try:
                    norm = adapter.normalize(row, tenant_id, source_id)
                    if norm:
                        is_allowed, reason = IngestionGatekeeper.should_allow(norm)
                        if not is_allowed:
                            q_rec = QuarantinedRecord(
                                tenant_id=tenant_id,
                                source_id=source_id,
                                filename=filename,
                                raw_payload=row,
                                failure_reason=f"Gatekeeper Rejected: {reason}",
                                status="OPEN"
                            )
                            quarantined_txns.append(q_rec)
                            continue

                        db_txn = CanonicalTransaction(
                            trace_id=str(uuid4()),
                            tenant_id=norm.tenant_id,
                            source_id=source_id,
                            external_ref_id=norm.external_ref_id,
                            amount_major=norm.amount_major,
                            currency=norm.currency,
                            flow_direction=norm.flow_direction,
                            quality_score=norm.quality_score,
                            transaction_timestamp=norm.timestamp,
                            sender_id=norm.sender_id,
                            receiver_id=norm.receiver_id,
                            description=norm.description,
                            category=norm.category,
                            channel=norm.channel,
                            status=norm.status,
                            # ... other fields mapped
                            raw_payload=norm.raw_payload,
                            batch_id=batch_id, # Link to the Batch we created
                            ingestion_timestamp=datetime.utcnow()
                        )
                        valid_txns.append(db_txn)
                    else:
                        q_rec = QuarantinedRecord(
                            quarantine_id=str(uuid4()),
                            tenant_id=tenant_id,
                            raw_payload=row,
                            reason="Failed Normalization",
                            created_at=datetime.utcnow()
                        )
                        quarantined_txns.append(q_rec)

                except Exception as e:
                    q_rec = QuarantinedRecord(
                        quarantine_id=str(uuid4()),
                        tenant_id=tenant_id,
                        raw_payload=row,
                        reason=f"System Error: {str(e)}",
                        created_at=datetime.utcnow()
                    )
                    quarantined_txns.append(q_rec)

            # Requirement 3.1: Schema Analytics
            # We record health but we DO NOT abort for manual file uploads unless 0% valid.
            
            total_attempted = len(raw_records)
            valid_count = len(valid_txns)
            
            if total_attempted > 0:
                confidence_score = valid_count / total_attempted
                # Threshold: Only block if 100% of records failed (likely completely wrong mapping)
                if confidence_score == 0.0 and total_attempted > 0:
                    # ABORT INGESTION only if total failure
                    new_batch.state = "FAILED_SCHEMA_CHECK"
                    new_batch.processing_notes = f"Critical Failure: 0% valid records found. Check Schema Mapping."
                    await session.commit()
                    print(f"[Ingest] BLOCKED: Batch {batch_id} failed completely.")
                    return {"status": "blocked", "reason": "schema_completely_invalid"}
                
                # Update notes with discovery info
                new_batch.processing_notes = f"Processed with {confidence_score*100:.1f}% confidence. {len(quarantined_txns)} records sent to quarantine."
            
            # If Safe, Proceed to Commit
            if valid_txns:
                session.add_all(valid_txns)
            
            if quarantined_txns:
                session.add_all(quarantined_txns)

            new_batch.state = "COMPLETED"
            new_batch.total_records = len(valid_txns)
            await session.commit()
            
            print(f"[Ingest] Batch {batch_id} Committed. {len(valid_txns)} Valid, {len(quarantined_txns)} Quarantined.")

        except Exception as e:
            print(f"[Ingest] CRITICAL BATCH FAILURE: {e}")
            # If session is active, try to rollback
            # Since we are inside 'async with', it might self-close, but explicit rollback is safer if committed partially
             # In this architecture, it's better to log error and let task retry or fail.
            raise e


            if valid_txns: 
                try:
                    from domains.ingestion_api.services import StreamProcessor
                    processor = StreamProcessor()
                    await processor.process_stream(valid_txns)
                except Exception as e:
                    print(f"[Error] [Brain] Error: {e}")

            return {"status": "success", "processed": len(valid_txns), "quarantined": len(quarantined_txns)}

        except Exception as e:
            print(f"[Error] [Celery] Fatal Error: {e}")
            raise e
        finally:
            archive_dir = os.path.join("archive", "raw_ingest")
            os.makedirs(archive_dir, exist_ok=True)
            timestamp = datetime.utcnow().strftime('%Y%m%d%H%M%S')
            archive_path = os.path.join(archive_dir, f"{timestamp}_{filename}")
            if os.path.exists(file_path):
                try:
                    shutil.move(file_path, archive_path)
                except Exception:
                    pass
            
    return asyncio.run(ingest())

@celery_app.task(name='workflows.ingestion_tasks.process_dataset_task')
def process_dataset_task(tenant_id, dataset_id):
    """
    Background task to ingest an entire dataset.
    """
    async def process():
        from domains.ingestion_file.services import FileUploadIngestionService
        from domains.ingestion_file.models import Dataset
        from infrastructure.database.session import AsyncSessionLocal, engine
        from sqlalchemy import select
        
        try:
            async with AsyncSessionLocal() as db:
                # IMMEDIATE FEEDBACK: Let the system know the worker has started
                print(f"[Celery] DEBUG: Task received for dataset {dataset_id} (Tenant: {tenant_id})")
                
                result = await db.execute(
                    select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == tenant_id)
                )
                dataset = result.scalars().first()
                if not dataset:
                    print(f"[Celery] ERROR: Dataset {dataset_id} not found for tenant {tenant_id}")
                    # We can't update notes if dataset isn't found, but we can try to find it by ID only for logging
                    return {"status": "error", "message": "Dataset not found"}
                
                print(f"[Celery] Starting background ingestion for dataset {dataset_id}")
                dataset.status = "Processing"
                dataset.processing_notes = "Worker active: Initializing ingestion pipeline..."
                await db.commit()
                
                # Execute Ingestion via Unified Service
                try:
                    print(f"[Celery] Calling ingest_dataset for {dataset_id}")
                    ingest_result = await FileUploadIngestionService.ingest_dataset(
                        db=db,
                        tenant_id=tenant_id,
                        dataset_id=dataset_id,
                        file_manifest=dataset.file_manifest
                    )
                    print(f"[Celery] ingest_dataset finished for {dataset_id}. Result: {ingest_result}")
                    
                    # Update status based on metrics
                    valid = ingest_result.get("total_valid", 0)
                    quarantined = ingest_result.get("total_quarantined", 0)
                    
                    if valid == 0 and quarantined > 0:
                        dataset.status = "Failed"
                        dataset.processing_notes = f"Bad Schema Mapping: All {quarantined} records failed validation. Check column names/formats."
                    elif valid == 0 and quarantined == 0:
                        dataset.status = "Failed"
                        dataset.processing_notes = "No data records found in file. Check sheet name and skip rows."
                    else:
                        dataset.status = "Ingested"
                        dataset.processing_notes = f"Successfully ingested {valid} records ({quarantined} quarantined)."
                        
                    await db.commit()
                    print(f"[Celery] Background ingestion COMPLETE for dataset {dataset_id}")
                    return {"status": "success", "metrics": ingest_result}
                except Exception as e:
                    dataset.status = "Failed"
                    dataset.processing_notes = f"Ingestion Error: {str(e)}"
                    await db.commit()
                    raise e
        finally:
            # Fix for Windows/Celery: Close connections bound to this loop
            await engine.dispose()

    try:
        return asyncio.run(process())
    except Exception as e:
        print(f"[Celery] Fatal Error in process_dataset_task: {e}")
        raise process_dataset_task.retry(exc=e, countdown=10)
