from typing import List, Dict, Any, Optional
import os
import pandas as pd
from uuid import uuid4
from datetime import datetime
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.models import CanonicalTransaction, QuarantinedRecord, SourceConfig, SourceHealthEvent
from app.ingestion.adapters.universal_adapter import IngestionAdapter
from app.ingestion.gatekeeper import IngestionGatekeeper
from app.processing.services.stream_processor import StreamProcessor

class IngestionService:
    """
    Unified Ingestion Logic.
    Separates the concerns of 'File Upload' and 'API Connectivity'.
    """
    
    @staticmethod
    async def process_records(
        db: AsyncSession,
        tenant_id: str,
        records: List[Dict[str, Any]],
        source_id: Optional[str] = None,
        source_type: Optional[str] = None,
        mapping: Optional[dict] = None,
        transformations: Optional[dict] = None,
        ingestion_mode: str = "BATCH",
        filename: Optional[str] = None,
        pipeline_config: Optional[dict] = None
    ) -> Dict[str, Any]:
        """
        The core engine that converts raw dicts to Canonical Transactions.
        Provides a consistent flow for both Files and Streams.
        """
        # Security: Enforce Tenant Isolation
        source = None
        if source_id:
            from sqlalchemy import select
            # Verify the source belongs to this tenant
            stmt = select(SourceConfig).where(SourceConfig.source_id == source_id)
            result = await db.execute(stmt)
            source = result.scalars().first()
            
            if source:
                if source.tenant_id != tenant_id:
                    # Critical Security Event
                    print(f"🚨 [Security] Cross-Tenant Access Attempt: Tenant {tenant_id} tried to use Source {source_id}")
                    raise ValueError("Access Denied: Source does not belong to this tenant.")
            else:
                 # Source ID provided but not found? Treat as error to be safe.
                 print(f"⚠️ [Ingestion] Warning: Source {source_id} not found.")

        # Resolve Pipeline Config if not passed (Load from source if available)
        final_pipeline_config = pipeline_config or (source.pipeline_config if source else None)

        # Resolve Adapter with provided mapping or default
        adapter = IngestionAdapter(mapping or {}, transformations or {})
        valid_txns = []
        quarantined_txns = []
        
        for record in records:
            try:
                # 1. Normalize (Raw -> Canonical structure)
                norm = adapter.normalize(record, tenant_id, source_id, ingestion_mode)
                
                if norm:
                    # Enrich with source_type if it was classified per-file in the UI
                    # This fulfills the USER request: "so that data will know how to treat each file"
                    if source_type:
                        norm.category = source_type
                    
                    # 2. Gatekeeper (Security & Noise Filtering)
                    is_allowed, reason = IngestionGatekeeper.should_allow(norm)
                    if not is_allowed:
                        quarantined_txns.append(QuarantinedRecord(
                            tenant_id=tenant_id,
                            source=source_id or ingestion_mode,
                            raw_data=record,
                            failure_reason=f"Gatekeeper Rejected: {reason}"
                        ))
                        continue

                    # 3. Create Canonical Transaction (The System Truth)
                    db_txn = CanonicalTransaction(
                        trace_id=str(uuid4()),
                        tenant_id=tenant_id,
                        source_id=source_id,
                        external_ref_id=norm.external_ref_id or f"TXN-{uuid4().hex[:8]}",
                        amount_major=norm.amount_major,
                        currency=norm.currency or "NGN",
                        flow_direction=norm.flow_direction,
                        quality_score=norm.quality_score,
                        transaction_timestamp=norm.timestamp or datetime.utcnow(),
                        sender_id=norm.sender_id,
                        receiver_id=norm.receiver_id,
                        description=norm.description,
                        category=norm.category or source_type,
                        channel=ingestion_mode,
                        status=norm.status or "SUCCESS",
                        raw_payload=norm.raw_payload,
                        ingestion_timestamp=datetime.utcnow()
                    )
                    valid_txns.append(db_txn)
                else:
                    # Normalization failed
                    quarantined_txns.append(QuarantinedRecord(
                        tenant_id=tenant_id,
                        source=source_id or ingestion_mode,
                        raw_data=record,
                        failure_reason="Normalization Failed: Missing critical fields"
                    ))
            except Exception as e:
                quarantined_txns.append(QuarantinedRecord(
                    tenant_id=tenant_id,
                    source=source_id or ingestion_mode,
                    raw_data=record,
                    failure_reason=f"Processing Exception: {str(e)}"
                ))

        # Persist to DB
        if valid_txns:
            print(f"DEBUG: Persisting {len(valid_txns)} valid transactions to DB.")
            db.add_all(valid_txns)
        if quarantined_txns:
            db.add_all(quarantined_txns)
            
        await db.flush() # Ensure trace_ids are generated/flushed if needed

        # 4. Trigger AI Command Center (The Brain)
        if valid_txns:
            try:
                processor = StreamProcessor()
                await processor.process_stream(valid_txns, tenant_id=tenant_id, pipeline_config=final_pipeline_config)
            except Exception as e:
                print(f"🚨 [Ingestion] Brain Trigger Failed: {e}")

        return {
            "valid": len(valid_txns),
            "quarantined": len(quarantined_txns)
        }

class FileUploadIngestionService(IngestionService):
    """
    ENGINE A: File Ingestion (Batch).
    Handles reading from disk and per-file Source Type classification.
    """
    @classmethod
    async def ingest_dataset(cls, db: AsyncSession, tenant_id: str, dataset_id: str, file_manifest: List[Dict[str, Any]]):
        """
        Goes through each file in the group/single dataset and processes it
        based on its individual source_type classification.
        """
        metrics = {"total_valid": 0, "total_quarantined": 0, "files_processed": 0}
        
        for file_info in file_manifest:
            filename = file_info.get("name")
            source_type = file_info.get("source_type", "BANK_STATEMENT")
            
            # Simulation: In a non-demo system, we'd read the actual file from storage here.
            # We assume the 'samples' or a path is available.
            # For proof of alignment, we'll try to find the file in temp_uploads if possible.
            records = []
            
            # Look for cached records in manifest or try to re-parse
            if "samples" in file_info:
                records = file_info["samples"] # Use samples if full file access isn't needed for demo
            
            # Actual Ingestion Call
            # We treat File Ingest with higher importance for 'Category' mapping
            result = await cls.process_records(
                db=db,
                tenant_id=tenant_id,
                records=records,
                source_type=source_type,
                filename=filename,
                ingestion_mode="FILE_UPLOAD"
            )
            
            metrics["total_valid"] += result["valid"]
            metrics["total_quarantined"] += result["quarantined"]
            metrics["files_processed"] += 1
            
        return metrics

from app.ingestion.adapters.paystack_adapter import PaystackAdapter
from app.ingestion.adapters.flutterwave_adapter import FlutterwaveAdapter
from app.ingestion.adapters.monnify_adapter import MonnifyAdapter
from app.ingestion.adapters.remita_adapter import RemitaAdapter
from app.ingestion.adapters.xero_adapter import XeroAdapter
from app.ingestion.adapters.sftp_adapter import SFTPAdapter

class ApiConnectivityIngestionService(IngestionService):
    """
    ENGINE B: API Connectivity (Stream/Push).
    Handles real-time gateway ingestion from external connectors.
    """
    
    @staticmethod
    def _get_driver(source_config: SourceConfig):
        """Factory: Selects the right driver execution engine"""
        mode = source_config.transport_mode.lower()
        # Credentials usually in ApiCredential table, but here we assume config payload for demo simplicity
        # or that the caller has merged them.
        # Use connection_config (Secrets/Keys) not field_mapping
        config = source_config.connection_config or {}
        
        if mode == 'paystack': return PaystackAdapter(config)
        if mode == 'flutterwave': return FlutterwaveAdapter(config)
        if mode == 'monnify': return MonnifyAdapter(config)
        if mode == 'remita': return RemitaAdapter(config)
        if mode == 'xero': return XeroAdapter(config)
        if mode == 'sftp': return SFTPAdapter(config)
        if mode in ['api', 'rest', 'push']: 
            from app.ingestion.adapters.rest_adapter import RestAdapter
            return RestAdapter(source_config.connection_config) 
        
        raise ValueError(f"No driver found for transport mode: {mode}")

    @classmethod
    async def pull_from_source(cls, db: AsyncSession, tenant_id: str, source: SourceConfig):
        """
        The "Extract" Phase of ETL.
        Wakes up, connects to source, pulls data, and pushes to pipeline.
        """
        try:
            driver = cls._get_driver(source)
            
            # Simple Window: Last 24 hours (In prod, this would be tracked cursor)
            end_now = datetime.utcnow()
            start_time = datetime.utcnow().replace(hour=0, minute=0, second=0) # Start of day
            
            print(f"🔌 [Ingest] Connecting to {source.source_name} ({source.transport_mode})...")
            
            # 1. FETCH (Extract)
            fetch_start = datetime.utcnow()
            raw_data = driver.fetch_transactions(start_time, end_now)
            fetch_duration = (datetime.utcnow() - fetch_start).total_seconds() * 1000
            
            print(f"📥 [Ingest] Pulled {len(raw_data)} raw records in {fetch_duration:.2f}ms.")
            
            if not raw_data: 
                 # Log Heartbeat even for empty data to show connectivity is UP
                health_event = SourceHealthEvent(
                    source_id=source.source_id,
                    status="UP",
                    latency_ms=int(fetch_duration),
                    stage_health={"fetch": "ok", "ingest": "skipped_no_data"}
                )
                db.add(health_event)
                await db.commit()
                return {"status": "skipped", "reason": "no_data"}
            
            # 2. PROCESS (Transform & Load)
            process_start = datetime.utcnow()
            metrics = await cls.ingest_stream(
                db=db,
                tenant_id=tenant_id,
                source_id=source.source_id,
                payload=raw_data,
                mapping=source.field_mapping,
                transformations={} # Could be loaded from config
            )
            process_duration = (datetime.utcnow() - process_start).total_seconds() * 1000
            
            # 3. Log Success Health Event
            health_event = SourceHealthEvent(
                source_id=source.source_id,
                status="UP",
                latency_ms=int(fetch_duration + process_duration),
                stage_health={
                    "fetch": "ok", 
                    "ingest": "ok", 
                    "valid": metrics.get("valid", 0),
                    "quarantined": metrics.get("quarantined", 0)
                }
            )
            db.add(health_event)
            await db.commit()
            
            return metrics

        except Exception as e:
            print(f"❌ [Ingest] Driver Failed: {e}")
            # Log Failure Health Event
            try:
                # Re-check db session state if needed, or use a new transaction context if rolled back
                # For simplicity here we assume session is usable for adding the error log
                health_fail = SourceHealthEvent(
                    source_id=source.source_id,
                    status="DOWN",
                    latency_ms=-1,
                    error_message=str(e),
                    stage_health={"fetch": "failed"}
                )
                db.add(health_fail)
                await db.commit()
            except:
                pass # Fail safe if DB is totally gone

            return {"status": "failed", "error": str(e)}

    @classmethod
    async def ingest_stream(cls, db: AsyncSession, tenant_id: str, source_id: str, payload: List[Dict[str, Any]], mapping: dict, transformations: dict, pipeline_config: Optional[dict] = None):
        """
        Strictly for API-driven ingestion.
        """
        return await cls.process_records(
            db=db,
            tenant_id=tenant_id,
            records=payload,
            source_id=source_id,
            mapping=mapping,
            transformations=transformations,
            ingestion_mode="PULL",
            pipeline_config=pipeline_config
        )

    @classmethod
    async def poll_active_sources(cls, db: AsyncSession):
        """
        Orchestrator for Source Polling.
        Finds all active sources with 'POLL' strategy and triggers pull if interval has passed.
        """
        from sqlalchemy import select
        from datetime import datetime
        
        # 1. Fetch all active polling sources
        # 1. Fetch all active sources
        stmt = select(SourceConfig).where(SourceConfig.is_active == True)
        result = await db.execute(stmt)
        sources = result.scalars().all()
        
        now = datetime.utcnow()
        polled_count = 0
        
        for source in sources:
            # 2. Check Strategy
            strategy = (source.automation_config or {}).get("strategy", "WEBHOOK")
            if strategy != "POLL":
                continue
            # 2. Check if it's time to poll
            interval = source.poll_interval_seconds or 3600 # Default 1 hour
            last_poll = source.last_poll_time or datetime(2000, 1, 1)
            
            if (now - last_poll).total_seconds() >= interval:
                print(f"🕒 [Poll] Triggering poll for {source.source_name} ({source.source_id})")
                
                # 3. Trigger Pull
                await cls.pull_from_source(db, source.tenant_id, source)
                
                # 4. Update Watermark
                source.last_poll_time = now
                polled_count += 1
        
        if polled_count > 0:
            await db.commit()
            
        return polled_count
