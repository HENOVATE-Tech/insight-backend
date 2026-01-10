
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text, UniqueConstraint
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

class Dataset(Base):
    """Legacy Dataset Model (kept for compatibility, maps to logical 'Source')"""
    __tablename__ = "datasets"
    dataset_id = Column(String, primary_key=True, default=lambda: str(uuid4()))

    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    user_id = Column(String, ForeignKey("users.user_id"), nullable=True)
    tag_id = Column(String, index=True)
    name = Column(String)
    type = Column(String, default='SINGLE')
    source_type = Column(String)
    file_manifest = Column(JSON, default=[])
    status = Column(String, default='Pending')
    automation_config = Column(JSON, default={
        "isEnabled": False,
        "triggerType": "manual",
        "schedule": {"frequency": "daily", "time": "00:00"},
        "actions": {"clean": True, "map": True, "ingest": True, "reconcile": False}
    })
    processing_notes = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class IngestionBatch(Base):
    """
    Control Plane for Bulk Ingestion
    Orchestrates massive files split into chunks.
    """
    __tablename__ = "ingestion_batches"
    batch_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    dataset_id = Column(String, ForeignKey("datasets.dataset_id"), nullable=True)
    
    # Status
    state = Column(String, default="INITIALIZING") # UPLOADING, SPLITTING, PROCESSING, COMPLETED, FAILED
    total_chunks = Column(Integer, default=0)
    processed_chunks = Column(Integer, default=0)
    failed_chunks = Column(Integer, default=0)
    
    # Versioning & Replay (Risk 3 Mitigation)
    is_active = Column(Boolean, default=True, index=True)
    version = Column(Integer, default=1)
    parent_batch_id = Column(String, nullable=True) # If this is a re-run of an old batch
    
    # Metrics
    total_rows = Column(Integer, default=0)
    total_size_bytes = Column(Integer, default=0)
    ingestion_rate_tps = Column(Float, default=0.0)
    
    # Error Handling
    error_summary = Column(JSON, default={})
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)

class IngestionChunk(Base):
    """
    Unit of Scale. 
    Millions of rows -> Thousands of Chunks.
    """
    __tablename__ = "ingestion_chunks"
    chunk_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    batch_id = Column(String, ForeignKey("ingestion_batches.batch_id"), index=True)
    tenant_id = Column(String, index=True) # Denormalized for partition pruning if needed
    
    # Location
    file_path = Column(String, nullable=False) # Object Store path to chunk
    start_row = Column(Integer)
    end_row = Column(Integer)
    
    # State
    status = Column(String, default="PENDING") # PROCESSING, CLEANED, VALIDATED, FAILED
    retry_count = Column(Integer, default=0)
    worker_node = Column(String, nullable=True) # Which worker took this
    
    processed_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

# Note: RawStage and CleanStage tables are usually dynamically created 
# or implemented as partitioned tables (raw_stage_{tenant}_{date})
# We define the Metadata for them here.

class StageMetadata(Base):
    """Tracks the physical tables used for staging"""
    __tablename__ = "stage_table_metadata"
    table_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, index=True)
    batch_id = Column(String, ForeignKey("ingestion_batches.batch_id"))
    
    table_name = Column(String, nullable=False) # e.g. raw_stage_t1_b123
    stage_type = Column(String) # RAW, CLEAN
    row_count = Column(Integer)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    dropped_at = Column(DateTime, nullable=True)
