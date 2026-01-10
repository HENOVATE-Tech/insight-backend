
import asyncio
from typing import List, Dict, Any, Optional
from datetime import datetime
from uuid import uuid4
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from domains.ingestion_api.models import SourceConfig, CanonicalTransaction
from domains.intelligence.models import AnomalyEvent

class DriftDiscoveryService:
    """
    The Detective.
    Analyzes ingestion streams for structural mismatches against registered source configurations.
    """
    
    def __init__(self, db: AsyncSession):
        self.db = db

    async def analyze_source_drift(self, source_id: str, tenant_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        """
        Scans recent transactions for a source and identifies keys that are NOT in the field_mapping.
        """
        # 1. Fetch Source Config
        stmt = select(SourceConfig).where(
            SourceConfig.source_id == source_id,
            SourceConfig.tenant_id == tenant_id
        )
        result = await self.db.execute(stmt)
        source = result.scalars().first()
        
        if not source:
            return []

        mapping = source.field_mapping or {}
        mapped_keys = set(mapping.values()) # The keys we expect in the raw payload

        # 2. Fetch Recent Transactions
        stmt_tx = select(CanonicalTransaction).where(
            CanonicalTransaction.source_id == source_id,
            CanonicalTransaction.tenant_id == tenant_id
        ).order_by(CanonicalTransaction.ingestion_timestamp.desc()).limit(limit)
        
        result_tx = await self.db.execute(stmt_tx)
        transactions = result_tx.scalars().all()
        
        drift_alerts = []
        seen_violations = set()

        for tx in transactions:
            payload = tx.raw_payload or {}
            actual_keys = set(payload.keys())
            
            # Find Unmapped Keys (Drift)
            unmapped = actual_keys - mapped_keys
            # Remove system keys if any
            unmapped = {k for k in unmapped if not k.startswith('_')}
            
            if unmapped:
                for key in unmapped:
                    drift_id = f"{source_id}:{key}"
                    if drift_id in seen_violations:
                        continue
                        
                    # Create a virtual alert
                    drift_alerts.append({
                        "id": str(uuid4()),
                        "source": source.source_name,
                        "source_id": source_id,
                        "field": key,
                        "type": "NEW_FIELD",
                        "severity": "MEDIUM",
                        "timestamp": tx.ingestion_timestamp,
                        "sample_value": str(payload.get(key)),
                        "status": "DETECTED"
                    })
                    seen_violations.add(drift_id)

                    # Optional: Persist as AnomalyEvent
                    # (Prevent duplicate events for the same field/source)
                    # For now, we return them dynamically for the dashboard.
        
        return drift_alerts

    async def get_drift_alerts(self, tenant_id: str) -> List[Dict[str, Any]]:
        """
        Aggregates detected drift alerts from AnomalyEvent (if persisted) 
        and dynamic discovery.
        """
        # For this implementation, we'll fetch sources and scan them.
        # In a high-volume system, this would be a background job.
        stmt = select(SourceConfig).where(SourceConfig.tenant_id == tenant_id)
        result = await self.db.execute(stmt)
        sources = result.scalars().all()
        
        # Parallelize source analysis
        tasks = [self.analyze_source_drift(s.source_id, tenant_id) for s in sources]
        results = await asyncio.gather(*tasks)
        
        all_alerts = []
        for alerts in results:
            all_alerts.extend(alerts)
            
        return all_alerts
