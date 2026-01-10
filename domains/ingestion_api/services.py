
from typing import List, Optional
from datetime import datetime
from uuid import uuid4
from sqlalchemy import select
from infrastructure.database.session import get_db, AsyncSessionLocal
from domains.ingestion_api.models import CanonicalTransaction
from domains.intelligence.models import EntityProfile, AnomalyEvent
from domains.intelligence.batch_risk import BatchRiskEngine
from domains.system.notifications import NotificationService

class StreamProcessor:
    """
    The Orchestrator.
    Takes normalized transactions -> Vectorized Risk Check -> Persist -> Alert.
    """
    
    def __init__(self):
        # We now use the BatchRiskEngine which needs a session at runtime
        pass

    async def process_stream(self, transactions: List[CanonicalTransaction], tenant_id: str = None, pipeline_config: Optional[dict] = None):
        """
        Main Pipeline Entry Point.
        """
        if not transactions:
            return

        # Default Pipeline Config (Enable Anomaly by default if not specified)
        config = pipeline_config or {
            "stages": {
                "reception": True, "cleaning": True, "validation": True, "gatekeeper": True, "persistence": True,
                "reconciliation": False, "anomaly": True, "investigation": False
            }
        }
        stages = config.get("stages", {})

        if not tenant_id:
            try:
                tenant_id = transactions[0].tenant_id
            except Exception:
                # Fallback if detached or error
                print("⚠️ [Brain] Could not extract tenant_id from transaction[0]")
                return

        print(f"🧠 [Brain] Processing {len(transactions)} txns for {tenant_id}")
        
        async with AsyncSessionLocal() as session:
            
            # 1. Initialize Vectorized Brain
            # ==========================================
            brain = BatchRiskEngine(session)
            notification_service = NotificationService(session)

            # 2. Run High-Speed Analysis (O(1) Logic)
            # ==========================================
            anomalies = []
            if stages.get("anomaly", True):
                anomalies = await brain.analyze_batch(transactions, tenant_id)
            else:
                print("⏭️ [Brain] Anomaly stage disabled. Skipping risk analysis.")

            
            # 3. Handle Results (Persist & Alert)
            # ==========================================
            if anomalies:
                # Add unique IDs if not present (BatchEngine does this, but safely ensure)
                processed_anomalies = []
                for event in anomalies:
                    if not event.event_id:
                        event.event_id = str(uuid4())
                    processed_anomalies.append(event)
                    
                    # Dispatch Alert in Background (Fire & Forget)
                    await notification_service.dispatch(event)
                
                # Bulk Persist
                session.add_all(processed_anomalies)
                await session.commit()
                
                # Metrics / Logging
                print(f"🚨 [Brain] Detected & Saved {len(processed_anomalies)} High-Risk Anomalies!")
                
                # Log a few examples for debugging
                for a in processed_anomalies[:3]:
                     print(f"   -> {a.severity}: {a.human_explanation}")
            else:
                print("✅ [Brain] Clean Batch. No anomalies detected.")
