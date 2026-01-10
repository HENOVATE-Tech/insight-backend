from typing import List
from datetime import datetime, timedelta
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from uuid import uuid4

from domains.ingestion_api.models import SourceConfig, SourceHealthEvent
from app.ingestion.services import ApiConnectivityIngestionService

class HealthCheckService:
    """
    Service to monitor health of data sources.
    """
    
    @staticmethod
    async def check_all_sources(db: AsyncSession):
        """
        Iterate over all active sources and perform health checks.
        """
        # Get all active sources
        result = await db.execute(select(SourceConfig).where(SourceConfig.is_active == True))
        sources = result.scalars().all()
        
        results = []
        for source in sources:
            result = await HealthCheckService.check_source(db, source)
            results.append(result)
            
        await db.commit()
        return results

    @staticmethod
    async def check_source(db: AsyncSession, source: SourceConfig) -> SourceHealthEvent:
        """
        Perform a health check on a single source.
        """
        latency = -1
        status = "DOWN"
        error_msg = None
        
        try:
            # We can reuse the adapter factory from ApiConnectivityIngestionService
            # Hack: The service expects 'type' in config sometimes, but transport_mode is on model.
            # Ideally we should use the same logic.
            # ApiConnectivityIngestionService._get_driver(source) uses source model. Good.
            
            driver_class = None
            try:
                # Need to instantiate service to access protected method or use it if static?
                # It is staticmethod in the code I read.
                driver = ApiConnectivityIngestionService._get_driver(source)
            except Exception as e:
                # If driver not found (e.g. unknown type), log error
                raise ValueError(f"Driver initialization failed: {str(e)}")

            if driver:
                # Use measure_latency
                latency = driver.measure_latency()
                if latency >= 0:
                    status = "UP"
                else:
                    status = "DOWN"
                    error_msg = "Connection timed out or failed."
            else:
                 status = "DOWN"
                 error_msg = "Driver not available."

        except Exception as e:
            status = "DOWN"
            error_msg = str(e)
            
        # Create Health Event
        event = SourceHealthEvent(
            event_id=str(uuid4()),
            source_id=source.source_id,
            timestamp=datetime.utcnow(),
            status=status,
            latency_ms=latency if latency >= 0 else None,
            error_message=error_msg
        )
        
        db.add(event)
        return event
