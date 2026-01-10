
import time
from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
from telemetry.metrics import REQUEST_COUNT, REQUEST_LATENCY
import logging

logger = logging.getLogger(__name__)

class PrometheusMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        start_time = time.time()
        
        # Default labels
        method = request.method
        endpoint = request.url.path
        
        try:
            response = await call_next(request)
            status_code = response.status_code
        except Exception as e:
            status_code = 500
            raise e
        finally:
            process_time = time.time() - start_time
            
            # Observe latency
            REQUEST_LATENCY.labels(method=method, endpoint=endpoint).observe(process_time)
            
            # Count request
            # We assume tenant tier is attached to state, or default to 'unknown'
            # Accessing request.state.user might be unsafe if auth middleware hasn't run or failed
            # So be careful accessing protected state here.
            
            tenant_tier = getattr(request.state, "tenant_tier", "unknown")
            
            REQUEST_COUNT.labels(
                method=method, 
                endpoint=endpoint, 
                status=status_code,
                tenant_tier=tenant_tier
            ).inc()
            
            # Add X-Process-Time header
            # response.headers["X-Process-Time"] = str(process_time)
            
        return response
