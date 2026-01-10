from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app
from datetime import datetime
import logging

# Core Infrastructure
from infrastructure.database.session import engine
from infrastructure.database.base import Base

# Telemetry
from telemetry.middleware import PrometheusMiddleware
from telemetry.logging import configure_logging

# Domain Routers
from domains.governance.api import router as governance_router
from domains.governance.compliance_api import router as compliance_router
from domains.governance.pricing import router as pricing_router
from domains.intelligence.api import router as intelligence_router
from domains.reconciliation.api import router as recon_router
from domains.ingestion_api.api import router as ingestion_api_router
from domains.ingestion_file.api import router as ingestion_file_router
from domains.system.api import router as system_router
from domains.investigation.api import router as investigation_router
from domains.security.api import router as security_router
from domains.data_prep.endpoints.data_prep import router as data_prep_router
from domains.security.endpoints.auth import router as auth_router
from domains.governance.endpoints.audit import router as audit_router
from domains.system.endpoints.health import router as health_router
from domains.ingestion_api.endpoints.ingestion_monitor import router as ingestion_monitor_router
from domains.ingestion_api.endpoints.ingestion_drift import router as ingestion_drift_router
from domains.reporting.api import router as reporting_router
from domains.analytics.endpoints.dashboard import router as dashboard_router
from domains.analytics.api import router as analytics_router
from domains.system.endpoints.processing import router as processing_router
from domains.system.endpoints.users import router as users_router

# Configure Logging
configure_logging()
logger = logging.getLogger("main")

# Initialize App
app = FastAPI(title="Henovate Insight Intelligence Platform", debug=True)

# Telemetry Middleware (First)
app.add_middleware(PrometheusMiddleware)
# app.mount("/metrics", metrics_app)

# CORS Middleware
origins = [
    "http://localhost:5173",
    "http://localhost:3000",
    "http://127.0.0.1:5173",
    "http://127.0.0.1:3000",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], # Allow ALL origins for dev debugging
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Rate Limiting (SlowAPI)
from app.core.rate_limit import limiter
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded

app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    import traceback
    error_msg = f"Global Exception: {str(exc)}"
    logger.error(error_msg, exc_info=True)
    
    # ADDED: Foolproof raw file logging
    with open("CRITICAL_ERROR.txt", "w", encoding="utf-8") as f:
        f.write(f"TIMESTAMP: {datetime.utcnow().isoformat()}\n")
        f.write(f"METHOD: {request.method}\n")
        f.write(f"URL: {str(request.url)}\n")
        f.write(f"ERROR: {str(exc)}\n")
        f.write("-" * 50 + "\n")
        f.write(traceback.format_exc())
        
    return JSONResponse(
        status_code=500,
        content={
            "detail": error_msg,
            "error_type": type(exc).__name__,
            "traceback": traceback.format_exc()
        }
    )


# Metrics Endpoint
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

# Wire up the Domain Routers
app.include_router(governance_router, prefix="/v1")
app.include_router(compliance_router, prefix="/v1", tags=["Governance & Compliance"])
app.include_router(pricing_router, prefix="/v1")
app.include_router(intelligence_router, prefix="/v1")
app.include_router(recon_router, prefix="/v1")
app.include_router(ingestion_api_router, prefix="/v1")
app.include_router(ingestion_file_router, prefix="/v1")
app.include_router(system_router, prefix="/v1")
app.include_router(investigation_router, prefix="/v1", tags=["Investigation"])
app.include_router(security_router, prefix="/v1", tags=["Security"])
app.include_router(data_prep_router, prefix="/v1")
app.include_router(auth_router, prefix="/v1", tags=["Authentication"])
app.include_router(audit_router, prefix="/v1", tags=["Audit"])
app.include_router(health_router, prefix="/v1/health", tags=["Health"])
app.include_router(ingestion_monitor_router, prefix="/v1/ingestion", tags=["Ingestion Monitor"])
app.include_router(ingestion_drift_router, prefix="/v1", tags=["Schema Drift"])
app.include_router(analytics_router, prefix="/v1", tags=["Analytics"])
app.include_router(reporting_router, prefix="/v1", tags=["Reporting"])
app.include_router(dashboard_router, prefix="/v1", tags=["Dashboard"])
app.include_router(processing_router, prefix="/v1", tags=["Processing"])
app.include_router(users_router, prefix="/v1", tags=["User Management"])

@app.on_event("startup")
async def startup():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("✅ Database Initialized.")
    logger.info("🚀 System Ready (Refactored Domain Architecture) ")

@app.get("/health")
def health_check():
    return {"status": "operational", "architecture": "DDD-Refactored"}
