from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from typing import List
from datetime import datetime
import time
import re

from infrastructure.database.session import get_db
from infrastructure.database.sandbox import apply_tenancy_sandbox
from app.core.models import UserAccount
from app.core.dependencies import get_current_user
from domains.analytics.schemas import (
    QueryRequest, QueryResult, 
    MetricResponse, MetricCreate, MetricUpdate, MetricListResponse,
    DashboardCreate, DashboardResponse, DashboardListResponse, DashboardUpdate
)

router = APIRouter()

FORBIDDEN_KEYWORDS = [
    "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE", "GRANT", "REVOKE", 
    "CREATE", "EXEC", "MERGE", "COMMIT", "ROLLBACK", 
    # Core Security Tables (Blacklisted from Query Engine)
    "users", "user_accounts", "api_credentials", "tenants", "source_configs",
    "api_keys", "subscriptions", "payments", "tenant_capacity_plans"
]

@router.post("/analytics/query", response_model=QueryResult)
async def execute_query(
    request: QueryRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Executes a Safe Read-Only SQL Query for the Workspace.
    """
    query_raw = request.query.strip()
    q_upper = query_raw.upper()
    
    # 1. Safety Checks
    if ";" in query_raw[:-1] or ";" in query_raw.split("--")[0]:
         raise HTTPException(
            status_code=400, 
            detail="Security Violation: Multi-statement queries (;) are strictly forbidden."
        )

    for keyword in FORBIDDEN_KEYWORDS:
        if re.search(r'\b' + re.escape(keyword) + r'\b', q_upper):
            raise HTTPException(
                status_code=400, 
                detail=f"Security Violation: '{keyword}' is forbidden in analytical queries."
            )

    # Permit queries starting with comments (--) if they eventually have SELECT/WITH
    # For now, just check if either keyword is present in the first 100 chars
    if not any(k in q_upper[:100] for k in ["SELECT", "WITH", "EXPLAIN"]):
        raise HTTPException(
            status_code=400, 
            detail="Invalid Query: Must be a SELECT or analytical WITH statement."
        )

    # 2. Execution (Strict Multi-Tenancy Sandboxing)
    start_time = time.time()
    try:
        # Apply Multi-Tenancy Sandbox
        final_query = apply_tenancy_sandbox(query_raw)
            
        # Enforce performance limit
        if "LIMIT" not in q_upper:
            final_query += f" LIMIT {request.limit}"
            
        # Execute with tenant context
        result = await db.execute(text(final_query).execution_options(timeout=60), {"tid": user.tenant_id})
        
        # 3. Formatter
        columns = list(result.keys())
        rows = [dict(zip(columns, row)) for row in result.all()]
        
        exec_time = (time.time() - start_time) * 1000
        
        return {
            "columns": columns,
            "rows": rows,
            "execution_time_ms": round(exec_time, 2),
            "total_rows": len(rows)
        }
        
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Query Error: {str(e)}")

@router.get("/analytics/tables")
async def get_schema_info():
    """Returns available tables for exploration"""
    return {
        "tables": [
            {
                "name": "canonical_transactions",
                "description": "Cleaned, standardized financial transactions",
                "columns": [
                    "trace_id", "amount_major", "currency", "status", "sender_id", "receiver_id",
                    "transaction_timestamp", "category", "channel", "payment_method_type", 
                    "bank_name", "gateway_name", "revenue_head", "quality_score"
                ]
            },
            {
                "name": "system_data_logs",
                "description": "Comprehensive audit of all data movements and system events",
                "columns": [
                    "id", "timestamp", "status", "event_type", "connector_source", 
                    "payment_type", "category", "amount", "message"
                ]
            },
            {
                "name": "source_health_events",
                "description": "Logs of real-time source connectivity checks",
                "columns": ["event_id", "source_id", "status", "latency_ms", "timestamp", "error_message"]
            },
            {
                "name": "audit_logs",
                "description": "Administrative and user activity audit trail",
                "columns": ["log_id", "user_id", "action", "created_at"]
            },
            {
                "name": "ingestion_batches",
                "description": "Session logs for file and API data ingestion",
                "columns": ["batch_id", "source_id", "status", "total_records", "failed_records", "created_at"]
            },
            {
                "name": "anomaly_events",
                "description": "AI-detected anomalies and risk flags",
                "columns": ["event_id", "trace_id", "risk_score", "anomaly_type", "status", "detected_at"]
            },
            {
                "name": "recon_matches",
                "description": "Successful reconciliation matching events",
                "columns": ["id", "rule_set_id", "trace_id_a", "trace_id_b", "confidence_score", "matched_at"]
            },
            {
                "name": "reconciliation_exceptions",
                "description": "Unmatched or breached reconciliation data",
                "columns": ["exception_id", "trace_id", "breach_type", "reconciliation_status"]
            },
            {
                "name": "aml_screening_hits",
                "description": "Sanctions and PEP screening hits for entities",
                "columns": ["hit_id", "entity_name", "match_confidence", "watchlist_source", "status", "hit_timestamp"]
            },
            {
                "name": "aml_risk_profiles",
                "description": "Calculated risk scores and categories for entities",
                "columns": ["entity_id", "risk_score", "risk_level", "last_assessed_at"]
            },
            {
                "name": "user_login_history",
                "description": "System access logs and login attempts",
                "columns": ["id", "user_id", "ip_address", "user_agent", "success", "login_at"]
            },
            {
                "name": "investigation_cases",
                "description": "Fraud and anomaly investigation tracking",
                "columns": ["id", "case_id", "priority", "status", "assigned_to", "created_at"]
            },
            {
                "name": "data_change_logs",
                "description": "Detailed log of manual data overrides and changes",
                "columns": ["id", "table_name", "record_id", "field_name", "old_value", "new_value", "changed_at"]
            }
        ]
    }
from domains.analytics.models import MetricDefinition, Dashboard, DashboardWidget
from domains.analytics.schemas import MetricResponse, MetricCreate, MetricUpdate, MetricListResponse
from sqlalchemy import select

@router.get("/analytics/metrics", response_model=MetricListResponse)
async def get_metrics_catalog(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Returns a directory of business metrics from the database"""
    # Fetch global metrics (tenant_id='global') + Tenant specific metrics
    query = select(MetricDefinition).where(
        (MetricDefinition.tenant_id == 'global') | 
        (MetricDefinition.tenant_id == user.tenant_id)
    )
    result = await db.execute(query)
    metrics = result.scalars().all()
    
    return {"metrics": metrics}

@router.post("/analytics/metrics", response_model=MetricResponse)
async def create_metric(
    metric: MetricCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Create a new metric definition"""
    new_metric = MetricDefinition(
        **metric.dict(),
        tenant_id=user.tenant_id
    )
    try:
        db.add(new_metric)
        await db.commit()
        await db.refresh(new_metric)
        return new_metric
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=400, detail=str(e))

@router.put("/analytics/metrics/{metric_id}", response_model=MetricResponse)
async def update_metric(
    metric_id: str,
    metric_update: MetricUpdate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Update an existing metric"""
    query = select(MetricDefinition).where(
        MetricDefinition.id == metric_id,
        MetricDefinition.tenant_id == user.tenant_id
    )
    result = await db.execute(query)
    existing_metric = result.scalar_one_or_none()
    
    if not existing_metric:
        raise HTTPException(status_code=404, detail="Metric not found or access denied")
        
    for key, value in metric_update.dict(exclude_unset=True).items():
        setattr(existing_metric, key, value)
        
    existing_metric.updated_at = datetime.utcnow()
    
    await db.commit()
    await db.refresh(existing_metric)
    return existing_metric

@router.get("/analytics/metrics/{metric_id}/data")
async def get_metric_data(
    metric_id: str,
    limit: int = 100,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Executes the query associated with a metric and returns the results for visualization"""
    query_obj = select(MetricDefinition).where(
        MetricDefinition.id == metric_id,
        (MetricDefinition.tenant_id == 'global') | 
        (MetricDefinition.tenant_id == user.tenant_id)
    )
    result = await db.execute(query_obj)
    metric = result.scalar_one_or_none()
    
    if not metric or not metric.query:
        raise HTTPException(status_code=404, detail="Metric or associated query not found")
        
    # Execute the metric's query with the safe query engine logic
    try:
        final_query = apply_tenancy_sandbox(metric.query)
        if "LIMIT" not in final_query.upper():
            final_query += f" LIMIT {limit}"
            
        exec_result = await db.execute(text(final_query), {"tid": user.tenant_id})
        columns = list(exec_result.keys())
        rows = [dict(zip(columns, row)) for row in exec_result.all()]
        
        return {
            "metric_name": metric.name,
            "columns": columns,
            "rows": rows
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Query Execution Error: {str(e)}")

@router.delete("/analytics/metrics/{metric_id}")
async def delete_metric(
    metric_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Delete a metric"""
    query = select(MetricDefinition).where(
        MetricDefinition.id == metric_id,
        MetricDefinition.tenant_id == user.tenant_id
    )
    result = await db.execute(query)
    existing_metric = result.scalar_one_or_none()
    
    if not existing_metric:
        raise HTTPException(status_code=404, detail="Metric not found or access denied")
        
    await db.delete(existing_metric)
    await db.commit()
    return {"message": "Metric deleted successfully"}

# --- Dashboard API ---

@router.get("/analytics/dashboards", response_model=DashboardListResponse)
async def list_dashboards(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """List all dashboards for the tenant"""
    query = select(Dashboard).where(Dashboard.tenant_id == user.tenant_id)
    result = await db.execute(query)
    dashboards = result.scalars().all()
    return {"dashboards": dashboards}

@router.post("/analytics/dashboards", response_model=DashboardResponse)
async def create_dashboard(
    dashboard: DashboardCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Create a new dashboard with widgets"""
    new_dash = Dashboard(
        title=dashboard.title,
        description=dashboard.description,
        is_shared=dashboard.is_shared,
        tags=dashboard.tags,
        tenant_id=user.tenant_id
    )
    db.add(new_dash)
    await db.flush() # Get ID
    
    for i, w_data in enumerate(dashboard.widgets):
        new_widget = DashboardWidget(
            dashboard_id=new_dash.id,
            order=i,
            **w_data.dict()
        )
        db.add(new_widget)
        
    await db.commit()
    await db.refresh(new_dash)
    return new_dash

@router.get("/analytics/dashboards/{dashboard_id}", response_model=DashboardResponse)
async def get_dashboard(
    dashboard_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Get a single dashboard by ID"""
    query = select(Dashboard).where(
        Dashboard.id == dashboard_id,
        Dashboard.tenant_id == user.tenant_id
    )
    result = await db.execute(query)
    dashboard = result.scalar_one_or_none()
    
    if not dashboard:
        raise HTTPException(status_code=404, detail="Dashboard not found")
        
    return dashboard

@router.put("/analytics/dashboards/{dashboard_id}", response_model=DashboardResponse)
async def update_dashboard(
    dashboard_id: str,
    dashboard_update: DashboardUpdate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Update dashboard and its widgets"""
    query = select(Dashboard).where(
        Dashboard.id == dashboard_id,
        Dashboard.tenant_id == user.tenant_id
    )
    result = await db.execute(query)
    dashboard = result.scalar_one_or_none()
    
    if not dashboard:
        raise HTTPException(status_code=404, detail="Dashboard not found")
        
    update_data = dashboard_update.dict(exclude_unset=True)
    widgets_data = update_data.pop("widgets", None)
    
    for key, value in update_data.items():
        setattr(dashboard, key, value)
        
    if widgets_data is not None:
        # Simple strategy: clear and recreate widgets
        # (Alternatively, could perform a merge/diff)
        from sqlalchemy import delete
        await db.execute(delete(DashboardWidget).where(DashboardWidget.dashboard_id == dashboard.id))
        
        for i, w_data in enumerate(widgets_data):
            new_widget = DashboardWidget(
                dashboard_id=dashboard.id,
                order=i,
                **w_data
            )
            db.add(new_widget)
            
    dashboard.updated_at = datetime.utcnow()
    await db.commit()
    await db.refresh(dashboard)
    return dashboard

@router.delete("/analytics/dashboards/{dashboard_id}")
async def delete_dashboard(
    dashboard_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Delete a dashboard"""
    query = select(Dashboard).where(
        Dashboard.id == dashboard_id,
        Dashboard.tenant_id == user.tenant_id
    )
    result = await db.execute(query)
    dashboard = result.scalar_one_or_none()
    
    if not dashboard:
        raise HTTPException(status_code=404, detail="Dashboard not found")
        
    await db.delete(dashboard)
    await db.commit()
    return {"message": "Dashboard deleted successfully"}
