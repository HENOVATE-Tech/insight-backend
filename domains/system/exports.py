
from fastapi import APIRouter, HTTPException, Depends
from fastapi.responses import StreamingResponse, FileResponse
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from datetime import datetime
import csv
import os
import io

from infrastructure.database.session import get_db
from domains.system.models import ExportJob
from domains.ingestion_api.models import CanonicalTransaction
from domains.governance.models import UserAccount, AuditLog
from domains.intelligence.models import AnomalyEvent
from domains.reconciliation.models import BankStatement
from app.core.dependencies import get_current_user, log_audit_action

router = APIRouter()

class ExportRequest(BaseModel):
    scope: dict 

@router.get("/export/jobs")
async def list_export_jobs(db: AsyncSession = Depends(get_db), user: UserAccount = Depends(get_current_user)):
    result = await db.execute(select(ExportJob).where(ExportJob.tenant_id == user.tenant_id).order_by(desc(ExportJob.created_at)))
    return result.scalars().all()

@router.get("/export/download/{filename}")
async def download_file(filename: str):
    path = f"./exports/{filename}"
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="File not found")
    return FileResponse(path, filename=filename, media_type='text/csv')

@router.post("/export/anomalies/direct")
async def export_anomalies_direct(
    req: ExportRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Generates and streams a CSV of anomalies directly."""
    await log_audit_action(db, user.user_id, user.tenant_id, "EXPORT_ANOMALIES", req.scope)
    await db.commit() # Commit audit log immediately
    
    query = select(AnomalyEvent).where(AnomalyEvent.tenant_id == user.tenant_id)
    result = await db.execute(query.limit(1000))
    anoms = result.scalars().all()
    
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["EventID", "Timestamp", "EntityID", "Severity", "Type", "Explanation"])
    for a in anoms:
        writer.writerow([a.event_id, str(a.created_at), a.entity_id, a.severity, a.anomaly_type, a.human_explanation])
    
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=anomaly_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"}
    )

@router.post("/export/transactions/direct")
async def export_transactions_direct(
    req: ExportRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Generates and streams a CSV of transactions directly."""
    await log_audit_action(db, user.user_id, user.tenant_id, "EXPORT_TRANSACTIONS", req.scope)
    await db.commit()
    
    query = select(CanonicalTransaction).where(CanonicalTransaction.tenant_id == user.tenant_id)
    result = await db.execute(query.limit(2000))
    txns = result.scalars().all()
    
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["TraceID", "Amount", "Currency", "Timestamp", "Sender", "Receiver", "Direction"])
    for t in txns:
        writer.writerow([t.trace_id, t.amount_major, t.currency, str(t.transaction_timestamp), t.sender_id, t.receiver_id, t.flow_direction])
    
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=transaction_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"}
    )

@router.post("/export/audit/direct")
async def export_audit_direct(
    req: ExportRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Generates and streams a CSV of audit logs."""
    await log_audit_action(db, user.user_id, user.tenant_id, "EXPORT_AUDIT", req.scope)
    await db.commit()
    
    query = (
        select(AuditLog)
        .where(AuditLog.tenant_id == user.tenant_id)
        .order_by(desc(AuditLog.created_at))
    )
    result = await db.execute(query.limit(2000))
    logs = result.scalars().all()
    
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["Timestamp", "UserID", "Action", "Context"])
    for l in logs:
        writer.writerow([str(l.created_at), l.user_id, l.action, str(l.details)])
    
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=audit_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"}
    )

@router.post("/export/recon/direct")
async def export_recon_direct(
    req: ExportRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """Generates and streams a CSV of reconciliation data."""
    await log_audit_action(db, user.user_id, user.tenant_id, "EXPORT_RECON", req.scope)
    await db.commit()
    
    query = select(BankStatement).where(BankStatement.tenant_id == user.tenant_id)
    result = await db.execute(query.limit(2000))
    statements = result.scalars().all()
    
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["StatementID", "BankName", "Account", "Amount", "Currency", "Date", "Status", "MatchedTraceID"])
    for s in statements:
        writer.writerow([s.statement_id, s.bank_name, s.account_number, s.amount, s.currency, str(s.value_date), "MATCHED" if s.is_matched else "UNMATCHED", s.matched_trace_id])
    
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=recon_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"}
    )
