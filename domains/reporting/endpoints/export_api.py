from fastapi import APIRouter, HTTPException, Depends, BackgroundTasks
from fastapi.responses import StreamingResponse, FileResponse
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from uuid import uuid4
from datetime import datetime
import csv
import os
import io

from app.core.database import get_db
from app.core.models import ExportJob, CanonicalTransaction, UserAccount, AnomalyEvent, BankStatement, AuditLog
from app.core.dependencies import get_current_user, CapabilityChecker, RoleChecker, log_audit_action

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
    
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=recon_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"}
    )

@router.post("/export/pdf/report")
@router.post("/export/pdf/report")
async def export_pdf_report(
    req: ExportRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Generates a PDF report for the current view.
    Scope includes: title, modules, date_range.
    """
    scope = req.scope
    try:
        from reportlab.pdfgen import canvas
        from reportlab.lib.pagesizes import letter
        from reportlab.lib import colors
        from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
        from reportlab.lib.styles import getSampleStyleSheet
    except ImportError:
        # Fallback if library missing
        output = io.StringIO()
        output.write("PDF Export Library (reportlab) not installed.\n")
        output.write(f"Report: {scope.get('title', 'Untitled')}\n")
        output.write(f"Date: {datetime.now()}\n")
        output.seek(0)
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="text/plain",
            headers={"Content-Disposition": f"attachment; filename=report_{datetime.now().strftime('%Y%m%d')}.txt"}
        )

    buffer = io.BytesIO()
    doc = SimpleDocTemplate(buffer, pagesize=letter)
    story = []
    styles = getSampleStyleSheet()

    # Title
    story.append(Paragraph(f"<b>Henovate Insight Report</b>", styles['Title']))
    story.append(Spacer(1, 12))
    
    # Metadata
    story.append(Paragraph(f"<b>Report:</b> {scope.get('title', 'General Report')}", styles['Normal']))
    story.append(Paragraph(f"<b>Generated By:</b> {user.name} ({user.email})", styles['Normal']))
    story.append(Paragraph(f"<b>Date:</b> {datetime.now().strftime('%Y-%m-%d %H:%M')}", styles['Normal']))
    story.append(Spacer(1, 24))

    # Content Placeholder (Since we don't render React to PDF here, we list summary stats if provided)
    if 'stats' in scope:
        data = [['Metric', 'Value']]
        for k, v in scope['stats'].items():
            data.append([k, str(v)])
        
        t = Table(data)
        t.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, 0), colors.grey),
            ('TEXTCOLOR', (0, 0), (-1, 0), colors.whitesmoke),
            ('ALIGN', (0, 0), (-1, -1), 'CENTER'),
            ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
            ('BOTTOMPADDING', (0, 0), (-1, 0), 12),
            ('GRID', (0, 0), (-1, -1), 1, colors.black)
        ]))
        story.append(t)
    else:
        story.append(Paragraph("This is a summary report of the current view.", styles['Normal']))

    doc.build(story)
    buffer.seek(0)

    return StreamingResponse(
        io.BytesIO(buffer.getvalue()),
        media_type="application/pdf",
        headers={"Content-Disposition": f"attachment; filename=henovate_report_{datetime.now().strftime('%Y%m%d')}.pdf"}
    )

