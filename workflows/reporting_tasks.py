import os
import time
import pandas as pd
from datetime import datetime
from sqlalchemy import text, select
from workflows.celery_app import celery_app
from infrastructure.database.session import AsyncSessionLocal
from infrastructure.database.sandbox import apply_tenancy_sandbox
from domains.reporting.models import ScheduledReport, ReportExecution
from app.core.email import email_service
import asyncio

@celery_app.task(name="workflows.reporting.execute_scheduled_reports")
def execute_scheduled_reports():
    """
    Periodic task to check for due reports and run them.
    In a real system, this would compare next_run_at with current time.
    For this implementation, we provide a manual trigger for the user to verify.
    """
    asyncio.run(_async_execute_all())

async def _async_execute_all():
    async with AsyncSessionLocal() as db:
        # Find active reports
        # (Filtering logic for 'next_run_at <= now' would go here in production)
        result = await db.execute(select(ScheduledReport).where(ScheduledReport.is_active == True))
        reports = result.scalars().all()
        
        for report in reports:
            await run_report_task.delay(report.id)

@celery_app.task(name="workflows.reporting.run_report_task")
def run_report_task(report_id: str):
    return asyncio.run(_async_run_report(report_id))

async def _async_run_report(report_id: str):
    start_time = time.time()
    execution_id = None
    
    async with AsyncSessionLocal() as db:
        try:
            # 1. Fetch Report Definition
            result = await db.execute(select(ScheduledReport).where(ScheduledReport.id == report_id))
            report = result.scalar_one_or_none()
            if not report:
                return f"Report {report_id} not found"
            
            # 2. Initialize Execution Log
            execution = ReportExecution(
                report_id=report.id,
                tenant_id=report.tenant_id,
                status="RUNNING"
            )
            db.add(execution)
            await db.flush()
            execution_id = execution.id
            
            # 3. Apply Multi-Tenancy Sandbox
            sandboxed_sql = apply_tenancy_sandbox(report.query)
            
            # 4. Execute Query
            raw_result = await db.execute(text(sandboxed_sql), {"tid": report.tenant_id})
            columns = list(raw_result.keys())
            rows = raw_result.all()
            
            # 5. Generate Export File
            df = pd.DataFrame(rows, columns=columns)
            
            os.makedirs("exports", exist_ok=True)
            file_name = f"report_{report.id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
            file_path = os.path.join("exports", file_name)
            
            df.to_excel(file_path, index=False)
            
            # 6. Send Email Notification
            if report.delivery_method == "EMAIL" and report.recipients:
                subject = f"📊 Scheduled Report: {report.name}"
                body = f"""
                <html>
                    <body style="font-family: sans-serif; color: #334155;">
                        <h2 style="color: #4f46e5;">Report Execution Successful</h2>
                        <p>Your automated report <b>{report.name}</b> has been generated.</p>
                        <hr style="border: 0; border-top: 1px solid #e2e8f0; margin: 20px 0;">
                        <p style="font-size: 14px;"><b>Details:</b></p>
                        <ul style="font-size: 13px;">
                            <li><b>Rows Extracted:</b> {len(rows)}</li>
                            <li><b>Execution ID:</b> {execution_id}</li>
                        </ul>
                        <p style="font-size: 12px; color: #64748b; margin-top: 30px;">
                            This is an automated intelligence export from Henovate Insight Platform.
                        </p>
                    </body>
                </html>
                """
                
                for email in report.recipients:
                    email_service.send_email(
                        to_email=email,
                        subject=subject,
                        body=body,
                        html=True,
                        attachments=[file_path]
                    )
            
            # 7. Update Status
            execution.status = "SUCCESS"
            execution.execution_time_ms = int((time.time() - start_time) * 1000)
            execution.result_summary = {"row_count": len(rows)}
            execution.file_path = file_path
            
            report.last_run_at = datetime.utcnow()
            # Logic for next_run_at based on schedule_type would go here
            
            await db.commit()
            return f"Success: {len(rows)} rows mailed to {report.recipients}"
            
        except Exception as e:
            await db.rollback()
            if execution_id:
                 # Try to log failure
                 try:
                     async with AsyncSessionLocal() as fail_db:
                         fail_exec = await fail_db.get(ReportExecution, execution_id)
                         if fail_exec:
                             fail_exec.status = "FAILED"
                             fail_exec.error_message = str(e)
                             await fail_db.commit()
                 except: pass
            return f"Failed: {str(e)}"
