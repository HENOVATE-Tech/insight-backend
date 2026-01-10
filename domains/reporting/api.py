from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update, delete
from typing import List

from infrastructure.database.session import get_db
from app.core.dependencies import get_current_user
from domains.governance.models import UserAccount
from domains.reporting import models, schemas
from workflows.reporting_tasks import run_report_task

router = APIRouter()

@router.get("/reporting/schedules", response_model=List[schemas.ScheduledReport])
async def list_schedules(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(models.ScheduledReport).where(models.ScheduledReport.tenant_id == user.tenant_id)
    )
    return result.scalars().all()

@router.post("/reporting/schedules", response_model=schemas.ScheduledReport)
async def create_schedule(
    request: schemas.ScheduledReportCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    new_report = models.ScheduledReport(
        **request.model_dump(),
        tenant_id=user.tenant_id,
        created_by=user.user_id
    )
    db.add(new_report)
    await db.commit()
    await db.refresh(new_report)
    return new_report

@router.patch("/reporting/schedules/{report_id}", response_model=schemas.ScheduledReport)
async def update_schedule(
    report_id: str,
    request: schemas.ScheduledReportUpdate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    # Verify ownership
    result = await db.execute(
        select(models.ScheduledReport).where(
            models.ScheduledReport.id == report_id,
            models.ScheduledReport.tenant_id == user.tenant_id
        )
    )
    report = result.scalar_one_or_none()
    if not report:
        raise HTTPException(status_code=404, detail="Schedule not found")
        
    for key, value in request.model_dump(exclude_unset=True).items():
        setattr(report, key, value)
        
    await db.commit()
    await db.refresh(report)
    return report

@router.delete("/reporting/schedules/{report_id}")
async def delete_schedule(
    report_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    await db.execute(
        delete(models.ScheduledReport).where(
            models.ScheduledReport.id == report_id,
            models.ScheduledReport.tenant_id == user.tenant_id
        )
    )
    await db.commit()
    return {"status": "deleted"}

@router.get("/reporting/executions/{report_id}", response_model=List[schemas.ReportExecution])
async def list_executions(
    report_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(models.ReportExecution).where(
            models.ReportExecution.report_id == report_id,
            models.ReportExecution.tenant_id == user.tenant_id
        ).order_by(models.ReportExecution.executed_at.desc())
    )
    return result.scalars().all()

@router.get("/reporting/executions", response_model=List[schemas.ReportExecution])
async def list_all_executions(
    limit: int = 50,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(models.ReportExecution).where(
            models.ReportExecution.tenant_id == user.tenant_id
        ).order_by(models.ReportExecution.executed_at.desc()).limit(limit)
    )
    return result.scalars().all()

@router.post("/reporting/schedules/{report_id}/run")
async def trigger_report(
    report_id: str,
    user: UserAccount = Depends(get_current_user)
):
    # Queue the task
    run_report_task.delay(report_id)
    return {"status": "enqueued", "report_id": report_id}

from fastapi.responses import FileResponse
import os

@router.get("/reporting/executions/{execution_id}/download")
async def download_report(
    execution_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    result = await db.execute(
        select(models.ReportExecution).where(
            models.ReportExecution.id == execution_id,
            models.ReportExecution.tenant_id == user.tenant_id
        )
    )
    execution = result.scalar_one_or_none()
    if not execution or not execution.file_path:
        raise HTTPException(status_code=404, detail="Execution or file not found")
        
    if not os.path.exists(execution.file_path):
        raise HTTPException(status_code=404, detail="File no longer exists on server")
        
    return FileResponse(
        execution.file_path,
        filename=os.path.basename(execution.file_path),
        media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
    )
