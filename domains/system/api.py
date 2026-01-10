
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from typing import List
from datetime import datetime

from infrastructure.database.session import get_db
from domains.system.models import NotificationLog, Notification
from domains.governance.models import UserAccount
from app.core.dependencies import get_current_user
from domains.system.exports import router as export_router
from domains.system.internal import router as internal_router
from domains.system.control_plane import router as control_plane_router

# Create the main System Domain router
router = APIRouter()

# Include Sub-routers
router.include_router(control_plane_router) # /control-plane
router.include_router(export_router, tags=["exports"])
router.include_router(internal_router, tags=["internal"])

# --- Notification API Logic --- (Migrated from app/api/endpoints/notifications.py)

@router.get("/notifications", tags=["notifications"])
async def list_notifications(
    limit: int = 20,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    stmt = (
        select(Notification)
        .where(Notification.tenant_id == user.tenant_id)
        .order_by(desc(Notification.created_at))
        .limit(limit)
    )
    result = await db.execute(stmt)
    return result.scalars().all()

@router.put("/notifications/{notif_id}/read", tags=["notifications"])
async def mark_notification_read(
    notif_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    stmt = select(Notification).where(
        Notification.notification_id == notif_id,
        Notification.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    note = result.scalars().first()
    
    if not note:
        raise HTTPException(status_code=404, detail="Notification not found")
        
    note.is_read = True
    await db.commit()
    return {"status": "success"}

@router.put("/notifications/read-all", tags=["notifications"])
async def mark_all_read(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    # Bulk update
    # In pure SQLAlchemy 1.4/2.0 async:
    from sqlalchemy import update
    stmt = (
        update(Notification)
        .where(Notification.tenant_id == user.tenant_id, Notification.is_read == False)
        .values(is_read=True)
    )
    await db.execute(stmt)
    await db.commit()
    return {"status": "success"}
