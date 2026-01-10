from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from typing import List, Optional
from datetime import datetime

from app.core.database import get_db
from app.core.models import Notification, UserAccount
from app.core.dependencies import get_current_user

router = APIRouter()

@router.get("/notifications", response_model=List[dict])
async def get_notifications(
    limit: int = 20,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Get recent notifications for the current user.
    """
    result = await db.execute(
        select(Notification)
        .where(Notification.user_id == user.user_id)
        .order_by(desc(Notification.created_at))
        .limit(limit)
    )
    notifications = result.scalars().all()
    
    return [
        {
            "id": n.notification_id,
            "title": n.title,
            "message": n.message,
            "type": n.type,
            "is_read": n.is_read,
            "created_at": n.created_at.isoformat()
        }
        for n in notifications
    ]

@router.put("/notifications/{notification_id}/read")
async def mark_as_read(
    notification_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Mark a specific notification as read.
    """
    result = await db.execute(
        select(Notification).where(
            Notification.notification_id == notification_id,
            Notification.user_id == user.user_id
        )
    )
    notification = result.scalars().first()
    
    if not notification:
        raise HTTPException(status_code=404, detail="Notification not found")
        
    notification.is_read = True
    await db.commit()
    
    return {"status": "success"}

@router.put("/notifications/read-all")
async def mark_all_as_read(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Mark all notifications for the user as read.
    """
    # This is a bit inefficient for massive tables but fine for per-user notifs
    result = await db.execute(
        select(Notification).where(
            Notification.user_id == user.user_id,
            Notification.is_read == False
        )
    )
    unread_notifs = result.scalars().all()
    
    for n in unread_notifs:
        n.is_read = True
        
    await db.commit()
    return {"status": "success", "count": len(unread_notifs)}

# Helper for testing/demo
@router.post("/notifications/test")
async def create_test_notification(
    title: str,
    message: str,
    type: str = "INFO",
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    notif = Notification(
        tenant_id=user.tenant_id,
        user_id=user.user_id,
        title=title,
        message=message,
        type=type
    )
    db.add(notif)
    await db.commit()
    return {"status": "created", "id": notif.notification_id}
