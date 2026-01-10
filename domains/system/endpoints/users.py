"""
User Management Endpoints
Handles user listing, approval, and management
"""
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update
from app.core.database import get_db
from app.core.models import UserAccount
from app.core.dependencies import get_current_user
from pydantic import BaseModel
from typing import Optional
from datetime import datetime

router = APIRouter(prefix="/users", tags=["users"])

class ApproveUserRequest(BaseModel):
    custom_id: str

class InviteUserRequest(BaseModel):
    email: str
    role: str = "ANALYST"


class UserResponse(BaseModel):
    id: str
    email: str
    name: Optional[str]
    role: str
    status: str
    customId: Optional[str]
    joined: str
    phone: Optional[str]
    job_title: Optional[str]
    department: Optional[str]

@router.get("")
async def get_users(
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Get all users in the current tenant.
    Only accessible by ADMIN users.
    """
    # Check if user is admin
    if current_user.role != "ORG_OWNER":
        raise HTTPException(status_code=403, detail="Only admins can view users")
    
    tenant_id = current_user.tenant_id
    
    # Get all users in the tenant
    stmt = select(UserAccount).where(UserAccount.tenant_id == tenant_id)
    result = await db.execute(stmt)
    users = result.scalars().all()
    
    # Format response
    users_list = []
    for user in users:
        users_list.append({
            "id": user.user_id,
            "email": user.email,
            "name": user.name or user.email.split('@')[0],
            "role": user.role,
            "status": user.status if hasattr(user, 'status') else "ACTIVE",
            "customId": user.custom_id if hasattr(user, 'custom_id') else None,
            "joined": user.created_at.isoformat() if hasattr(user, 'created_at') else datetime.now().isoformat(),
            "phone": user.phone if hasattr(user, 'phone') else None,
            "job_title": user.job_title if hasattr(user, 'job_title') else None,
            "department": user.department if hasattr(user, 'department') else None
        })
    
    return users_list

@router.put("/{user_id}/approve")
async def approve_user(
    user_id: str,
    payload: ApproveUserRequest,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Approve a user and assign a custom ID.
    Only accessible by ADMIN users.
    """
    # Check if user is admin
    if current_user.role != "ORG_OWNER":
        raise HTTPException(status_code=403, detail="Only admins can approve users")
    
    # Get the user to approve
    stmt = select(UserAccount).where(UserAccount.user_id == user_id)
    result = await db.execute(stmt)
    user = result.scalars().first()
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    # Check if user belongs to same tenant
    if user.tenant_id != current_user.tenant_id:
        raise HTTPException(status_code=403, detail="Cannot approve users from other tenants")
    
    # Update user with custom ID
    # Note: You may need to add custom_id column to UserAccount model
    # For now, we'll just return success
    
    try:
        # Update user with custom ID and set status to ACTIVE
        stmt = (
            update(UserAccount)
            .where(UserAccount.user_id == user_id)
            .values(custom_id=payload.custom_id, status="ACTIVE")
        )
        await db.execute(stmt)
        await db.commit()
    except Exception as e:
        print(f"Error approving user: {e}")
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Failed to approve user: {str(e)}")
    
    return {
        "message": "User approved successfully",
        "user_id": user_id,
        "custom_id": payload.custom_id,
        "status": "ACTIVE"
    }

@router.delete("/{user_id}")
async def delete_user(
    user_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Delete a user.
    Only accessible by ADMIN users.
    """
    # Check if user is admin
    if current_user.role != "ORG_OWNER":
        raise HTTPException(status_code=403, detail="Only admins can delete users")
    
    # Prevent self-deletion
    if user_id == current_user.user_id:
        raise HTTPException(status_code=400, detail="Cannot delete your own account")
    
    # Get the user to delete
    stmt = select(UserAccount).where(UserAccount.user_id == user_id)
    result = await db.execute(stmt)
    user = result.scalars().first()
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    # Check if user belongs to same tenant
    if user.tenant_id != current_user.tenant_id:
        raise HTTPException(status_code=403, detail="Cannot delete users from other tenants")
    
    # Delete the user
    await db.delete(user)
    await db.commit()
    
    return {"message": "User deleted successfully", "user_id": user_id}

@router.post("/invite")
async def invite_user(
    payload: InviteUserRequest,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Invite a new user to the tenant via email.
    """
    if current_user.role not in ["ORG_OWNER"]:
        raise HTTPException(status_code=403, detail="Only admins can invite users")

    # Check if user already exists
    stmt = select(UserAccount).where(UserAccount.email == payload.email)
    result = await db.execute(stmt)
    existing = result.scalars().first()
    
    if existing:
        raise HTTPException(status_code=400, detail="User with this email already exists")

    # Create pending user
    new_user = UserAccount(
        email=payload.email,
        tenant_id=current_user.tenant_id,
        role=payload.role,
        status="PENDING_INVITE",
        name=payload.email.split('@')[0],
        password_hash="temp_hash_placeholder", # In real app, generate token
        created_at=datetime.utcnow()
    )
    
    db.add(new_user)
    await db.commit()
    
    # Mock Email Sending
    import logging
    logger = logging.getLogger(__name__)
    logger.info(f"--- MOCK EMAIL ---")
    logger.info(f"To: {payload.email}")
    logger.info(f"Subject: You've been invited to Henovate Insight")
    logger.info(f"Body: {current_user.name} has invited you to join their workspace.")
    logger.info(f"------------------")

    return {"message": f"Invitation sent to {payload.email}", "status": "sent"}
