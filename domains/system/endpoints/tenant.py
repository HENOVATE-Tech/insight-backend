"""
Tenant Information Endpoint
Returns complete tenant details including subscription, team, and organization info
"""
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from app.core.database import get_db
from app.core.models import TenantConfig, UserAccount, Subscription
from app.core.dependencies import get_current_user
from datetime import datetime

router = APIRouter(prefix="/tenant", tags=["tenant"])

@router.get("/info")
async def get_tenant_info(
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Get complete tenant information including:
    - Organization details
    - Subscription info
    - Team seats
    - Region and domain
    """
    tenant_id = current_user.tenant_id
    
    # Get tenant config
    stmt = select(TenantConfig).where(TenantConfig.tenant_id == tenant_id)
    result = await db.execute(stmt)
    tenant = result.scalars().first()
    
    if not tenant:
        raise HTTPException(status_code=404, detail="Tenant not found")
    
    # Get subscription info
    stmt = select(Subscription).where(Subscription.tenant_id == tenant_id)
    result = await db.execute(stmt)
    subscription = result.scalars().first()
    
    # Get team seats (count active users)
    stmt = select(func.count(UserAccount.user_id)).where(
        UserAccount.tenant_id == tenant_id,
        UserAccount.is_active == True
    )
    result = await db.execute(stmt)
    active_users = result.scalar() or 0
    
    # Get all users for the avatar list
    stmt = select(UserAccount).where(
        UserAccount.tenant_id == tenant_id,
        UserAccount.is_active == True
    ).limit(10)
    result = await db.execute(stmt)
    users = result.scalars().all()
    
    # Format subscription data
    subscription_data = None
    if subscription:
        subscription_data = {
            "plan_name": subscription.plan_name or "Enterprise Plan",
            "plan_id": subscription.plan_id or "enterprise",
            "status": subscription.status or "active",
            "billing_cycle": subscription.billing_cycle or "annual",
            "price_per_month": subscription.price_per_month or 12500.00,
            "currency": subscription.currency or "USD",
            "next_billing_date": subscription.next_billing_date.isoformat() if subscription.next_billing_date else None,
            "current_period_end": subscription.current_period_end.isoformat() if subscription.current_period_end else None,
            "payment_method": subscription.payment_method or "card"
        }
    
    return {
        "tenant_id": tenant.tenant_id,
        "name": tenant.name,
        "tax_id": tenant.tax_id if hasattr(tenant, 'tax_id') else None,
        "primary_domain": tenant.primary_domain if hasattr(tenant, 'primary_domain') else None,
        "region": tenant.region if hasattr(tenant, 'region') else "US-East (N. Virginia)",
        "is_active": tenant.is_active,
        "created_at": tenant.created_at.isoformat() if tenant.created_at else None,
        "subscription": subscription_data,
        "team": {
            "active_users": active_users,
            "max_seats": 20,  # This could come from subscription tier
            "users": [
                {
                    "id": user.user_id,
                    "name": user.name or user.email.split('@')[0],
                    "email": user.email,
                    "role": user.role
                }
                for user in users
            ]
        }
    }

@router.put("/info")
async def update_tenant_info(
    updates: dict,
    current_user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Update tenant information (admin only)
    """
    if current_user.role != "ORG_OWNER":
        raise HTTPException(status_code=403, detail="Only admins can update tenant info")
    
    tenant_id = current_user.tenant_id
    
    # Get tenant
    stmt = select(TenantConfig).where(TenantConfig.tenant_id == tenant_id)
    result = await db.execute(stmt)
    tenant = result.scalars().first()
    
    if not tenant:
        raise HTTPException(status_code=404, detail="Tenant not found")
    
    # Update allowed fields
    if "tax_id" in updates:
        tenant.tax_id = updates["tax_id"]
    if "primary_domain" in updates:
        tenant.primary_domain = updates["primary_domain"]
    if "region" in updates:
        tenant.region = updates["region"]
    if "name" in updates:
        tenant.name = updates["name"]
    if "status" in updates:
        tenant.is_active = (updates["status"] == "ACTIVE")
    if "is_active" in updates:
        tenant.is_active = bool(updates["is_active"])
    
    await db.commit()
    
    return {"message": "Tenant information updated successfully"}
