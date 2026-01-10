from fastapi import APIRouter, Depends, HTTPException, Body, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, update
from typing import List
from datetime import datetime, timedelta

from app.core.security import verify_password, create_access_token, get_password_hash
from app.core.dependencies import get_current_user, log_audit_action
from infrastructure.database.base import Base 
from infrastructure.database.session import get_db
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import Column, String, Boolean, DateTime, ForeignKey, Integer, Float
from uuid import uuid4
from datetime import datetime

from domains.governance.models import UserAccount, TenantConfig, Subscription
from domains.governance.schemas import UserCreate, UserResponse, UserLogin, Token, UserUpdate
from app.core.rate_limit import limiter
from app.core.dependencies import requires_permission
from rbac.roles import Permission
import logging

logger = logging.getLogger(__name__)

router = APIRouter()

# --- Auth Endpoints ---
# @router.post("/auth/login", response_model=Token)
# @limiter.limit("10/minute")
# async def login(
#     request: Request,
#     payload: UserLogin,
#     db: AsyncSession = Depends(get_db)
# ):
#     try:
#         # 1. Check if user exists (Generic or Custom ID)
#         # Explicit select to avoid AmbiguousColumnError
#         stmt = select(
#             UserAccount.user_id, 
#             UserAccount.tenant_id, 
#             UserAccount.email, 
#             UserAccount.password_hash, 
#             UserAccount.is_active, 
#             UserAccount.role,
#             UserAccount.custom_id,
#             UserAccount.name
#         ).where(UserAccount.email == payload.email)
#         result = await db.execute(stmt)
#         user = result.first() # Tuple result
# 
#         if not user:
#             # Check custom ID (e.g. staff_001)
#             stmt_custom = select(
#                 UserAccount.user_id, 
#                 UserAccount.tenant_id, 
#                 UserAccount.email, 
#                 UserAccount.password_hash, 
#                 UserAccount.is_active, 
#                 UserAccount.role,
#                 UserAccount.custom_id,
#                 UserAccount.name
#             ).where(UserAccount.custom_id == payload.email)
#             result_custom = await db.execute(stmt_custom)
#             user = result_custom.first()
# 
#         if not user or not verify_password(payload.password, user.password_hash):
#             raise HTTPException(status_code=401, detail="Invalid credentials")
# 
#         if not user.is_active:
#             raise HTTPException(status_code=403, detail="Account is inactive")
# 
#         # 2. Update Last Login (Need to fetch ORM object for update or use update stmt)
#         # Using UPDATE statement for efficiency and to avoid ORM ambiguity
#         await db.execute(
#             update(UserAccount)
#             .where(UserAccount.user_id == user.user_id)
#             .values(last_login=datetime.utcnow())
#         )
#         await db.commit()
# 
#         # 3. Generate Token
#         access_token_expires = timedelta(days=30) if payload.remember_me else timedelta(minutes=60)
#         access_token = create_access_token(
#             data={"sub": user.user_id, "email": user.email, "tenant_id": user.tenant_id},
#             expires_delta=access_token_expires
#         )
#         
#         # 4. Log Audit
#         await log_audit_action(db, user.user_id, user.tenant_id, "LOGIN", {"ip": request.client.host if request.client else "unknown"}) 
# 
#         return {"access_token": access_token, "token_type": "bearer"}
#     except HTTPException:
#         raise
#     except Exception as e:
#         logger.error("Login Error: %s", str(e), exc_info=True)
#         raise HTTPException(status_code=500, detail="Internal Server Error")

# @router.post("/auth/register")
# @limiter.limit("5/minute")
# async def register(
#     request: Request,
#     payload: UserCreate,
#     db: AsyncSession = Depends(get_db)
# ):
#     try:
#         # 1. Check existing user
#         stmt = select(UserAccount).where(UserAccount.email == payload.email)
#         result = await db.execute(stmt)
#         if result.scalars().first():
#             raise HTTPException(status_code=400, detail="Email already registered")
# 
#         # 2. Check/Create Tenant
#         stmt_tenant = select(TenantConfig).where(TenantConfig.tenant_id == payload.tenant_id)
#         result_tenant = await db.execute(stmt_tenant)
#         tenant = result_tenant.scalars().first()
# 
#         if not tenant:
#             tenant = TenantConfig(
#                 tenant_id=payload.tenant_id,
#                 name=payload.company_name,
#                 region="US-East", # Default
#                 sector=payload.sector,
#                 is_active=True,
#                 created_at=datetime.utcnow()
#             )
#             db.add(tenant)
#             # Create default subscription
#             sub = Subscription(
#                 subscription_id=str(uuid4()),
#                 tenant_id=payload.tenant_id,
#                 plan_id="free_tier",
#                 status="active",
#                 created_at=datetime.utcnow()
#             )
#             db.add(sub)
#         
#         # 3. Create User
#         uid = str(uuid4())
#         user = UserAccount(
#             user_id=uid,
#             tenant_id=payload.tenant_id,
#             email=payload.email,
#             password_hash=get_password_hash(payload.password),
#             name=payload.name,
#             role=payload.role,
#             phone=payload.phone,
#             job_title=payload.job_title,
#             department=payload.department,
#             is_active=True,
#             created_at=datetime.utcnow()
#         )
#         db.add(user)
#         
#         await db.commit()
#         
#         # 4. Token
#         access_token = create_access_token(
#             data={"sub": user.user_id, "email": user.email, "tenant_id": user.tenant_id}
#         )
#         
#         await log_audit_action(db, user.user_id, user.tenant_id, "REGISTER", {"method": "email"})
#         
#         return {"access_token": access_token, "token_type": "bearer"}
#     except Exception as e:
#         await db.rollback()
#         logger.error("Registration Error: %s", str(e), exc_info=True)
#         raise HTTPException(status_code=500, detail="Internal Server Error")


# @router.get("/auth/me", response_model=UserResponse)
# async def read_users_me(current_user: UserAccount = Depends(get_current_user)):
#     return current_user

# @router.put("/auth/me", response_model=UserResponse)
# async def update_profile(
#     updates: UserUpdate,
#     db: AsyncSession = Depends(get_db),
#     current_user: UserAccount = Depends(get_current_user)
# ):
#     if updates.name: current_user.name = updates.name
#     if updates.phone: current_user.phone = updates.phone
#     if updates.job_title: current_user.job_title = updates.job_title
#     if updates.department: current_user.department = updates.department
#     
#     await db.commit()
#     await db.refresh(current_user)
#     return current_user


# --- Tenant Endpoints (Migrated from tenant.py) ---
@router.get("/tenant/info")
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
    
    # Get all users for the list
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

@router.put("/tenant/info")
async def update_tenant_info(
    updates: dict,
    current_user: UserAccount = requires_permission(Permission.MANAGE_SUBSCRIPTION),
    db: AsyncSession = Depends(get_db)
):
    """
    Update tenant information (Org Owner only)
    """
    # if current_user.role != "ADMIN":
    #    raise HTTPException(status_code=403, detail="Only admins can update tenant info")
    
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
    
    await db.commit()
    
    return {"message": "Tenant information updated successfully"}
