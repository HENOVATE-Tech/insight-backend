
from fastapi import APIRouter, Depends, HTTPException, Body
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update, delete
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
from datetime import datetime

from infrastructure.database.session import get_db
from domains.governance.models import SystemPolicy, TenantCapacityPlan, TenantFeatureFlags, TenantConfig
from domains.governance.models import UserAccount
from app.core.dependencies import get_current_user
from rbac.dependencies import require_role # Assuming this dependency exists

router = APIRouter(prefix="/control-plane", tags=["Control Plane"])

# --- Schemas ---
class PolicyCreate(BaseModel):
    policy_key: str
    policy_type: str
    policy_value: Dict[str, Any]
    tenant_id: Optional[str] = None

class FeatureFlagUpdate(BaseModel):
    feature_key: str
    is_enabled: bool
    properties: Optional[Dict[str, Any]] = {}

class CapacityOverride(BaseModel):
    max_users: Optional[int] = None
    max_storage_gb: Optional[int] = None
    max_api_rps: Optional[int] = None
    max_ingest_tps: Optional[int] = None
    tier_level: Optional[str] = None

# --- Endpoints ---

@router.post("/policies")
async def create_policy(
    policy: PolicyCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Create or Update a System Policy (Zero-Code Rule Injection).
    Requires SUPER_ADMIN or equivalent.
    """
    # Authorization Code (TODO: Check for specific permission)
    if user.role != "SUPER_ADMIN":
         raise HTTPException(status_code=403, detail="Access denied")

    # Check if exists
    stmt = select(SystemPolicy).where(
        SystemPolicy.policy_key == policy.policy_key,
        SystemPolicy.tenant_id == policy.tenant_id
    )
    result = await db.execute(stmt)
    existing = result.scalars().first()

    if existing:
        existing.policy_value = policy.policy_value
        existing.policy_type = policy.policy_type
        existing.updated_at = datetime.utcnow()
    else:
        new_policy = SystemPolicy(
            policy_key=policy.policy_key,
            policy_type=policy.policy_type,
            policy_value=policy.policy_value,
            tenant_id=policy.tenant_id,
            created_by=user.user_id
        )
        db.add(new_policy)

    await db.commit()
    return {"status": "success", "action": "updated" if existing else "created"}

@router.get("/policies")
async def list_policies(
    tenant_id: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    if user.role != "SUPER_ADMIN":
         raise HTTPException(status_code=403, detail="Access denied")

    stmt = select(SystemPolicy)
    if tenant_id:
        stmt = stmt.where(SystemPolicy.tenant_id == tenant_id)
        
    result = await db.execute(stmt)
    return result.scalars().all()

@router.put("/tenants/{tenant_id}/capacity")
async def override_capacity(
    tenant_id: str,
    override: CapacityOverride,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Dynamically override a tenant's capacity tiers without code deploy.
    """
    if user.role != "SUPER_ADMIN":
         raise HTTPException(status_code=403, detail="Access denied")

    stmt = select(TenantCapacityPlan).where(TenantCapacityPlan.tenant_id == tenant_id)
    result = await db.execute(stmt)
    plan = result.scalars().first()
    
    if not plan:
        # Auto-create if missing
        plan = TenantCapacityPlan(tenant_id=tenant_id)
        db.add(plan)
    
    if override.max_users is not None: plan.max_users = override.max_users
    if override.max_storage_gb is not None: plan.max_storage_gb = override.max_storage_gb
    if override.max_api_rps is not None: plan.max_api_rps = override.max_api_rps
    if override.max_ingest_tps is not None: plan.max_ingest_tps = override.max_ingest_tps
    if override.tier_level is not None: plan.tier_level = override.tier_level
    
    plan.updated_at = datetime.utcnow()
    await db.commit()
    return plan

@router.put("/tenants/{tenant_id}/features/{feature_key}")
async def toggle_feature(
    tenant_id: str,
    feature_key: str,
    update_data: FeatureFlagUpdate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Enable/Disable specific subsystem features for a tenant.
    """
    if user.role != "SUPER_ADMIN":
         raise HTTPException(status_code=403, detail="Access denied")

    stmt = select(TenantFeatureFlags).where(
        TenantFeatureFlags.tenant_id == tenant_id,
        TenantFeatureFlags.feature_key == feature_key
    )
    result = await db.execute(stmt)
    flag = result.scalars().first()
    
    if flag:
        flag.is_enabled = update_data.is_enabled
        flag.properties = update_data.properties
    else:
        flag = TenantFeatureFlags(
            tenant_id=tenant_id,
            feature_key=feature_key,
            is_enabled=update_data.is_enabled,
            properties=update_data.properties
        )
        db.add(flag)
    
    await db.commit()
    return flag

@router.post("/emergency/panic")
async def trigger_panic_mode(
    scope: str = Body(..., embed=True), # GLOBAL, TENANT:x
    reason: str = Body(..., embed=True),
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    The Big Red Button.
    """
    if user.role != "SUPER_ADMIN":
         raise HTTPException(status_code=403, detail="Access denied")
    
    # Implementation: Set a high-priority SystemPolicy or Redis key
    # For now, we store it as a policy
    policy = SystemPolicy(
        policy_key="KILL_SWITCH",
        policy_type="EMERGENCY",
        tenant_id=None if scope == "GLOBAL" else scope.split(":")[1],
        policy_value={"active": True, "reason": reason, "triggered_by": user.email},
        created_by=user.user_id
    )
    db.add(policy)
    await db.commit()
    
    return {"status": "PANIC_MODE_ACTIVATED", "scope": scope}
