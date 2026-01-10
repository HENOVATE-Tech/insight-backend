
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from typing import Dict, Any, Optional
import json
import logging

from domains.governance.models import TenantConfig, TenantCapacityPlan, TenantFeatureFlags, SystemPolicy
from infrastructure.redis.client import RedisClient # Assuming we have this
# Fallback defaults to ensure system works before DB is populated
# from configs.capacity_plans import DEFAULT_TIERS # Removed: Not implemented yet

logger = logging.getLogger(__name__)

class PolicyEngine:
    """
    The Single Source of Truth for System Behavior.
    Replaces hardcoded logic with DB + Cache lookups.
    """
    
    @staticmethod
    async def get_tenant_limits(tenant_id: str, db: AsyncSession) -> Dict[str, Any]:
        """
        Get effective limits for a tenant.
        Priority:
        1. Redis Cache (Hot)
        2. Tenant Specific Override (DB)
        3. Tenant Tier Plan (DB)
        4. Hardcoded Default (Safety)
        """
        # 1. Try Cache (TODO: Implement Redis Fetch)
        # cache_key = f"policy:limits:{tenant_id}"
        # cached = await RedisClient.get(cache_key)
        # if cached: return json.loads(cached)

        # 2. Fetch from DB
        stmt = select(TenantCapacityPlan).where(TenantCapacityPlan.tenant_id == tenant_id)
        result = await db.execute(stmt)
        plan = result.scalars().first()
        
        if plan:
            # Construct limits object
            limits = {
                "max_users": plan.max_users,
                "storage_gb": plan.max_storage_gb,
                "api": {
                    "rps": plan.max_api_rps,
                    "burst": plan.max_api_rps * 2 # Simple multiplier or add to model
                },
                "ingestion": {
                    "tps": plan.max_ingest_tps
                },
                "tier": plan.tier_level
            }
            # Check for generic policy overrides (SystemPolicy table) if needed
            return limits

        # 3. Fallback to Default (L1)
        # In a real scenario, we might return a minimal safe plan
        return {
            "max_users": 5, 
            "tier": "L1_ESSENTIAL",
            "api": {"rps": 10}
        }

    @staticmethod
    async def get_feature_flags(tenant_id: str, db: AsyncSession) -> Dict[str, bool]:
        """
        Get all active feature flags for a tenant.
        Zero-code way to enable/disable AI, advanced cleaning, etc.
        """
        stmt = select(TenantFeatureFlags).where(
            TenantFeatureFlags.tenant_id == tenant_id,
            TenantFeatureFlags.is_enabled == True
        )
        result = await db.execute(stmt)
        flags = result.scalars().all()
        
        return {f.feature_key: f.properties for f in flags}

    @staticmethod
    async def check_policy(tenant_id: str, policy_key: str, context: Dict[str, Any], db: AsyncSession) -> bool:
        """
        Evaluate a dynamic policy (e.g., "Ingest if amount < 1M")
        This supports the 'JSON-Logic' requirement.
        """
        # 1. Fetch Policy Rule from DB
        stmt = select(SystemPolicy).where(
            SystemPolicy.tenant_id == tenant_id,
            SystemPolicy.policy_key == policy_key,
            SystemPolicy.is_active == True
        )
        result = await db.execute(stmt)
        policy = result.scalars().first()
        
        if not policy:
            # Check Global Policy
            stmt_global = select(SystemPolicy).where(
                SystemPolicy.tenant_id == None,
                SystemPolicy.policy_key == policy_key,
                SystemPolicy.is_active == True
            )
            result_global = await db.execute(stmt_global)
            policy = result_global.scalars().first()

        if not policy:
            return True # Default allow if no policy exists (Restriction policies should be default-deny in logic)

        # 2. Evaluate Logic (Placeholder for json-logic)
        # rule = policy.policy_value
        # return json_logic.apply(rule, context)
        
        return True # Placeholder

    @staticmethod
    async def is_kill_switch_active(subsystem: str, db: AsyncSession) -> bool:
        """
        Check if a global Kill Switch is active for a subsystem.
        """
        stmt = select(SystemPolicy).where(
            SystemPolicy.policy_key == "KILL_SWITCH",
            SystemPolicy.policy_type == "EMERGENCY"
        )
        result = await db.execute(stmt)
        switches = result.scalars().all()
        
        for sw in switches:
            if sw.policy_value.get("target") == subsystem and sw.policy_value.get("active") == True:
                return True
        return False
