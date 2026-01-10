
from typing import Dict, Any, Optional
from rbac.roles import Role, Permission
from fastapi import HTTPException

# INI Specification: Tenant Tiers and Limits
TIER_LIMITS = {
    "TIER_1": {
        "api_rate_limit": 100, # req/min
        "max_users": 5,
        "storage_gb": 10,
        "retention_days": 30
    },
    "TIER_2": {
        "api_rate_limit": 500,
        "max_users": 20,
        "storage_gb": 100,
        "retention_days": 90
    },
    "TIER_3": {
        "api_rate_limit": 2000,
        "max_users": 100,
        "storage_gb": 1000,
        "retention_days": 365
    },
    "TIER_4": {
        "api_rate_limit": 10000, # Effectively unlimited/custom
        "max_users": 10000,
        "storage_gb": 10000,
        "retention_days": 2555 # 7 years
    }
}

class RBACEnforcer:
    @staticmethod
    def check_permission(user_role: str, required_permission: Permission) -> bool:
        """
        Check if a user role has the specific permission.
        """
        # Super Admin bypass
        if user_role == Role.SUPER_ADMIN:
            return True
            
        from rbac.roles import ROLE_PERMISSIONS
        perms = ROLE_PERMISSIONS.get(user_role, set())
        return required_permission in perms

    @staticmethod
    def assert_permission(user_role: str, required_permission: Permission):
        if not RBACEnforcer.check_permission(user_role, required_permission):
            raise HTTPException(
                status_code=403, 
                detail=f"Permission denied. Required: {required_permission}"
            )

    @staticmethod
    async def get_tier_limits(tenant_id: str, db: AsyncSession) -> Dict[str, Any]:
        """
        Get the resource limits for a specific tenant tier.
        DYNAMIC: Fetches from PolicyEngine (DB/Cache).
        """
        from domains.governance.engine import PolicyEngine
        return await PolicyEngine.get_tenant_limits(tenant_id, db)

    @staticmethod
    async def check_usage_limit(
        tenant_id: str, 
        metric_category: str, 
        metric_name: str, 
        current_usage: int,
        db: AsyncSession
    ) -> bool:
        """
        Check if current usage exceeds tier limits.
        """
        limits = await RBACEnforcer.get_tier_limits(tenant_id, db)
        
        limit_value = None
        if metric_category:
            category_limits = limits.get(metric_category, {})
            # Handle dictionary or object if fetched from DB model vs raw dict
            if isinstance(category_limits, dict):
                limit_value = category_limits.get(metric_name)
        else:
            limit_value = limits.get(metric_name)
        
        if limit_value is None or limit_value == -1:
            return True # Unlimited
            
        return current_usage < limit_value
