
from fastapi import Depends, HTTPException
from app.core.models import UserAccount
from app.core.dependencies import get_current_user
from rbac.roles import Permission
from rbac.enforcement import RBACEnforcer
from functools import wraps

class RequirePermission:
    def __init__(self, permission: Permission):
        self.permission = permission

    async def __call__(self, user: UserAccount = Depends(get_current_user)):
        # Role is stored in standard user model fields, e.g. user.role
        # Assuming UserAccount has a 'role' field. 
        # If the legacy system uses a different field, we map it here.
        user_role = getattr(user, "role", "VIEWER") 
        
        RBACEnforcer.assert_permission(user_role, self.permission)
        return user

def require_role(allowed_roles: list[str]):
    def dependency(user: UserAccount = Depends(get_current_user)):
        user_role = getattr(user, "role", None)
        if user_role not in allowed_roles:
             raise HTTPException(status_code=403, detail="Role not authorized")
        return user
    return dependency
