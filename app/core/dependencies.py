from fastapi import Depends, HTTPException, Security, status
from fastapi.security import OAuth2PasswordBearer, APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from jose import JWTError
from infrastructure.database.session import get_db
from app.core.models import UserAccount, TenantConfig, ApiCredential, AuditLog
from app.core.security import decode_token
from app.core.supabase import verify_supabase_token
from uuid import uuid4
from datetime import datetime

# Schemes
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/v1/auth/login")
api_key_header = APIKeyHeader(name="X-API-KEY", auto_error=False)

# --- 1. Identity & Auth ---
async def get_current_user(token: str = Depends(oauth2_scheme), db: AsyncSession = Depends(get_db)) -> UserAccount:
    # 1. Try local JWT (Custom Auth)
    payload = decode_token(token)
    
    # 2. If local fails, try Supabase JWT
    if not payload:
        payload = verify_supabase_token(token)
        
    if not payload:
        raise HTTPException(status_code=401, detail="Invalid Authentication Token")
    
    # Resolve User ID from payload
    # Supabase uses 'sub' (UUID), custom might use 'sub' as custom_id or user_id
    id_from_token = payload.get("sub")
    email_from_token = payload.get("email")
    
    # Look up user
    # First try by user_id
    user = await db.get(UserAccount, id_from_token)
    
    # If not found, try by email (especially for Supabase users who might not be synced yet via ID)
    if not user and email_from_token:
        result = await db.execute(select(UserAccount).where(UserAccount.email == email_from_token))
        user = result.scalars().first()
        
    # If still not found, try by custom_id (legacy/internal ID)
    if not user and id_from_token:
        result = await db.execute(select(UserAccount).where(UserAccount.custom_id == id_from_token))
        user = result.scalars().first()

    if not user:
        raise HTTPException(status_code=401, detail="User accounts not synced with master auth record.")
        
    return user

async def get_current_active_user(user: UserAccount = Depends(get_current_user)) -> UserAccount:
    # Future: Check user.is_active here
    return user

# --- 2. Security (API Keys) ---
async def verify_source_api_key(
    api_key: str = Security(api_key_header), 
    db: AsyncSession = Depends(get_db)
) -> ApiCredential:
    """
    Validates Machine-to-Machine requests for Ingestion.
    Resolves Key -> Source -> Tenant.
    """
    if not api_key:
        raise HTTPException(status_code=403, detail="Missing X-API-KEY header")
        
    # Query Credential
    result = await db.execute(select(ApiCredential).where(ApiCredential.key_value == api_key, ApiCredential.is_active == True))
    credential = result.scalars().first()
    
    if not credential:
        raise HTTPException(status_code=403, detail="Invalid or Revoked API Key")
        
    # Future: Update last_used_at here
    return credential

# --- 3. RBAC (Role Based Access Control) ---
# --- 3. RBAC (Role Based Access Control) ---
from rbac.roles import Permission, get_role_permissions

class PermissionChecker:
    def __init__(self, required_permission: Permission):
        self.required_permission = required_permission

    async def __call__(self, user: UserAccount = Depends(get_current_active_user)):
        # 1. Get User Permissions
        user_perms = get_role_permissions(user.role)
        
        # 2. Check if required permission exists
        if self.required_permission not in user_perms:
             # Log attempt for security
             with open("permission_debug.log", "a") as f:
                 f.write(f"DENIED: User={user.email}, Role={user.role}, Required={self.required_permission}\n")
                 f.write(f"UserPerms={user_perms}\n")
             
             raise HTTPException(
                 status_code=403, 
                 detail=f"Access Denied: Requires permission {self.required_permission}"
             )
        
        return user

def requires_permission(permission: Permission):
    """Dependency wrapper for cleaner API usage"""
    return Depends(PermissionChecker(permission))

# --- 4. Governance (Capability Gating) ---
class CapabilityChecker:
    def __init__(self, capability: str):
        self.feature = capability

    async def __call__(self, user: UserAccount = Depends(get_current_active_user), db: AsyncSession = Depends(get_db)):
        # 1. Fetch Tenant Config
        tenant = await db.get(TenantConfig, user.tenant_id)
        if not tenant:
            raise HTTPException(status_code=404, detail="Tenant Configuration Missing")
            
        # 2. Check JSON Capabilities
        # Structure: {"can_export": true, "can_ingest": false}
        caps = tenant.capabilities or {}
        if not caps.get(self.feature, False):
             raise HTTPException(
                 status_code=403, 
                 detail=f"Feature '{self.feature}' is disabled for this tenant."
             )
        return user

# --- 5. Audit Logging Helper ---
async def log_audit_action(db: AsyncSession, user_id: str, tenant_id: str, action: str, details: dict = None):
    """
    Writes to the Immutable Audit Log.
    """
    log_entry = AuditLog(
        log_id=str(uuid4()),
        tenant_id=tenant_id,
        user_id=user_id,
        action=action,
        details=details or {},
        created_at=datetime.utcnow()
    )
    db.add(log_entry)
    # Note: Commit should happen in the caller or background task
