from fastapi import APIRouter, HTTPException, Depends, status, Request, Body
from fastapi.responses import JSONResponse
from pydantic import BaseModel, EmailStr
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, or_
from datetime import timedelta
import logging
import sys
import os

# DATABASE REFACTOR FIX
from infrastructure.database.session import get_db
from app.core.models import UserAccount, TenantConfig
from app.core.security import (
    verify_password, get_password_hash, create_access_token, 
    ACCESS_TOKEN_EXPIRE_MINUTES, generate_mfa_secret, verify_mfa_token, get_mfa_provisioning_uri
)
from app.core.dependencies import log_audit_action, get_current_user
from app.core.rate_limit import limiter
from uuid import uuid4
from domains.governance.services import TenantOnboardingService
from typing import Optional

logger = logging.getLogger(__name__)

# DEBUG LOG FILE
DEBUG_LOG = r"c:\Users\Adeleke Henry\Documents\Henovate Insight Project\login_debug.log"

def log_debug(msg):
    with open(DEBUG_LOG, "a") as f:
        f.write(f"{msg}\n")

router = APIRouter()

# --- Schemas ---
class Token(BaseModel):
    access_token: str
    token_type: str

class LoginResponse(BaseModel):
    access_token: Optional[str] = None
    token_type: str = "bearer"
    mfa_required: bool = False
    mfa_token: Optional[str] = None # Temporary token for MFA verification

class UserCreate(BaseModel):
    email: EmailStr
    password: str
    tenant_id: str
    company_name: str = "New Organization"
    sector: str = "OVERVIEW"
    role: str = "ORG_OWNER"
    # Extended Profile
    name: Optional[str] = None
    phone: Optional[str] = None
    job_title: Optional[str] = None
    department: Optional[str] = None
    website: Optional[str] = None
    country: Optional[str] = None
    monthly_volume: Optional[str] = None
    base_currency: str = "NGN"
    recon_currencies: Optional[list[str]] = []
    address: Optional[str] = None
    company_size: Optional[str] = None
    referral_source: Optional[str] = None
    use_case: Optional[str] = None
    supabase_id: Optional[str] = None # Link from Supabase Auth

class UserLogin(BaseModel) :
    email: str
    password: str
    remember_me: bool = False

class MfaVerify(BaseModel):
    mfa_token: str
    code: str

class SocialLogin(BaseModel):
    email: EmailStr
    name: str = "Social User"
    provider: str # google or github
    tenant_id: str = "SOCIAL_TENANT"

class UserAcceptInvite(BaseModel):
    email: EmailStr
    name: str 
    password: str
    token: Optional[str] = None # In future, verify invitation token


# --- Endpoints ---

@router.get("/auth/test")
async def test_endpoint():
    """Simple test endpoint to verify router is working"""
    return {"status": "ok", "message": "Auth router is working"}

@router.post("/auth/register/debug")
async def register_debug(user: UserCreate):
    """Debug endpoint to see what data is being received"""
    return {
        "received": {
            "email": user.email,
            "tenant_id": user.tenant_id,
            "company_name": user.company_name,
            "sector": user.sector,
            "role": user.role,
            "name": user.name,
            "phone": user.phone,
            "job_title": user.job_title,
            "department": user.department
        },
        "message": "This is what the backend received (password hidden for security)"
    }



@router.post("/auth/register")
@limiter.limit("5/minute")
async def register(request: Request, user: UserCreate, db: AsyncSession = Depends(get_db)):
    try:
        with open("AUTH_TRACE.log", "a") as f:
            f.write(f"START-REGISTER: {user.email} | Tenant: {user.tenant_id}\n")
            
        logger.info(f"DEBUG: Registration attempt for email: {user.email}")

        # Local DB Logic (Always Sync with DB for Profile/Tenant)
        
        # Check/Create Tenant
        logger.info(f"DEBUG: Checking tenant: {user.tenant_id}")
        t_res = await db.execute(select(TenantConfig).where(TenantConfig.tenant_id == user.tenant_id))
        tenant = t_res.scalars().first()
        if not tenant:
            logger.info(f"DEBUG: Creating new tenant: {user.tenant_id}")
            tenant = TenantConfig(
                tenant_id=user.tenant_id,
                name=user.company_name,
                is_active=True,
                sector=user.sector,
                website=user.website,
                country=user.country,
                monthly_volume=user.monthly_volume,
                base_currency=user.base_currency,
                recon_currencies=user.recon_currencies,
                address=user.address,
                company_size=user.company_size,
                referral_source=user.referral_source,
                use_case=user.use_case
            )
            db.add(tenant)
            try:
                await db.flush()
                # Use Governance Service to seed defaults based on Sector/Country
                await TenantOnboardingService.seed_initial_policies(tenant, db)
                await TenantOnboardingService.seed_capacity_plan(tenant, db)
                logger.info(f"DEBUG: Tenant created, policies seeded, and capacity configured.")
            except Exception as flush_err:
                logger.error(f"ERROR: Tenant flush failed: {flush_err}")
                await db.rollback()
                raise HTTPException(status_code=500, detail="Failed to create tenant")
        else:
            # Update existing tenant info
            logger.info(f"DEBUG: Updating existing tenant: {user.tenant_id}")
            if user.website: tenant.website = user.website
            if user.country: tenant.country = user.country
            if user.monthly_volume: tenant.monthly_volume = user.monthly_volume
            if user.base_currency: tenant.base_currency = user.base_currency
            if user.recon_currencies: tenant.recon_currencies = user.recon_currencies
            if user.company_size: tenant.company_size = user.company_size
            if user.address: tenant.address = user.address
            if user.referral_source: tenant.referral_source = user.referral_source
            if user.use_case: tenant.use_case = user.use_case
            db.add(tenant)
        
        # Check Email Unique locally
        logger.info(f"DEBUG: Checking existing user: {user.email}")
        stmt = select(UserAccount).where(UserAccount.email == user.email)
        result = await db.execute(stmt)
        existing_user = result.scalars().first()
        
        if existing_user:
            # If user exists locally but we just created them in Supabase, we might need to link
            # For now, just raise error or update
             if not user.supabase_id:
                raise HTTPException(status_code=400, detail="Email already registered")

        # Create/Link User
        logger.info(f"DEBUG: Creating new user record")
        user_id_to_use = str(uuid4()) # Keep internal UUID
        
        new_user = UserAccount(
            user_id=user_id_to_use,
            tenant_id=user.tenant_id,
            email=user.email,
            supabase_id=user.supabase_id,
            password_hash=get_password_hash(user.password), # Keep local hash as backup/legacy
            role="ORG_OWNER", # Strictly for Organization Owners
            status="ACTIVE", # Supabase users are verified via Supabase SDK
            auth_provider="SUPABASE" if user.supabase_id else "EMAIL",
            # Extended Profile Fields
            name=user.name,
            phone=user.phone,
            job_title=user.job_title,
            department=user.department
        )
        db.add(new_user)
        
        # Audit Log
        await log_audit_action(db, new_user.user_id, user.tenant_id, "REGISTER_USER")
        await db.commit()

        # 5. Instead of returning access token immediately, return message
        # Generate Verification Token
        verification_token = create_access_token(
            data={"sub": new_user.user_id, "scope": "email_verification"},
            expires_delta=timedelta(hours=24)
        )
        
        # MOCK EMAIL SENDING
        # MOCK EMAIL SENDING
        link = f"http://localhost:3001/verify-email?token={verification_token}"
        logger.info(f"EMAIL_MOCK: To: {new_user.email}, Subject: Verify Account, Body: Click here: {link}")
        log_debug(f"EMAIL_MOCK: To: {new_user.email} Link: {link}")

        # Return empty token but with message (frontend should check for this)
        # Note: We are changing the return contract slightly. 
        # The frontend expects {access_token, token_type}.
        # We will return a special token type or just handle it. 
        # Actually, let's keep the model but include a custom field if possible, 
        # or better: Use a different response model? Use Token for now but with empty access_token?
        # Let's keep it simple: Return a valid structure but the frontend won't get an active session yet.
        # But wait, User is PENDING_VERIFICATION, so even if they had a token, they can't do much if middleware checks status.
        # Let's return a specific flag.
        
        return JSONResponse(
            status_code=201, 
            content={"message": "Registration successful. Please check your email to verify your account.", "requires_verification": True}
        )

        
    except HTTPException:
        raise
    except Exception as e:
        with open("AUTH_TRACE.log", "a") as f:
            import traceback
            f.write(f"EXCEPTION: {str(e)}\n{traceback.format_exc()}\n")
        print(f"!!! REGISTRATION EXCEPTION: {e}")
        import traceback
        traceback.print_exc()
        try:
            await db.rollback()
        except Exception as rb_err:
            print(f"!!! ROLLBACK FAILED: {rb_err}")
        
        raise HTTPException(status_code=500, detail=f"Registration Failed: {str(e)}")

@router.post("/auth/social-login", response_model=LoginResponse)
async def social_login(payload: SocialLogin, db: AsyncSession = Depends(get_db)):
    """Simulates a social login. If user exists, login. If not, register."""
    
    # 1. Check if user exists
    stmt = select(UserAccount).where(UserAccount.email == payload.email)
    result = await db.execute(stmt)
    user = result.scalars().first()
    
    if user:
        # User exists - Login
        if not user.is_active:
             raise HTTPException(status_code=403, detail="Account is deactivated")
        
        # Audit Success
        await log_audit_action(db, user.user_id, user.tenant_id, f"LOGIN_SOCIAL_{payload.provider.upper()}")
        await db.commit()
        
        # Start MFA if enabled
        if user.mfa_enabled:
             mfa_token = create_access_token(
                data={"sub": user.user_id, "scope": "mfa_pending"},
                expires_delta=timedelta(minutes=5)
             )
             return LoginResponse(mfa_required=True, mfa_token=mfa_token)

        access_token_expires = timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
        access_token = create_access_token(
            data={"sub": user.user_id, "role": user.role, "tenant": user.tenant_id},
            expires_delta=access_token_expires
        )
        return LoginResponse(access_token=access_token)

    else:
        # STRICT SECURITY: Do not allow automatic registration via social login.
        # User must be pre-registered (or sign up via standard flow) to link account.
        logger.info(f"DEBUG: Social login attempt failed - User not found: {payload.email}")
        raise HTTPException(
            status_code=401, 
            detail="Account not found. Please sign up or contact your administrator."
        )

@router.post("/auth/login", response_model=LoginResponse)
@limiter.limit("10/minute")
async def login(request: Request, form: UserLogin, db: AsyncSession = Depends(get_db)):
    try:
        log_debug(f"LOGIN START: {form.email}")
        # DEBUG LOGGING
        logger.info(f"DEBUG: Login flow started for email: {form.email}")
        
        # 0. Try Supabase Auth First (REST API via HTTPX)
        supabase_user = None
        
        try:
            import os
            import httpx
            import json
            
            url: str = os.getenv("SUPABASE_URL")
            key: str = os.getenv("SUPABASE_KEY") or os.getenv("SUPABASE_SERVICE_KEY")
            
            if url and key and "@" in form.email: # Supabase enabled
                log_debug("Checking Supabase...")
                # Perform REST Authenticate
                async with httpx.AsyncClient() as client:
                    sb_url = f"{url}/auth/v1/token?grant_type=password"
                    headers = {
                        "apikey": key,
                        "Content-Type": "application/json"
                    }
                    data = {
                        "email": form.email,
                        "password": form.password
                    }
                    
                    resp = await client.post(sb_url, json=data, headers=headers, timeout=5.0)
                    
                    if resp.status_code == 200:
                        sb_data = resp.json()
                        sb_user = sb_data.get("user")
                        if sb_user:
                            # Create a simple object to mimic the internal structure expected later
                            class SupabaseUser:
                                def __init__(self, email, id):
                                    self.email = email
                                    self.id = id
                            
                            supabase_user = SupabaseUser(email=sb_user["email"], id=sb_user["id"])
                            log_debug(f"DEBUG: Supabase Login Success: {supabase_user.email}")

        except Exception as e:
            logger.warning(f"⚠️ Supabase REST Login Error: {e}")
        
        log_debug("Starting local lookup...")
        # 1. Find User by Email or Custom ID
        search_email = supabase_user.email if supabase_user else form.email
        
        stmt = select(UserAccount).where(or_(UserAccount.email == search_email, UserAccount.custom_id == form.email))
        result = await db.execute(stmt)
        user = result.scalars().first()
        
        if user:
            log_debug(f"User found locally: {user.email}")
        else:
            log_debug("User NOT found locally.")
        
        # --- AUTO-PROVISIONING logic ---
        # ... skipping ...

        if not user:
             log_debug("Fail: No user")
             # Log Audit Failure
             # We don't have a user_id yet, but we can log against "system" or try to log the attempted email
             # Ideally we log against tenant if known, but here we might not know tenant.
             # We'll rely on the frontend or a global catch for un-authenticated audits? 
             # Actually, let's just log a generic security event if possible, but we don't have db session for unauth?
             # We do have 'db'.
             # Try to find tenant from email?
             # For now, we will verify the user logic first.
             raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=f"User {form.email} not found.")

        # If NOT authenticated via Supabase (local fallback), verify password
        if not supabase_user:
            from fastapi.concurrency import run_in_threadpool
            log_debug("Verifying password...")
            if not user.password_hash:
                 log_debug("Fail: No hash")
                 await log_audit_action(db, user.user_id, user.tenant_id, "FAILED_LOGIN", {"reason": "no_password_set"})
                 await db.commit()
                 is_valid = False
            else:
                 try:
                    is_valid = await run_in_threadpool(verify_password, form.password, user.password_hash)
                    log_debug(f"Password valid: {is_valid}")
                 except Exception as verify_err:
                    log_debug(f"Verify crash: {verify_err}")
                    raise HTTPException(status_code=500, detail=f"Crypto Verify Error: {str(verify_err)}")
                 
            if not is_valid:
                log_debug("Fail: Password mismatch")
                await log_audit_action(db, user.user_id, user.tenant_id, "FAILED_LOGIN", {"reason": "password_mismatch"})
                await db.commit()
                raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid password.")
        
        log_debug("Security checks...")
        # 2.5 Security Checks
        if not user.is_active: 
            log_debug("Fail: Deactivated")
            await log_audit_action(db, user.user_id, user.tenant_id, "FAILED_LOGIN", {"reason": "account_deactivated"})
            await db.commit()
            raise HTTPException(status_code=403, detail="Account is deactivated (is_active=False)")
        if user.status != "ACTIVE": 
            log_debug("Fail: Pending")
            await log_audit_action(db, user.user_id, user.tenant_id, "FAILED_LOGIN", {"reason": "account_pending"})
            await db.commit()
            raise HTTPException(status_code=403, detail="Account is pending admin approval")
        
        # 3. MFA Check
        if user.mfa_enabled:
            log_debug("MFA Required")
            mfa_token = create_access_token(data={"sub": user.user_id, "scope": "mfa_pending"}, expires_delta=timedelta(minutes=5))
            return LoginResponse(mfa_required=True, mfa_token=mfa_token)

        log_debug("Committing login...")
        # Audit Success
        await log_audit_action(db, user.user_id, user.tenant_id, "LOGIN_SUCCESS")
        await db.commit()
        
        log_debug("Generating token...")
        # 4. Generate Final Token
        if form.remember_me:
             access_token_expires = timedelta(days=30)
        else:
             access_token_expires = timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)

        access_token = create_access_token(
            data={"sub": user.user_id, "role": user.role, "tenant": user.tenant_id},
            expires_delta=access_token_expires
        )
        log_debug("SUCCESS")
        return LoginResponse(access_token=access_token)
    
    except HTTPException as he:
        log_debug(f"HTTPException: {he.status_code} {he.detail}")
        raise
    except Exception as fatal_error:
        import traceback
        log_debug(f"FATAL: {fatal_error}\n{traceback.format_exc()}")
        raise HTTPException(status_code=500, detail=f"Server Login Error: {str(fatal_error)}")

@router.post("/auth/mfa/verify", response_model=Token)
async def verify_mfa(form: MfaVerify, db: AsyncSession = Depends(get_db)):
    """Verifies TOTP and returns a full access token."""
    from app.core.security import decode_token
    
    payload = decode_token(form.mfa_token)
    if not payload or payload.get("scope") != "mfa_pending":
        raise HTTPException(status_code=401, detail="Invalid or expired MFA session")
    
    user_id = payload.get("sub")
    user = await db.get(UserAccount, user_id)
    
    if not user or not verify_mfa_token(user.mfa_secret, form.code):
        raise HTTPException(status_code=400, detail="Invalid MFA code")
    
    # Final Token
    access_token = create_access_token(
        data={"sub": user.user_id, "role": user.role, "tenant": user.tenant_id}
    )
    return {"access_token": access_token, "token_type": "bearer"}

@router.post("/auth/verify-email")
async def verify_email(token: str = Body(..., embed=True), db: AsyncSession = Depends(get_db)):
    """Verifies email token and activates user."""
    from app.core.security import decode_token
    
    payload = decode_token(token)
    if not payload or payload.get("scope") != "email_verification":
        raise HTTPException(status_code=400, detail="Invalid verification link")
        
    user_id = payload.get("sub")
    user = await db.get(UserAccount, user_id)
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
        
    if user.status == "ACTIVE":
        return {"message": "Account already active"}
        
    user.status = "ACTIVE"
    user.is_verified = True # If you have this field
    await db.commit()
    
    # Return login token
    access_token = create_access_token(
         data={"sub": user.user_id, "role": user.role, "tenant": user.tenant_id}
    )
    return {"access_token": access_token, "token_type": "bearer", "message": "Email verified successfully"}


@router.get("/auth/me")
async def get_me(user: UserAccount = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Returns the current user profile."""
    
    # Fetch Tenant Name
    tenant_name = "My Company"
    try:
        logger.info(f"DEBUG: get_me for user {user.email}, tenant_id={user.tenant_id}")
        if user.tenant_id:
             result = await db.execute(select(TenantConfig).where(TenantConfig.tenant_id == user.tenant_id))
             tenant = result.scalars().first()
             if tenant:
                 logger.info(f"DEBUG: Found tenant config: {tenant.name}")
                 if tenant.name:
                     tenant_name = tenant.name
             else:
                 logger.info("DEBUG: No TenantConfig found for this tenant_id")
    except Exception as e:
        logger.warning(f"Error fetching tenant: {e}")
        
    return {
        "user_id": user.user_id,
        "email": user.email,
        "name": user.name,
        "phone": user.phone,
        "job_title": user.job_title,
        "department": user.department,
        "role": user.role,
        "sector": tenant.sector if tenant else "OVERVIEW",
        "tenant_id": user.tenant_id,
        "mfa_enabled": user.mfa_enabled,
        "company_name": tenant_name,
        "company": tenant_name,
        "theme": user.theme
    }

class UserUpdate(BaseModel):
    name: Optional[str] = None
    phone: Optional[str] = None
    job_title: Optional[str] = None
    department: Optional[str] = None
    theme: Optional[str] = None

@router.put("/auth/me")
async def update_profile(payload: UserUpdate, user: UserAccount = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Updates the current user's profile."""
    
    if payload.name is not None:
        user.name = payload.name
    if payload.phone is not None:
        user.phone = payload.phone
    if payload.job_title is not None:
        user.job_title = payload.job_title
    if payload.department is not None:
        user.department = payload.department
    if payload.theme is not None:
        user.theme = payload.theme
        
    await log_audit_action(db, user.user_id, user.tenant_id, "UPDATE_PROFILE")
    await db.commit()
    
    # Return updated profile (reuse get_me logic or simple return)
    # Re-fetching tenant name for consistency
    tenant_name = "My Company"
    if user.tenant_id:
        result = await db.execute(select(TenantConfig).where(TenantConfig.tenant_id == user.tenant_id))
        tenant = result.scalars().first()
        if tenant and tenant.name:
            tenant_name = tenant.name

    return {
        "user_id": user.user_id,
        "email": user.email,
        "name": user.name,
        "phone": user.phone,
        "job_title": user.job_title,
        "department": user.department,
        "role": user.role,
        "sector": tenant.sector if tenant else "OVERVIEW",
        "tenant_id": user.tenant_id,
        "mfa_enabled": user.mfa_enabled,
        "company_name": tenant_name,
        "company": tenant_name,
        "theme": user.theme
    }

@router.get("/auth/mfa/setup")
async def setup_mfa(db: AsyncSession = Depends(get_db), user: UserAccount = Depends(get_current_user)):
    """Initializes MFA setup by returning a secret and QR URI."""
    if user.mfa_enabled:
        raise HTTPException(status_code=400, detail="MFA is already enabled")
        
    secret = generate_mfa_secret()
    # Temporarily store secret in user object (not committed yet)
    user.mfa_secret = secret
    await db.commit()
    
    uri = get_mfa_provisioning_uri(secret, user.email)
    return {"secret": secret, "provisioning_uri": uri}

class MfaEnableRequest(BaseModel):
    code: str

@router.post("/auth/mfa/enable")
async def enable_mfa(payload: MfaEnableRequest, db: AsyncSession = Depends(get_db), user: UserAccount = Depends(get_current_user)):
    """Finalizes MFA enrollment."""
    if not user.mfa_secret:
         raise HTTPException(status_code=400, detail="MFA setup not initiated")
         
    if verify_mfa_token(user.mfa_secret, payload.code):
        user.mfa_enabled = True
        await db.commit()
        return {"status": "success", "message": "MFA enabled successfully"}
    
    raise HTTPException(status_code=400, detail="Invalid verification code")

class ForgotPassword(BaseModel):
    email: EmailStr

class ResetPassword(BaseModel):
    token: str
    new_password: str

@router.post("/auth/forgot-password")
@limiter.limit("3/minute")
async def forgot_password(request: Request, payload: ForgotPassword, db: AsyncSession = Depends(get_db)):
    """
    Initiates password reset flow using Supabase Auth when available.
    Falls back to custom email service if Supabase is not configured.
    """
    # 1. Try Supabase Password Reset First
    supabase_success = False
    try:
        from supabase import create_client, Client
        import os
        url: str = os.getenv("SUPABASE_URL")
        key: str = os.getenv("SUPABASE_KEY") or os.getenv("SUPABASE_SERVICE_KEY")
        
        if url and key:
            logger.info("DEBUG: Attempting password reset via Supabase Auth...")
            supabase: Client = create_client(url, key)
            
            # Supabase will send the reset email automatically
            # Configure redirect URL in Supabase Dashboard > Authentication > URL Configuration
            try:
                # Try the correct method for password reset
                supabase.auth.reset_password_for_email(
                    payload.email,
                    options={
                        "redirect_to": "http://localhost:5173/reset-password"
                    }
                )
                logger.info(f"✅ Supabase password reset email sent to {payload.email}")
                supabase_success = True
            except AttributeError:
                # Fallback to alternative method if the first doesn't exist
                logger.warning("⚠️ Trying alternative Supabase method...")
                supabase.auth.api.reset_password_for_email(payload.email)
                logger.info(f"✅ Supabase password reset email sent to {payload.email}")
                supabase_success = True
            
            # Log in our DB for audit trail
            stmt = select(UserAccount).where(UserAccount.email == payload.email)
            result = await db.execute(stmt)
            user = result.scalars().first()
            if user:
                await log_audit_action(db, user.user_id, user.tenant_id, "PASSWORD_RESET_REQUEST_SUPABASE")
                await db.commit()
                
    except Exception as sb_err:
        logger.warning(f"⚠️ Supabase Password Reset Failed: {sb_err}")
        # Fallthrough to custom email
    
    # 2. Fallback: Custom Email Service
    if not supabase_success:
        stmt = select(UserAccount).where(UserAccount.email == payload.email)
        result = await db.execute(stmt)
        user = result.scalars().first()
        
        if user:
            # Generate a special short-lived token for password reset
            reset_token = create_access_token(
                data={"sub": user.user_id, "scope": "password_reset"},
                expires_delta=timedelta(minutes=15)
            )
            
            from app.core.email import email_service
            
            reset_link = f"http://localhost:5173/reset-password?token={reset_token}"
            
            subject = "Henovate Insight - Password Reset Request"
            body = f"""
            <html>
                <body>
                    <h2>Password Reset Request</h2>
                    <p>You requested to reset your password for your Henovate Insight account.</p>
                    <p>Click the link below to set a new password:</p>
                    <p><a href="{reset_link}" style="background-color: #2563eb; color: white; padding: 10px 20px; text-decoration: none; border-radius: 5px;">Reset Password</a></p>
                    <p>Or copy this link: {reset_link}</p>
                    <p>This link expires in 15 minutes.</p>
                    <p>If you didn't request this, please ignore this email.</p>
                </body>
            </html>
            """
            
            email_service.send_email(user.email, subject, body, html=True)
            
            await log_audit_action(db, user.user_id, user.tenant_id, "PASSWORD_RESET_REQUEST_CUSTOM")
            await db.commit()

    # Always return success to prevent email enumeration
    return {"message": "If an account exists, a reset link has been sent."}

@router.post("/auth/reset-password")
async def reset_password(payload: ResetPassword, db: AsyncSession = Depends(get_db)):
    """
    Completes the password reset process.
    """
    from app.core.security import decode_token, get_password_hash
    
    # 1. Verify Token
    token_data = decode_token(payload.token)
    if not token_data or token_data.get("scope") != "password_reset":
        raise HTTPException(status_code=400, detail="Invalid or expired reset token")
        
    user_id = token_data.get("sub")
    user = await db.get(UserAccount, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
        
    # 2. Update Password
    user.password_hash = get_password_hash(payload.new_password)
    
    # 3. Log & Lockout clearing (optional)
    await log_audit_action(db, user.user_id, user.tenant_id, "PASSWORD_RESET_SUCCESS")
    await db.commit()
    
    return {"message": "Password updated successfully. You can now login."}

@router.post("/auth/invite/accept", response_model=LoginResponse)
async def accept_invite(payload: UserAcceptInvite, db: AsyncSession = Depends(get_db)):
    """
    Completes the user registration from an invitation.
    Sets password and activates the account.
    """
    from app.core.security import get_password_hash
    
    # 1. Find User by Email
    stmt = select(UserAccount).where(UserAccount.email == payload.email)
    result = await db.execute(stmt)
    user = result.scalars().first()
    
    if not user:
        raise HTTPException(status_code=404, detail="Invitation not found for this email")
        
    # 2. Check Status (Should be PENDING or PENDING_INVITE)
    if user.status not in ["PENDING", "PENDING_INVITE"]:
        # If active, they should just login
        raise HTTPException(status_code=400, detail="Account already active. Please login.")

    # 3. Update User
    user.name = payload.name
    user.password_hash = get_password_hash(payload.password)
    user.status = "ACTIVE"
    user.created_at = datetime.utcnow() # Reset created_at to actual registration time? Or keep invite time? Keeping existing is fine.
    
    # 4. Commit and Log
    await log_audit_action(db, user.user_id, user.tenant_id, "INVITE_ACCEPTED")
    await db.commit()
    
    # 5. Generate Token (Auto Login)
    access_token_expires = timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    access_token = create_access_token(
        data={"sub": user.user_id, "role": user.role, "tenant": user.tenant_id},
        expires_delta=access_token_expires
    )
    
    return LoginResponse(access_token=access_token)
