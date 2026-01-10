
from pydantic import BaseModel, EmailStr
from typing import Optional, List, Dict
from datetime import datetime

# --- Auth Schemas ---
class Token(BaseModel):
    access_token: str
    token_type: str

class LoginResponse(BaseModel):
    access_token: Optional[str] = None
    token_type: str = "bearer"
    mfa_required: bool = False
    mfa_token: Optional[str] = None

class UserCreate(BaseModel):
    email: EmailStr
    password: str
    tenant_id: str
    company_name: str = "New Organization"
    sector: str = "OVERVIEW"
    role: str = "ORG_OWNER"
    name: Optional[str] = None
    phone: Optional[str] = None
    job_title: Optional[str] = None
    department: Optional[str] = None

class UserLogin(BaseModel):
    email: str
    password: str
    remember_me: bool = False

class MfaVerify(BaseModel):
    mfa_token: str
    code: str

class SocialLogin(BaseModel):
    email: EmailStr
    name: str = "Social User"
    provider: str
    tenant_id: str = "SOCIAL_TENANT"

class UserUpdate(BaseModel):
    name: Optional[str] = None
    phone: Optional[str] = None
    job_title: Optional[str] = None
    department: Optional[str] = None
    theme: Optional[str] = None

class MfaEnableRequest(BaseModel):
    code: str

class ForgotPassword(BaseModel):
    email: EmailStr

class ResetPassword(BaseModel):
    token: str
    new_password: str

# --- User Management Schemas ---
class ApproveUserRequest(BaseModel):
    custom_id: str

class UserResponse(BaseModel):
    user_id: str
    email: str
    name: Optional[str] = None
    role: str
    status: Optional[str] = None
    custom_id: Optional[str] = None
    created_at: Optional[datetime] = None
    phone: Optional[str] = None
    job_title: Optional[str] = None
    department: Optional[str] = None
    tenant_id: Optional[str] = None
    sector: Optional[str] = None
    theme: Optional[str] = None

    class Config:
        from_attributes = True

# --- Audit Schemas ---
class AuditLogResponse(BaseModel):
    log_id: str
    user_id: Optional[str]
    action: str
    details: Optional[dict]
    created_at: datetime

    class Config:
        from_attributes = True

# --- Compliance Schemas ---

# Policy
class PolicyCreate(BaseModel):
    name: str
    category: Optional[str] = "Access Control"
    description: Optional[str] = None
    risk_level: str = "LOW"
    status: str = "COMPLIANT"

class PolicyUpdate(BaseModel):
    name: Optional[str] = None
    category: Optional[str] = None
    description: Optional[str] = None
    risk_level: Optional[str] = None
    status: Optional[str] = None

class PolicyResponse(PolicyCreate):
    policy_id: str
    tenant_id: str
    created_at: datetime
    class Config:
        from_attributes = True

# Evidence
class EvidenceCreate(BaseModel):
    name: str
    section_id: str
    description: Optional[str] = None
    status: str = "PENDING"
    owner: Optional[str] = None

class EvidenceUpdate(BaseModel):
    status: Optional[str] = None
    owner: Optional[str] = None
    description: Optional[str] = None

class EvidenceResponse(EvidenceCreate):
    item_id: str
    tenant_id: str
    last_updated: datetime
    class Config:
        from_attributes = True

# Reports
class ReportCreate(BaseModel):
    title: str
    type: str # SOC2, GDPR
    file_url: Optional[str] = None
    file_size: Optional[str] = None
    status: str = "DRAFT"

class ReportResponse(ReportCreate):
    report_id: str
    tenant_id: str
    generated_at: datetime
    class Config:
        from_attributes = True

# Regulatory Access
class GrantCreate(BaseModel):
    grantee_name: str
    grantee_email: EmailStr
    role: str = "AUDITOR"
    expires_at: Optional[datetime] = None

class GrantResponse(GrantCreate):
    grant_id: str
    tenant_id: str
    status: str
    created_at: datetime
    class Config:
        from_attributes = True
