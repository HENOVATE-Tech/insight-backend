from datetime import datetime, timedelta
from typing import Optional
from jose import jwt, JWTError
from passlib.context import CryptContext
import os

import pyotp

# Export Validators
from .file_validator import FileValidator
from .network_validator import NetworkSecurity

# CONFIG
SECRET_KEY = os.getenv("SECRET_KEY", "fallback_secret_for_dev")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60 * 24 # 24 Hours

pwd_context = CryptContext(schemes=["pbkdf2_sha256"], deprecated="auto")

def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password):
    return pwd_context.hash(password)

# --- MFA LOGIC ---

def generate_mfa_secret():
    """Generates a base32 random secret for TOTP."""
    return pyotp.random_base32()

def verify_mfa_token(secret: str, token: str):
    """Verifies a 6-digit TOTP token against a secret."""
    totp = pyotp.TOTP(secret)
    return totp.verify(token)

def get_mfa_provisioning_uri(secret: str, email: str, issuer_name: str = "HenovateInsight"):
    """Generates the otpauth:// URI for QR code generation."""
    return pyotp.totp.TOTP(secret).provisioning_uri(name=email, issuer_name=issuer_name)

# --- TOKEN LOGIC ---

def create_access_token(data: dict, expires_delta: Optional[timedelta] = None):
    to_encode = data.copy()
    if expires_delta:
        expire = datetime.utcnow() + expires_delta
    else:
        expire = datetime.utcnow() + timedelta(minutes=15)
    
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

def decode_token(token: str):
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        return payload
    except JWTError:
        return None
