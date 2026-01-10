import os
from supabase import create_client, Client
from jose import jwt, JWTError

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_ANON_KEY = os.getenv("SUPABASE_ANON_KEY")
SUPABASE_JWT_SECRET = os.getenv("SUPABASE_JWT_SECRET")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_ANON_KEY) if SUPABASE_URL and SUPABASE_ANON_KEY else None

def verify_supabase_token(token: str):
    """
    Verifies a Supabase JWT token using the Supabase Client (API Check).
    This supports both HS256 and ECC (P-256) keys automatically.
    """
    if not supabase:
        print("⚠️ Supabase Client not initialized.")
        return None
        
    try:
        # Verify via Supabase Auth API
        response = supabase.auth.get_user(token)
        if response and response.user:
            # Normalize to dict for compatibility
            user = response.user
            return {
                "sub": user.id,
                "email": user.email,
                "role": user.role,
                "aud": user.aud
            }
        return None
    except Exception as e:
        print(f"❌ Supabase API Token Verification Failed: {e}")
        return None
