import os
import json
import redis.asyncio as redis
from functools import wraps
from fastapi import Request, Response
from typing import Optional

# Initialize Redis
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Fix for SSL/Security on some cloud providers
if REDIS_URL.startswith("rediss://") and "ssl_cert_reqs" not in REDIS_URL:
    REDIS_URL += "?ssl_cert_reqs=none"

redis_client = redis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)

async def get_cache(key: str) -> Optional[str]:
    try:
        return await redis_client.get(key)
    except Exception as e:
        print(f"Redis Read Error: {e}")
        return None

async def set_cache(key: str, value: str, expire: int = 300):
    try:
        await redis_client.setex(key, expire, value)
    except Exception as e:
        print(f"Redis Write Error: {e}")

async def invalidate_cache(pattern: str):
    """Delete all keys matching the pattern (e.g., 'sources:*')"""
    try:
        keys = await redis_client.keys(pattern)
        if keys:
            await redis_client.delete(*keys)
    except Exception as e:
        print(f"Redis Invalidate Error: {e}")

def cache_response(expire: int = 60, key_prefix: str = ""):
    """
    Decorator to cache FastAPI endpoint responses.
    Generates key based on path + query params + user tenant.
    """
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            # Extract request and user from kwargs (FastAPI dependency injection)
            request = kwargs.get('request')
            user = kwargs.get('user')
            
            # If we can't uniquely identify the request context, skip caching
            if not user or not request:
                # Try to find user in args or other kwargs if strictly needed, 
                # but for now we rely on explicit 'user' dependency
                return await func(*args, **kwargs)

            # Build Cache Key: prefix:tenant_id:path:query_params
            # e.g. "dashboard:BEMSSOFTHUBLTD:/v1/dashboard/stats:limit=10"
            raw_key = f"{key_prefix}:{user.tenant_id}:{request.url.path}:{request.url.query}"
            cache_key = raw_key.replace(" ", "")

            # 1. Try Cache
            cached_data = await get_cache(cache_key)
            if cached_data:
                # Return cached JSON directly
                # We assume the endpoint returns a Pydantic model or dict, which FastAPI converts to JSON.
                # Here we return a Response object to bypass re-validation overhead for speed
                return Response(content=cached_data, media_type="application/json")

            # 2. Call Actual Endpoint
            response_data = await func(*args, **kwargs)

            # 3. Cache Result (Background or Await)
            # We need to serialize the response data (Pydantic model or dict) to JSON string
            try:
                if hasattr(response_data, "json"):
                    # Pydantic v1 usually has .json() but it returns string. 
                    # Pydantic v2 .model_dump_json()
                    # FastAPI often expects a dict or model.
                    # We'll use fastapi's encoder/pydantic encoder if possible, or simple json.dumps for dicts
                    import json
                    from fastapi.encoders import jsonable_encoder
                    
                    serialized = json.dumps(jsonable_encoder(response_data))
                elif isinstance(response_data, dict) or isinstance(response_data, list):
                    import json
                    serialized = json.dumps(response_data, default=str)
                else:
                    # Fallback for manual Response objects? Skip caching for now.
                    return response_data

                await set_cache(cache_key, serialized, expire)
            except Exception as e:
                print(f"Cache Serialization Error: {e}")

            return response_data
            
        return wrapper
    return decorator
