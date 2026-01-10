from slowapi import Limiter
from slowapi.util import get_remote_address

# Global Rate Limiter Instance
# Uses remote address (IP) as the key function
# explicitly use memory to avoid redis dependency in dev
limiter = Limiter(key_func=get_remote_address, storage_uri="memory://")
