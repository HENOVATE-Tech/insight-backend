
import redis
import os

# Database Separation Strategy
# DB 0: Celery Broker
# DB 1: Celery Results
# DB 2: Application Cache (RBAC, Configs)
# DB 3: Locks / Idempotency

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", None)

class RedisClient:
    _instances = {}

    @classmethod
    def get_client(cls, db_index: int) -> redis.Redis:
        if db_index not in cls._instances:
            cls._instances[db_index] = redis.Redis(
                host=REDIS_HOST,
                port=REDIS_PORT,
                db=db_index,
                password=REDIS_PASSWORD,
                decode_responses=True,
                socket_connect_timeout=5,
                retry_on_timeout=True
            )
        return cls._instances[db_index]

    @classmethod
    def cache_client(cls):
        return cls.get_client(2)

    @classmethod
    def lock_client(cls):
        return cls.get_client(3)

# Helper for locks
def acquire_lock(key: str, ttl=600):
    client = RedisClient.lock_client()
    return client.set(key, "1", nx=True, ex=ttl)

def release_lock(key: str):
    client = RedisClient.lock_client()
    client.delete(key)
