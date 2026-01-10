from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker, DeclarativeBase
import os
from dotenv import load_dotenv

load_dotenv()

# Enterprise Database Configuration (PostgreSQL or SQLite)
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./ingestion.db")
# DATABASE_URL = "sqlite+aiosqlite:///./ingestion.db"

# Detect if we are in production (Postgres but not localhost)
is_postgres = DATABASE_URL.startswith("postgresql")
is_prod = is_postgres and "localhost" not in DATABASE_URL.lower()

# Log the connection (Safely)
db_host = DATABASE_URL.split('@')[-1] if '@' in DATABASE_URL else "local-file"
print(f"Database connecting to: {db_host}")

# Configure connection args
connect_args = {}
if is_postgres:
    if is_prod:
        # Supabase and other cloud providers REQUIRE SSL
        import ssl
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        connect_args = {
            "ssl": ctx,
            "server_settings": {
                "jit": "off"
            },
            # Supabase (PgBouncer) in Transaction Mode requires disabling statement cache
            "statement_cache_size": 0 
        }
else:
    # SQLite Specific Settings
    connect_args = {}

# PERFORMANCE OPTIMIZATION: Connection Pooling
# Production-ready configuration for minimal latency and high concurrency
engine_params = {
    "echo": False,
    "connect_args": connect_args
}

if is_postgres:
    engine_params.update({
        "pool_size": 10,
        "max_overflow": 20,
        "pool_pre_ping": True,
        "pool_recycle": 1800,
    })

engine = create_async_engine(DATABASE_URL, **engine_params)

AsyncSessionLocal = sessionmaker(
    engine, 
    class_=AsyncSession, 
    expire_on_commit=False,
    autoflush=False  # Manual flush control for better performance
)

# SYNC Engine for Celery
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

# Handle async/sync driver replacement for SQLite and Postgres
if is_postgres:
    SYNC_DATABASE_URL = DATABASE_URL.replace("+asyncpg", "")
else:
    SYNC_DATABASE_URL = DATABASE_URL.replace("+aiosqlite", "")

engine_sync_params = {
    "echo": False,
    "connect_args": connect_args if "ssl" not in connect_args else {}
}

if is_postgres:
    engine_sync_params.update({
        "pool_size": 5,
        "max_overflow": 10,
        "pool_pre_ping": True,
        "pool_recycle": 3600,
    })

engine_sync = create_engine(SYNC_DATABASE_URL, **engine_sync_params)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine_sync)

# SQLAlchemy 2.0 style Base
class Base(DeclarativeBase):
    pass

async def get_db():
    async with AsyncSessionLocal() as session:
        yield session
