# Shim for backward compatibility after refactor to infrastructure
# Many modules still import from app.core.database
from infrastructure.database.session import get_db, AsyncSessionLocal, engine, SessionLocal
