
import asyncio
from sqlalchemy import text
from infrastructure.database.session import engine

async def update_schema():
    async with engine.begin() as conn:
        print("🔍 Checking and updating CanonicalTransaction schema...")
        
        # SQL for adding columns if they don't exist
        # SQLite doesn't support ADD COLUMN IF NOT EXISTS easily in all versions, 
        # but we can try-catch or check columns first.
        
        columns_to_add = [
            ("network_latency", "INTEGER"),
            ("ledger_partition", "VARCHAR"),
            ("settlement_id", "VARCHAR")
        ]
        
        for col_name, col_type in columns_to_add:
            try:
                print(f"Adding column '{col_name}' ({col_type})...")
                await conn.execute(text(f"ALTER TABLE canonical_transactions ADD COLUMN {col_name} {col_type}"))
                print(f"✅ Added '{col_name}'.")
            except Exception as e:
                if "duplicate column name" in str(e).lower() or "already exists" in str(e).lower():
                    print(f"ℹ️ Column '{col_name}' already exists.")
                else:
                    print(f"❌ Error adding '{col_name}': {e}")

if __name__ == "__main__":
    asyncio.run(update_schema())
