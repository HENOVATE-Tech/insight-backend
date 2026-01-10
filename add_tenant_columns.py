import asyncio
import sys
import os
from sqlalchemy import text

sys.path.append(os.getcwd())
from infrastructure.database.session import AsyncSessionLocal

async def main():
    async with AsyncSessionLocal() as db:
        print("Adding extended columns to tenants table...")
        try:
            await db.execute(text("ALTER TABLE tenants ADD COLUMN IF NOT EXISTS address VARCHAR;"))
            await db.execute(text("ALTER TABLE tenants ADD COLUMN IF NOT EXISTS company_size VARCHAR;"))
            await db.execute(text("ALTER TABLE tenants ADD COLUMN IF NOT EXISTS referral_source VARCHAR;"))
            await db.execute(text("ALTER TABLE tenants ADD COLUMN IF NOT EXISTS use_case VARCHAR;"))
            await db.commit()
            print("Columns added successfully.")
        except Exception as e:
            print(f"Error adding columns: {e}")
            await db.rollback()

if __name__ == "__main__":
    asyncio.run(main())
