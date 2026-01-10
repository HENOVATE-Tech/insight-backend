import asyncio
from sqlalchemy import text
from infrastructure.database.session import engine

async def add_column():
    async with engine.begin() as conn:
        try:
            print("Adding 'automation_config' column to 'datasets' table...")
            await conn.execute(text("ALTER TABLE datasets ADD COLUMN IF NOT EXISTS automation_config JSON DEFAULT '{}'::json"))
            print("Successfully added 'automation_config' column.")
        except Exception as e:
            print(f"Error adding column: {e}")

if __name__ == "__main__":
    asyncio.run(add_column())
