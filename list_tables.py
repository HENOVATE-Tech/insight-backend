
import asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text

async def list_tables():
    url = "postgresql+asyncpg://postgres:Henovate31012002!@db.ilmhrfcvifhaugxpsnmw.supabase.co:5432/postgres"
    engine = create_async_engine(url)
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public'"))
        tables = [row[0] for row in result]
        print(f"Total tables: {len(tables)}")
        for table in sorted(tables):
            print(table)
    await engine.dispose()

if __name__ == "__main__":
    asyncio.run(list_tables())
