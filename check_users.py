
import asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text

async def check_users():
    url = "postgresql+asyncpg://postgres:Henovate31012002!@db.ilmhrfcvifhaugxpsnmw.supabase.co:5432/postgres"
    engine = create_async_engine(url)
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT count(*) FROM users"))
        count = result.scalar()
        print(f"Total users in the new database: {count}")
        
        if count > 0:
            result = await conn.execute(text("SELECT email, custom_id FROM users LIMIT 5"))
            for row in result:
                print(f"User: {row[0]} (ID: {row[1]})")
                
    await engine.dispose()

if __name__ == "__main__":
    asyncio.run(check_users())
