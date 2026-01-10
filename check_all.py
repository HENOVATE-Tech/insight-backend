import asyncio
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.models import Dataset
from sqlalchemy import select

async def check_all_datasets():
    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Dataset))
        datasets = result.scalars().all()
        for d in datasets:
            print(f"ID: {d.dataset_id} | Status: {d.status} | Notes: {d.processing_notes}")

if __name__ == "__main__":
    asyncio.run(check_all_datasets())
