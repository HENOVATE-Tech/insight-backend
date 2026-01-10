import asyncio
import json
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.models import Dataset
from sqlalchemy import select

async def check_ids():
    async with AsyncSessionLocal() as session:
        dataset_id = "DS-1767927997"
        result = await session.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id)
        )
        dataset = result.scalars().first()
        if dataset:
            print("Manifest IDs:")
            for f in dataset.file_manifest:
                print(f"Name: {f.get('name')} | ID: {f.get('id')}")
        else:
            print("Not found")

if __name__ == "__main__":
    asyncio.run(check_ids())
