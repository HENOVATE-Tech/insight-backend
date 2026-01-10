
import asyncio
from infrastructure.database.session import AsyncSessionLocal
from sqlalchemy import select
from domains.ingestion_file.models import Dataset

async def main():
    dataset_id = "DS-1767927997"
    async with AsyncSessionLocal() as db:
        result = await db.execute(select(Dataset).where(Dataset.dataset_id == dataset_id))
        ds = result.scalars().first()
        if ds:
            print(f"Dataset: {ds.dataset_id}")
            print(f"Manifest: {ds.file_manifest}")
        else:
            print("Dataset not found")

if __name__ == "__main__":
    asyncio.run(main())
