import asyncio
import json
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.models import Dataset
from sqlalchemy import select

async def check_dataset_status():
    async with AsyncSessionLocal() as session:
        dataset_id = "DS-1767927997"
        result = await session.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id)
        )
        dataset = result.scalars().first()
        if dataset:
            print(f"Dataset: {dataset.dataset_id}")
            print(f"Status: {dataset.status}")
            print(f"Notes: {dataset.processing_notes}")
            for file in dataset.file_manifest:
                print(f"File: {file.get('name')}")
                print(f"Mapping: {json.dumps(file.get('column_mapping'), indent=2)}")
        else:
            print("Dataset not found")

if __name__ == "__main__":
    asyncio.run(check_dataset_status())
