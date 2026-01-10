import asyncio
import json
import os
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.models import Dataset
from domains.ingestion_file.parser import FileParser
from sqlalchemy import select

async def debug_headers():
    async with AsyncSessionLocal() as session:
        dataset_id = "DS-1767927997"
        result = await session.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id)
        )
        dataset = result.scalars().first()
        if not dataset:
            print("Dataset not found")
            return
        
        print(f"Dataset Status: {dataset.status}")
        
        for file in dataset.file_manifest:
            path = file.get('path')
            name = file.get('name')
            print(f"\n--- File: {name} ---")
            
            if path and os.path.exists(path):
                try:
                    preview = FileParser.parse_preview(path, row_limit=1)
                    print(f"Actual Headers in File: {preview['columns']}")
                except Exception as e:
                    print(f"Error reading file: {e}")
            else:
                print(f"Path does not exist: {path}")

if __name__ == "__main__":
    asyncio.run(debug_headers())
