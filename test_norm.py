import asyncio
import json
import os
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.models import Dataset
from domains.ingestion_file.parser import FileParser
from domains.ingestion_file.adapter import IngestionAdapter
from sqlalchemy import select

async def test_normalization():
    async with AsyncSessionLocal() as session:
        dataset_id = "DS-1767927997"
        result = await session.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id)
        )
        dataset = result.scalars().first()
        if not dataset: return
        
        file_info = dataset.file_manifest[0]
        path = file_info.get('path')
        mapping = file_info.get('column_mapping') or {}
        
        print(f"Testing file: {file_info.get('name')}")
        print(f"Mapping: {mapping}")
        
        if path and os.path.exists(path):
            records = list(FileParser.yield_records(path))
            if records:
                record = records[0]
                print(f"\nRaw Record: {json.dumps(record, indent=2, default=str)}")
                
                adapter = IngestionAdapter(mapping, {})
                norm = adapter.normalize(record, dataset.tenant_id, "test_source", "UPLOAD")
                
                if norm:
                    print("\nNormalization SUCCESS ✅")
                    print(f"Timestamp: {norm.timestamp}")
                    print(f"Amount: {norm.amount_major}")
                    print(f"Ref: {norm.external_ref_id}")
                else:
                    print("\nNormalization FAILED ❌ (Record Dropped)")
            else:
                print("No records found")

if __name__ == "__main__":
    asyncio.run(test_normalization())
