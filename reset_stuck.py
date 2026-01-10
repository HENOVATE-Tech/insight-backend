import asyncio
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_file.models import Dataset
from domains.governance.models import UserAccount # Ensure users table is known
from sqlalchemy import select

async def reset_dataset():
    async with AsyncSessionLocal() as session:
        dataset_id = "DS-1767927997"
        result = await session.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id)
        )
        dataset = result.scalars().first()
        if dataset:
            print(f"Resetting dataset {dataset_id} from {dataset.status} to UPLOADED...")
            dataset.status = "UPLOADED"
            dataset.processing_notes = "Reset by system administrator."
            await session.commit()
            print("Done.")
        else:
            print("Dataset not found")

if __name__ == "__main__":
    asyncio.run(reset_dataset())
