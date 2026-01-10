import asyncio
from infrastructure.database.session import AsyncSessionLocal
from domains.ingestion_api.models import CanonicalTransaction
from domains.intelligence.models import QuarantinedRecord
from sqlalchemy import select, func

async def check_counts():
    async with AsyncSessionLocal() as session:
        # Check Canonical Transactions
        stmt = select(func.count()).select_from(CanonicalTransaction)
        result = await session.execute(stmt)
        count_tx = result.scalar()
        
        # Check Quarantined
        stmt_q = select(func.count()).select_from(QuarantinedRecord)
        result_q = await session.execute(stmt_q)
        count_q = result_q.scalar()
        
        print(f"Canonical Transactions Count: {count_tx}")
        print(f"Quarantined Records Count: {count_q}")
        
        if count_q > 0:
            print("\n--- Recent Quarantined Records ---")
            stmt_recent = select(QuarantinedRecord).order_by(QuarantinedRecord.created_at.desc()).limit(10)
            result_recent = await session.execute(stmt_recent)
            for r in result_recent.scalars():
                print(f"File: {r.filename} | Reason: {r.failure_reason}")
                # print(f"Payload (Sample): {str(r.raw_payload)[:100]}...")

if __name__ == "__main__":
    asyncio.run(check_counts())
