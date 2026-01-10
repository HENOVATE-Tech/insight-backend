import asyncio
from infrastructure.database.session import engine
from infrastructure.database.base import Base
# Import all models to ensure they are registered
from domains.governance.models import TenantConfig, TenantCapacityPlan, UserAccount
from domains.ingestion_api.models import CanonicalTransaction, SourceConfig
from domains.reconciliation.models import ReconciliationRuleSet, ReconciliationRule, SettlementRuleSet, SettlementSplitRule, BankStatement, ReconJob

async def init_models():
    async with engine.begin() as conn:
        # FULL RESET: Handle with care! 
        print("Dropping all tables...")
        await conn.run_sync(Base.metadata.drop_all)
        print("Creating all tables...")
        await conn.run_sync(Base.metadata.create_all)
    print("Database synced successfully!")

if __name__ == "__main__":
    asyncio.run(init_models())
