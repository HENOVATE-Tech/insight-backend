from sqlalchemy.ext.asyncio import AsyncSession
from domains.governance.models import SystemPolicy, TenantConfig, TenantCapacityPlan
from datetime import datetime
from uuid import uuid4

class TenantOnboardingService:
    @staticmethod
    async def seed_initial_policies(tenant: TenantConfig, db: AsyncSession):
        """
        Populate the tenant's compliance profile based on their Sector and Region.
        This provides the 'Influence' of organization registration on system behavior.
        """
        policies = []
        sector = (tenant.sector or "").lower()
        country = (tenant.country or "").lower()
        
        # 1. Base Policies (Everyone gets these)
        policies.append(SystemPolicy(
            policy_id=str(uuid4()),
            tenant_id=tenant.tenant_id,
            name="General Data Protection",
            category="Data Privacy",
            description="Standard policy for handling user personal data.",
            status="COMPLIANT",
            risk_level="LOW"
        ))

        # 2. Sector Specific
        if "banking" in sector:
             policies.append(SystemPolicy(
                policy_id=str(uuid4()),
                tenant_id=tenant.tenant_id,
                name="AML / KYC Framework",
                category="Financial Crimes",
                description="Strict adherence to Anti-Money Laundering regulations (e.g. BOFIA).",
                status="AT_RISK", # Default to At Risk to prompt immediate setup
                risk_level="CRITICAL"
             ))
             policies.append(SystemPolicy(
                policy_id=str(uuid4()),
                tenant_id=tenant.tenant_id,
                name="Transaction Monitoring",
                category="Operations",
                description="Real-time monitoring of high-value transactions.",
                status="NON_COMPLIANT",
                risk_level="HIGH"
             ))
        elif "fintech" in sector:
             policies.append(SystemPolicy(
                policy_id=str(uuid4()),
                tenant_id=tenant.tenant_id,
                name="Payment Standard (PCI-DSS)",
                category="Security",
                description="Compliance with Payment Card Industry standards.",
                status="COMPLIANT",
                risk_level="HIGH"
             ))
             policies.append(SystemPolicy(
                policy_id=str(uuid4()),
                tenant_id=tenant.tenant_id,
                name="Digital Asset Guidelines",
                category="Operations",
                description="Guidelines for handling digital wallets and transfers.",
                status="COMPLIANT",
                risk_level="MEDIUM"
             ))
        elif "government" in sector:
             policies.append(SystemPolicy(
                policy_id=str(uuid4()),
                tenant_id=tenant.tenant_id,
                name="Information Classification",
                category="Security",
                description="Strict classification of Top Secret vs Public data.",
                status="COMPLIANT",
                risk_level="CRITICAL"
             ))

        # 3. Country Specific (e.g. Nigeria)
        if country == "ng" or "nigeria" in country:
             policies.append(SystemPolicy(
                policy_id=str(uuid4()),
                tenant_id=tenant.tenant_id,
                name="CBN Data Localization",
                category="Sovereignty",
                description="Requirement to host sensitive financial data within Nigeria/Africa.",
                status="COMPLIANT",
                risk_level="MEDIUM"
             ))
             if "banking" in sector or "fintech" in sector:
                 policies.append(SystemPolicy(
                    policy_id=str(uuid4()),
                    tenant_id=tenant.tenant_id,
                    name="NIBSS Connectivity",
                    category="Infrastructure",
                    description="Maintenance of active connection to NIBSS switch.",
                    status="COMPLIANT",
                    risk_level="HIGH"
                 ))

        # Bulk Insert
        for p in policies:
            db.add(p)

    @staticmethod
    async def seed_capacity_plan(tenant: TenantConfig, db: AsyncSession):
        """
        Configure infrastructure limits based on Estimated Volume.
        Handles 'Trillion' scale requirements for Central Banks/Sovereign entities.
        """
        volume = (tenant.monthly_volume or "").lower()
        
        # Default: Starter
        tier = "STARTER"
        users = 5
        rps = 10
        storage = 10
        
        # High Scale Logic
        if "1t" in volume or "100b" in volume:
            # Sovereign / Central Bank Scale
            tier = "SOVEREIGN"
            users = 100000 
            rps = 50000 # 50k TPS
            storage = 100000 # 100TB
        elif "10b" in volume or "1b" in volume:
            tier = "ENTERPRISE_PLUS"
            users = 5000
            rps = 10000
            storage = 10000 # 10TB
        elif "100m" in volume or "500m" in volume:
            tier = "ENTERPRISE"
            users = 500
            rps = 2000
            storage = 1000
        elif "50m" in volume:
             tier = "PROFESSIONAL"
             users = 50
             rps = 200
             storage = 100
             
        plan = TenantCapacityPlan(
            plan_id=str(uuid4()),
            tenant_id=tenant.tenant_id,
            tier_level=tier,
            max_users=users,
            max_api_rps=rps,
            max_ingest_tps=rps, 
            max_storage_gb=storage
        )
        db.add(plan)
