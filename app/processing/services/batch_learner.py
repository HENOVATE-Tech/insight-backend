import asyncio
from typing import List, Dict
from datetime import datetime, timedelta
from sqlalchemy import select
from sqlalchemy import func
from app.core.database import engine, AsyncSessionLocal
from app.core.models import CanonicalTransaction, EntityProfile, TenantConfig

class BatchLearner:
    """
    The 'Night Shift' Worker.
    Calculates behavioral baselines from REAL Canonical Data.
    """
    
    async def run_nightly_job(self):
        print("🌙 Starting Batch Learning Job...")
        async with AsyncSessionLocal() as session:
            # 1. Get Active Tenants
            tenants = await session.execute(select(TenantConfig.tenant_id))
            tenant_ids = tenants.scalars().all()
            
            for t_id in tenant_ids:
                print(f"   > Processing Tenant: {t_id}")
                await self._process_tenant(session, t_id)
        
        print("☀️ Batch Learning Job Complete. Profiles Updated.")

    async def _process_tenant(self, session, tenant_id: str):
        """
        For a given tenant, aggregate stats per Entity (Sender).
        """
        # SQL: Select sender, AVG(amount), STDDEV(amount) from transactions WHERE ...
        stmt = (
            select(
                CanonicalTransaction.sender_id,
                func.avg(CanonicalTransaction.amount_major).label("avg_vol"),
                func.stddev(CanonicalTransaction.amount_major).label("std_vol")
            )
            .where(
                CanonicalTransaction.tenant_id == tenant_id,
                CanonicalTransaction.transaction_timestamp >= datetime.utcnow() - timedelta(days=30)
            )
            .group_by(CanonicalTransaction.sender_id)
        )
        
        result = await session.execute(stmt)
        rows = result.all()
        
        # Fetch Active Model Hyperparameters to influence learning
        from app.core.models import ModelRegistry
        
        # Default Physics (Conservative)
        learning_rate = 0.1 
        dropout_noise = 0.0
        
        # Get LIVE model configuration
        model_result = await session.execute(
            select(ModelRegistry).where(
                ModelRegistry.tenant_id == tenant_id,
                ModelRegistry.status == "LIVE"
            )
        )
        live_model = model_result.scalars().first()
        
        if live_model and live_model.hyperparameters:
            # Map UI params to Logic
            # UI LR is 0.0001 (Micro) to 0.1 (Macro). 
            # We scale it: High LR means we trust new data more (faster adaptation).
            props = live_model.hyperparameters
            learning_rate = props.get("learning_rate", 0.001) * 100 # Scaling for weight factor
            learning_rate = max(0.01, min(0.9, learning_rate)) # Clamp between 1% and 90% update weight
            
            # Dropout adds noise/uncertainty to the standard deviation
            # Higher dropout = wider accepted variance (less strict)
            dropout_noise = props.get("dropout", 0.2) * 0.5 

        print(f"      [PHYSICS] Learning Rate: {learning_rate:.4f} | Variance Slack: {dropout_noise:.2f}")

        for row in rows:
            entity_id = row.sender_id
            if not entity_id: continue
            
            # Raw aggregate from 30-day window
            calculated_avg = float(row.avg_vol or 0.0)
            calculated_std = float(row.std_vol or 0.0)
            
            # Apply Dropout/Regularization to StdDev (Widen bounds if dropout is high)
            calculated_std = calculated_std * (1.0 + dropout_noise)
            
            # Upsert Profile
            key = f"{tenant_id}:{entity_id}"
            
            # Check if exists
            existing = await session.get(EntityProfile, key)
            if existing:
                # INTEGRATION POINT: Apply Learning Rate (Exponential Moving Average)
                # New Belief = Old Belief * (1 - LR) + New Evidence * LR
                old_avg = existing.avg_daily_volume
                old_std = existing.std_dev_volume
                
                new_avg = (old_avg * (1.0 - learning_rate)) + (calculated_avg * learning_rate)
                new_std = (old_std * (1.0 - learning_rate)) + (calculated_std * learning_rate)
                
                existing.avg_daily_volume = new_avg
                existing.std_dev_volume = new_std
                existing.last_updated = datetime.utcnow()
                
                # print(f"      [UPDATE] {entity_id}: Avg={new_avg:.2f} (was {old_avg:.2f})")
            else:
                new_profile = EntityProfile(
                    profile_key=key,
                    tenant_id=tenant_id,
                    entity_id=entity_id,
                    avg_daily_volume=calculated_avg,
                    std_dev_volume=calculated_std, # Initial trust
                    last_updated=datetime.utcnow()
                )
                session.add(new_profile)
                # print(f"      [NEW] {entity_id}: Avg={calculated_avg:.2f}")
        
        await session.commit()
        
        # --- NEW: Process Peer Group Baselines ---
        print(f"   > Calculating Peer Groups for {tenant_id}...")
        peer_stmt = (
            select(
                EntityProfile.entity_type,
                func.avg(EntityProfile.avg_daily_volume).label("group_avg"),
                func.stddev(EntityProfile.avg_daily_volume).label("group_std")
            )
            .where(
                EntityProfile.tenant_id == tenant_id,
                EntityProfile.entity_type != None
            )
            .group_by(EntityProfile.entity_type)
        )
        
        peer_result = await session.execute(peer_stmt)
        peer_rows = peer_result.all()
        
        from app.core.models import PeerGroupBaseline
        
        for p_row in peer_rows:
            etype = p_row.entity_type
            g_avg = float(p_row.group_avg or 0.0)
            g_std = float(p_row.group_std or 0.0)
            
            # Upsert Peer Baseline
            # Using a simpler check for unique constraint simulation (tenant+type)
            existing_p = await session.execute(
                select(PeerGroupBaseline).where(
                    PeerGroupBaseline.tenant_id == tenant_id,
                    PeerGroupBaseline.entity_type == etype
                )
            )
            baseline = existing_p.scalars().first()
            
            if baseline:
                # Apply same LR logic to Peer Groups
                b_old_avg = baseline.avg_tx_amount
                baseline.avg_tx_amount = (b_old_avg * (1.0 - learning_rate)) + (g_avg * learning_rate)
                baseline.std_tx_amount = g_std # Group std is recalculated fresh usually
                baseline.last_updated = datetime.utcnow()
            else:
                new_baseline = PeerGroupBaseline(
                    tenant_id=tenant_id,
                    entity_type=etype,
                    avg_tx_amount=g_avg,
                    std_tx_amount=g_std
                )
                session.add(new_baseline)
        
        await session.commit()

if __name__ == "__main__":
    learner = BatchLearner()
    try:
        asyncio.run(learner.run_nightly_job())
    except Exception as e:
        print(f"Job Failed: {e}")
