from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
from sqlalchemy import select, func, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.models import CanonicalTransaction, EntityProfile, PeerGroupBaseline, AnomalyEvent

class BatchRiskEngine:
    """
    High-Performance Vectorized Risk Engine.
    Processes thousands of transactions in a few database round-trips.
    """
    
    def __init__(self, session: AsyncSession):
        self.session = session
        
    async def analyze_batch(self, transactions: List[CanonicalTransaction], tenant_id: str = None) -> List[AnomalyEvent]:
        """
        Analyze a batch of transactions using vectorized logic.
        Returns a list of AnomalyEvent objects for high-risk items.
        """
        if not transactions:
            return []
            
        if not tenant_id:
            try:
                tenant_id = transactions[0].tenant_id
            except:
                return []
        
        # 1. EXTRACT KEYS & PREPARE CONTEXT
        # ===============================================
        sender_ids = list(set(t.sender_id for t in transactions if t.sender_id))
        entity_types = ["DEFAULT"] # TODO: Map entities to types if available in profile
        
        # 2. BULK FETCH DATA (Vectorized Context)
        context = await self._build_context(tenant_id, sender_ids, transactions)
        
        # 3. ACCURATE VELOCITY TRACKING (In-Memory per batch)
        batch_counts = {}
        for txn in transactions:
            if txn.sender_id:
                batch_counts[txn.sender_id] = batch_counts.get(txn.sender_id, 0) + 1
        
        # 3. FAST SCORING LOOP (In-Memory)
        # ===============================================
        anomalies = []
        
        for txn in transactions:
            if not txn.sender_id: continue
            
            # Context Lookups (O(1))
            profile = context['profiles'].get(txn.sender_id)
            velocity_count = context['velocity'].get(txn.sender_id, 0)
            
            # --- SCORING FACTORS ---
            risk_factors = {}
            flags = []
            
            # A. Velocity Risk (DB + Batch local)
            total_velocity = velocity_count + batch_counts.get(txn.sender_id, 0)
            v_risk = 0.0
            if total_velocity > 15: v_risk = 1.0
            elif total_velocity > 10: v_risk = 0.8
            elif total_velocity > 5: v_risk = 0.5
            risk_factors['velocity_risk'] = v_risk
            if v_risk > 0.7: flags.append("HIGH_VELOCITY")
            
            # B. Amount Risk (Z-Score)
            a_risk = 0.0
            val = txn.amount_major
            avg = profile.avg_daily_volume if profile else 0.0
            std = profile.std_dev_volume if profile and profile.std_dev_volume > 0 else 1.0
            
            if avg > 0:
                z = abs((val - avg) / std)
                if z > 8: a_risk = 1.0
                elif z > 5: a_risk = 0.8
                elif z > 3: a_risk = 0.5
            else:
                if val > 1_000_000: a_risk = 0.9
                elif val > 100_000: a_risk = 0.5
            risk_factors['amount_risk'] = a_risk
            if a_risk > 0.7: flags.append("UNUSUAL_AMOUNT")

            # C. Peer Risk
            p_risk = 0.1
            peer_baseline = context['baselines'].get(profile.entity_type if profile else "DEFAULT")
            if peer_baseline and peer_baseline.avg_tx_amount > 0:
                p_z = abs(val - peer_baseline.avg_tx_amount) / (peer_baseline.std_tx_amount or 1.0)
                if p_z > 5: p_risk = 1.0
                elif p_z > 3: p_risk = 0.7
            risk_factors['peer_group_risk'] = p_risk
            if p_risk > 0.7: flags.append("PEER_OUTLIER")

            # D. Time Risk
            t_risk = self._calculate_time_risk(txn)
            risk_factors['time_pattern_risk'] = t_risk
            if t_risk > 0.5: flags.append("OFF_HOURS")

            # --- AGGREGATION (Normalized Weights) ---
            score = (
                (risk_factors['velocity_risk'] * 0.25) + 
                (risk_factors['amount_risk'] * 0.35) + 
                (risk_factors['peer_group_risk'] * 0.25) +
                (risk_factors['time_pattern_risk'] * 0.15)
            )
            
            # Decision
            if score > 0.5:
                # Generate Anomaly Event
                severity = "CRITICAL" if score > 0.8 else ("HIGH" if score > 0.6 else "MEDIUM")
                
                # Dynamic Explanation
                explanation = self._generate_explanation(txn, score, flags, risk_factors)
                
                event = AnomalyEvent(
                    tenant_id=tenant_id,
                    trace_id=txn.trace_id,
                    entity_id=txn.sender_id,
                    rule_version="v2.1-Engine",
                    severity=severity,
                    anomaly_type="COMPOSITE_RISK",
                    confidence_score=score,
                    human_explanation=explanation,
                    risk_factors=risk_factors, # Persist for explainability
                    peer_group_id=profile.entity_type if profile else "DEFAULT",
                    created_at=datetime.utcnow()
                )
                anomalies.append(event)
                
        return anomalies

    async def _build_context(self, tenant_id, sender_ids, transactions):
        """
        Fetches all necessary reference data in parallel/bulk.
        """
        # A. Profiles
        stmt_profiles = select(EntityProfile).where(
            EntityProfile.tenant_id == tenant_id,
            EntityProfile.entity_id.in_(sender_ids)
        )
        result_profiles = await self.session.execute(stmt_profiles)
        profiles = {p.entity_id: p for p in result_profiles.scalars().all()}
        
        # B. Velocity (Counts in last hour)
        # Optimized: Group By query
        one_hour_ago = datetime.utcnow() - timedelta(hours=1)
        stmt_velocity = (
            select(CanonicalTransaction.sender_id, func.count())
            .where(
                CanonicalTransaction.tenant_id == tenant_id,
                CanonicalTransaction.transaction_timestamp >= one_hour_ago,
                CanonicalTransaction.sender_id.in_(sender_ids)
            )
            .group_by(CanonicalTransaction.sender_id)
        )
        result_velocity = await self.session.execute(stmt_velocity)
        velocity_map = {row[0]: row[1] for row in result_velocity.all()}
        
        # C. Peer Baselines
        stmt_baselines = select(PeerGroupBaseline).where(PeerGroupBaseline.tenant_id == tenant_id)
        result_baselines = await self.session.execute(stmt_baselines)
        baselines = {b.entity_type: b for b in result_baselines.scalars().all()}

        return {
            "profiles": profiles,
            "velocity": velocity_map,
            "baselines": baselines
        }

    def _calculate_time_risk(self, txn):
        h = txn.transaction_timestamp.hour
        # Late night: 11PM - 5AM
        if h >= 23 or h <= 5: return 0.5
        # Weekend
        if txn.transaction_timestamp.weekday() >= 5: return 0.2
        return 0.0

    def _generate_explanation(self, txn, score, flags, factors):
        reasons = []
        if "HIGH_VELOCITY" in flags:
            reasons.append("high transaction frequency")
        if "UNUSUAL_AMOUNT" in flags:
            reasons.append(f"unusual amount ({float(factors['amount_risk']):.2f} deviation)")
        if "PEER_OUTLIER" in flags:
            reasons.append("significant deviation from peer group norms")
        if "OFF_HOURS" in flags:
            reasons.append("suspicious timing")
            
        return f"Risk Score {score:.2f} due to: {', '.join(reasons)}."
