
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
from sqlalchemy import select, func, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from domains.ingestion_api.models import CanonicalTransaction
from domains.intelligence.models import EntityProfile, AnomalyEvent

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
        
        # 2. BULK FETCH DATA (The "Vectorized" Step)
        # ===============================================
        context = await self._build_context(tenant_id, sender_ids, transactions)
        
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
            
            # A. Velocity Risk (Already have the count!)
            # Add current batch count to DB count implicitly? 
            # (Simplification: We use DB count. Real-time would add current batch local counts)
            v_risk = 0.0
            if velocity_count > 15: v_risk = 1.0
            elif velocity_count > 10: v_risk = 0.8
            elif velocity_count > 5: v_risk = 0.5
            risk_factors['velocity'] = v_risk
            if v_risk > 0.7: flags.append("HIGH_VELOCITY")

            # B. Amount / Z-Score Risk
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
                # Cold Start Heuristics
                if val > 1_000_000: a_risk = 0.9
                elif val > 100_000: a_risk = 0.5
            
            risk_factors['amount'] = a_risk
            if a_risk > 0.7: flags.append("UNUSUAL_AMOUNT")

            # C. Time Pattern
            t_risk = self._calculate_time_risk(txn)
            risk_factors['time'] = t_risk
            if t_risk > 0.5: flags.append("OFF_HOURS")
            
            # --- AGGREGATION ---
            # Weighted Sum
            score = (
                (risk_factors['velocity'] * 0.3) + 
                (risk_factors['amount'] * 0.4) + 
                (risk_factors['time'] * 0.2)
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
                    rule_version="v2.0-Vector",
                    severity=severity,
                    anomaly_type="COMPOSITE_RISK",
                    confidence_score=score,
                    human_explanation=explanation,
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
            select(CanonicalTransaction.sender_id, func.count(CanonicalTransaction.trace_id))
            .where(
                CanonicalTransaction.tenant_id == tenant_id,
                CanonicalTransaction.transaction_timestamp >= one_hour_ago,
                CanonicalTransaction.sender_id.in_(sender_ids)
            )
            .group_by(CanonicalTransaction.sender_id)
        )
        result_velocity = await self.session.execute(stmt_velocity)
        velocity_map = {row[0]: row[1] for row in result_velocity.all()}
        
        return {
            "profiles": profiles,
            "velocity": velocity_map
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
            reasons.append(f"unusual amount ({float(factors['amount']):.2f} deviation)")
        if "OFF_HOURS" in flags:
            reasons.append("suspicious timing")
            
        return f"Risk Score {score:.2f} due to: {', '.join(reasons)}."
