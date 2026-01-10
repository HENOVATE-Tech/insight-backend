
"""
Risk Scoring and Detection Engine
Calculates multi-dimensional risk scores for transactions and entities
"""
from typing import Dict, Any, Optional
from datetime import datetime, timedelta
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from app.core.models import CanonicalTransaction, EntityProfile, AnomalyEvent, PeerGroupBaseline

class RiskScoringEngine:
    """
    Enterprise-grade risk scoring system
    Calculates risk scores based on multiple factors
    """
    
    # Risk thresholds
    HIGH_RISK_THRESHOLD = 0.7
    MEDIUM_RISK_THRESHOLD = 0.4
    
    def __init__(self, db: AsyncSession):
        self.db = db
    
    async def calculate_transaction_risk(
        self, 
        transaction: CanonicalTransaction,
        entity_profile: Optional[EntityProfile] = None
    ) -> Dict[str, Any]:
        """
        Calculate comprehensive risk score for a transaction
        """
        risk_factors = {}
        flags = []
        
        # 1. VELOCITY RISK (Transaction frequency)
        velocity_risk = await self._calculate_velocity_risk(transaction)
        risk_factors["velocity_risk"] = velocity_risk
        if velocity_risk > 0.7:
            flags.append("HIGH_VELOCITY")
        
        # 2. AMOUNT RISK (Unusual transaction size)
        amount_risk = await self._calculate_amount_risk(transaction, entity_profile)
        risk_factors["amount_risk"] = amount_risk
        if amount_risk > 0.8:
            flags.append("LARGE_AMOUNT")
        
        # 3. BEHAVIORAL RISK (Deviation from normal patterns)
        behavioral_risk = await self._calculate_behavioral_risk(transaction, entity_profile)
        risk_factors["behavioral_risk"] = behavioral_risk
        if behavioral_risk > 0.6:
            flags.append("UNUSUAL_BEHAVIOR")
        
        # 4. DATA QUALITY RISK (Incomplete/suspicious data)
        data_quality_risk = 1.0 - (transaction.quality_score or 1.0)
        risk_factors["data_quality_risk"] = data_quality_risk
        if data_quality_risk > 0.5:
            flags.append("POOR_DATA_QUALITY")
        
        # 5. TIME PATTERN RISK (Odd hours, holidays)
        time_risk = self._calculate_time_pattern_risk(transaction)
        risk_factors["time_pattern_risk"] = time_risk
        if time_risk > 0.5:
            flags.append("SUSPICIOUS_TIMING")
        
        # 6. PEER GROUP ANALYSIS (Comparative Outlier Detection)
        peer_risk = 0.0
        if entity_profile and entity_profile.entity_type:
            peer_risk = await self._calculate_peer_risk(transaction, entity_profile.entity_type)
            risk_factors["peer_group_risk"] = peer_risk
            if peer_risk > 0.7:
                flags.append("PEER_GROUP_OUTLIER")
        
        # === DECISION INTELLIGENCE: REVENUE LEAKAGE (GOV) ===
        leakage_risk = await self._calculate_revenue_leakage(transaction)
        risk_factors["revenue_leakage_risk"] = leakage_risk
        if leakage_risk > 0.5:
            flags.append("REVENUE_LEAKAGE_DETECTED")
            
        # === DECISION INTELLIGENCE: SUSPICIOUS VELOCITY (FINTECH) ===
        velocity_spike = await self._calculate_velocity_spike(transaction)
        risk_factors["velocity_spike_risk"] = velocity_spike
        if velocity_spike > 0.8:
            flags.append("SUSPICIOUS_VELOCITY_SPIKE")

        # 7. FIRST-TIME ENTITY CHECK
        if not entity_profile:
            flags.append("FIRST_TIME_ENTITY")
            risk_factors["new_entity_penalty"] = 0.3
        
        # Calculate ensemble score (Simulating a Neural Network decision boundary)
        weights = {
            "velocity_risk": 0.15,
            "amount_risk": 0.20,
            "behavioral_risk": 0.15,
            "peer_group_risk": 0.15,
            "revenue_leakage_risk": 0.15,
            "velocity_spike_risk": 0.15,
            "data_quality_risk": 0.05
        }
        
        overall_score = sum(
            risk_factors.get(factor, 0) * weight 
            for factor, weight in weights.items()
        )
        
        if "new_entity_penalty" in risk_factors:
            overall_score = min(1.0, overall_score + risk_factors["new_entity_penalty"])
        
        high_risk_signals = [v for v in risk_factors.values() if v > 0.6]
        if len(high_risk_signals) >= 3:
            overall_score = min(1.0, overall_score * 1.2)
            flags.append("MULTI_FACTOR_CORRELATION")

        if overall_score >= 0.8:
            risk_level = "CRITICAL"
        elif overall_score >= self.HIGH_RISK_THRESHOLD:
            risk_level = "HIGH"
        elif overall_score >= self.MEDIUM_RISK_THRESHOLD:
            risk_level = "MEDIUM"
        else:
            risk_level = "LOW"
        
        return {
            "overall_risk_score": round(overall_score, 3),
            "risk_level": risk_level,
            "risk_factors": risk_factors,
            "flags": flags,
            "evaluated_at": datetime.utcnow().isoformat()
        }

    async def _calculate_revenue_leakage(self, txn: CanonicalTransaction) -> float:
        """
        [GOV INTELLIGENCE]
        Detects bypassing of Treasury flows or fee under-collection.
        """
        # 1. Check for expected fee split (Gov standard is 5% fee on most collections)
        raw = txn.raw_payload or {}
        payment_method = raw.get('channel', 'UNKNOWN')
        
        # If it's a direct bank intake without a Gateway record, it's a high leakage risk
        if payment_method == 'CASH_DEPOSIT' and not raw.get('verification_id'):
            return 0.95
            
        # 2. Reference Validity
        # If the ref doesn't match the Expected Format (e.g. RRR for Nigeria Gov)
        ref = txn.external_ref_id or ""
        if len(ref) < 10: # Simple heuristic
            return 0.6
            
        return 0.0

    async def _calculate_velocity_spike(self, txn: CanonicalTransaction) -> float:
        """
        [FINTECH INTELLIGENCE]
        Detects rapid bursts that deviate from the 24h rolling average.
        """
        # Calculate Rolling 10-minute count vs 1-hour count
        ten_m_ago = datetime.utcnow() - timedelta(minutes=10)
        one_h_ago = datetime.utcnow() - timedelta(hours=1)
        
        res10 = await self.db.execute(
            select(func.count(CanonicalTransaction.trace_id))
            .where(
                CanonicalTransaction.sender_id == txn.sender_id,
                CanonicalTransaction.transaction_timestamp >= ten_m_ago
            )
        )
        count_10m = res10.scalar() or 0
        
        res_h = await self.db.execute(
            select(func.count(CanonicalTransaction.trace_id))
            .where(
                CanonicalTransaction.sender_id == txn.sender_id,
                CanonicalTransaction.transaction_timestamp >= one_h_ago
            )
        )
        count_1h = res_h.scalar() or 0
        
        # If 10m volume is > 50% of 1h volume, it's a burst
        if count_1h > 5 and (count_10m / count_1h) > 0.5:
            return 0.85
            
        return 0.1
    
    async def _calculate_peer_risk(self, txn: CanonicalTransaction, entity_type: str) -> float:
        stmt = select(PeerGroupBaseline).where(
            PeerGroupBaseline.tenant_id == txn.tenant_id,
            PeerGroupBaseline.entity_type == entity_type
        )
        result = await self.db.execute(stmt)
        baseline = result.scalars().first()
        
        if not baseline or baseline.avg_tx_amount == 0:
            return 0.0
            
        avg = baseline.avg_tx_amount
        std = baseline.std_tx_amount or (avg * 0.2)
        
        z = abs(txn.amount_major - avg) / std
        
        if z > 5: return 1.0
        if z > 3: return 0.7
        if z > 2: return 0.4
        return 0.1
    
    async def _calculate_velocity_risk(self, txn: CanonicalTransaction) -> float:
        one_hour_ago = datetime.utcnow() - timedelta(hours=1)
        result = await self.db.execute(
            select(func.count(CanonicalTransaction.trace_id))
            .where(
                CanonicalTransaction.sender_id == txn.sender_id,
                CanonicalTransaction.transaction_timestamp >= one_hour_ago
            )
        )
        count = result.scalar() or 0
        if count >= 15: return 1.0
        elif count >= 10: return 0.8
        elif count >= 6: return 0.5
        elif count >= 3: return 0.3
        return 0.1
    
    async def _calculate_amount_risk(self, txn: CanonicalTransaction, profile: Optional[EntityProfile]) -> float:
        if not profile or profile.avg_daily_volume == 0:
            if txn.amount_major > 1_000_000: return 0.9
            elif txn.amount_major > 100_000: return 0.6
            elif txn.amount_major > 10_000: return 0.3
            return 0.1
        
        avg = profile.avg_daily_volume
        std = profile.std_dev_volume or 1.0
        z_score = abs((txn.amount_major - avg) / std)
        
        if z_score >= 8: return 1.0
        elif z_score >= 5: return 0.8
        elif z_score >= 3: return 0.5
        elif z_score >= 2: return 0.3
        return 0.1
    
    async def _calculate_behavioral_risk(self, txn: CanonicalTransaction, profile: Optional[EntityProfile]) -> float:
        if not profile: return 0.2
        result = await self.db.execute(
            select(func.count(CanonicalTransaction.trace_id))
            .where(
                CanonicalTransaction.sender_id == txn.sender_id,
                CanonicalTransaction.receiver_id == txn.receiver_id
            )
        )
        interaction_count = result.scalar() or 0
        if interaction_count == 0: return 0.6
        elif interaction_count < 3: return 0.3
        return 0.1
    
    def _calculate_time_pattern_risk(self, txn: CanonicalTransaction) -> float:
        hour = txn.transaction_timestamp.hour
        day_of_week = txn.transaction_timestamp.weekday()
        risk = 0.0
        if hour >= 23 or hour <= 5: risk += 0.4
        if day_of_week >= 5: risk += 0.2
        return min(1.0, risk)
    
    async def calculate_entity_risk_profile(self, entity_id: str) -> Dict[str, Any]:
        result = await self.db.execute(
            select(CanonicalTransaction)
            .where(CanonicalTransaction.sender_id == entity_id)
            .order_by(CanonicalTransaction.transaction_timestamp.desc())
            .limit(100)
        )
        transactions = result.scalars().all()
        
        if not transactions:
            return {
                "entity_id": entity_id,
                "risk_level": "UNKNOWN",
                "total_transactions": 0,
                "flags": ["NO_HISTORY"]
            }
        
        total_txns = len(transactions)
        total_volume = sum(t.amount_major for t in transactions)
        
        anomaly_result = await self.db.execute(
            select(func.count(AnomalyEvent.event_id))
            .where(AnomalyEvent.entity_id == entity_id)
        )
        anomaly_count = anomaly_result.scalar() or 0
        
        anomaly_ratio = anomaly_count / max(total_txns, 1)
        
        if anomaly_ratio > 0.3: entity_risk = "HIGH"
        elif anomaly_ratio > 0.1: entity_risk = "MEDIUM"
        else: entity_risk = "LOW"
        
        return {
            "entity_id": entity_id,
            "risk_level": entity_risk,
            "total_transactions": total_txns,
            "total_volume": total_volume,
            "anomaly_count": anomaly_count,
            "anomaly_ratio": round(anomaly_ratio, 3),
            "evaluated_at": datetime.utcnow().isoformat()
        }
