
from typing import List, Dict, Any, Optional
import math
import statistics
from datetime import datetime

class NeuralFeatures:
    """
    Engineered Feature Sets for the Neural Model.
    Grouped by Economic Meaning (Groups A-E).
    """
    def __init__(self, cluster: List[Dict[str, Any]]):
        self.atomic = self._extract_atomic(cluster)
        self.reliability = self._extract_reliability(cluster)
        self.contractual = self._extract_contractual(cluster)
        self.temporal = self._extract_temporal(cluster)
        self.behavioral = self._extract_behavioral(cluster)

    def _extract_atomic(self, cluster):
        amounts = [float(s.get('amount', 0)) for s in cluster if s.get('amount') is not None]
        fees = [float(s.get('fee', 0)) for s in cluster if s.get('fee') is not None]
        
        return {
            "amount_max": max(amounts) if amounts else 0.0,
            "amount_min": min(amounts) if amounts else 0.0,
            "amount_std_dev": statistics.stdev(amounts) if len(amounts) > 1 else 0.0,
            "has_fee_signal": len(fees) > 0,
            "distinct_currencies": len(set(s.get('currency', 'NGN') for s in cluster))
        }

    def _extract_reliability(self, cluster):
        # Weighted trust score of the cluster
        trust_map = {
            "BANK_FEED": 0.95, "LEDGER_CORE": 0.90, "POS_DEVICE": 0.60, 
            "MANUAL_ENTRY": 0.50, "COMPLIANCE": 0.80
        }
        total_trust = sum(trust_map.get(s.get('source_type', 'POS_DEVICE'), 0.5) for s in cluster)
        avg_trust = total_trust / len(cluster) if cluster else 0.0
        
        return {
            "avg_source_trust": avg_trust,
            "has_authoritative_source": any(s.get('source_type') in ["BANK_FEED", "LEDGER_CORE"] for s in cluster),
            "manual_intervention_flag": any(s.get('source_type') == "MANUAL_ENTRY" for s in cluster)
        }

    def _extract_contractual(self, cluster):
        # Mocking contract retrieval
        return {
            "contract_version": "v1.2",
            "is_within_fee_cap": True, # Mock
            "split_consistency": 1.0 # Mock
        }

    def _extract_temporal(self, cluster):
        # Mock temporal analysis
        return {
            "arrival_sequence_valid": True,
            "is_reversed": any(s.get('status') == 'REVERSED' for s in cluster)
        }

    def _extract_behavioral(self, cluster):
        # Mock pattern matching
        return {
            "anomaly_score": 0.1, # Low anomaly
            "peer_group_similarity": 0.85
        }
        
    def to_vector(self) -> Dict[str, float]:
        """Flatten features for the 'Neural' Model"""
        return {
            "amt_std": self.atomic['amount_std_dev'],
            "has_fee": 1.0 if self.atomic['has_fee_signal'] else 0.0,
            "trust": self.reliability['avg_source_trust'],
            "auth_source": 1.0 if self.reliability['has_authoritative_source'] else 0.0,
            "manual": 1.0 if self.reliability['manual_intervention_flag'] else 0.0,
            "reversed": 1.0 if self.temporal['is_reversed'] else 0.0,
            "anomaly": self.behavioral['anomaly_score']
        }


class NeuralInferenceEngine:
    """
    The Core Neural Engine (Upgraded).
    """
    
    def __init__(self):
        # Mock Weights (Pre-trained)
        self.weights = {
            "amt_std": -0.5,     # Higher variance = Lower confidence
            "has_fee": 0.3,      # Fee signal helps triangulation
            "trust": 0.8,        # Trust is key
            "auth_source": 0.6,  # Authoritative source is strong signal
            "manual": -0.4,      # Manual adjustment implies dispute/error
            "reversed": 0.9,     # Reversal signal is deterministic
            "anomaly": -0.6      # Anomaly lowers confidence
        }
        self.bias = 0.2

    def infer_economic_truth(self, cluster: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Input: Raw Cluster
        Output: Calibrated Prediction with confidence bands.
        """
        
        # 1. Feature Engineering
        features = NeuralFeatures(cluster)
        vector = features.to_vector()
        
        # 2. Neural Forward Pass (Simulation)
        raw_logit = self.bias
        explanation_weights = {}
        
        for key, val in vector.items():
            contribution = val * self.weights.get(key, 0.0)
            raw_logit += contribution
            explanation_weights[key] = contribution
            
        # 3. Probability (Sigmoid-ish)
        # We normalize logit to 0-1 range for this simulation
        # Clip logit to avoid OverflowError
        raw_logit = max(min(raw_logit, 100), -100)
        probability = 1 / (1 + math.exp(-raw_logit))
        
        # 4. Calibration (Temperature Scaling)
        # T < 1 makes it sharper (more confident), T > 1 makes it softer
        temperature = 0.8 
        calibrated_conf = prob_to_conf(probability, temperature)
        
        # 5. Threshold Logic (Compliance Bands)
        action = "AUTO_ACCEPT"
        if calibrated_conf < 0.60: action = "HUMAN_REVIEW"
        elif calibrated_conf < 0.80: action = "FLAG_REVIEW"
        elif calibrated_conf < 0.95: action = "SOFT_ACCEPT"
            
        # 6. Value Determination (Heuristic guided by Model)
        inferred_gross = features.atomic['amount_max']
        if features.temporal['is_reversed']:
            inferred_gross = 0.0
            action = "AUTO_ACCEPT" # Reversals are usually final
            calibrated_conf = 0.99
            
        # 7. Explainability
        top_factors = sorted(explanation_weights.items(), key=lambda x: abs(x[1]), reverse=True)[:3]
        explanation = f"Driven by: {', '.join([f'{k}({v:.2f})' for k,v in top_factors])}"
        
        return {
            "inferred_gross": inferred_gross,
            "confidence_score": round(calibrated_conf, 4),
            "confidence_band": action,
            "model_features": vector,
            "explanation": explanation,
            "state": "REVERSED" if features.temporal['is_reversed'] else "SETTLED"
        }

def prob_to_conf(prob, temp):
    # Mock calibration function
    # Enhance the curve
    val = prob ** (1/temp)
    return min(max(val, 0.0), 1.0)
