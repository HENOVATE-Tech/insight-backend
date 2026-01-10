"""
Causal Inference & Explainability Engine (XAI)
Synthesizes statistical deviations into human-readable causal chains.
Domain-agnostic: Supports Fintech, IoT, Health, etc.
"""
from typing import Dict, List, Any

class ExplanationEngine:
    """
    The Narrator.
    Converts vector anomalies into Causal Logic for ANY domain.
    """
    
    def __init__(self, domain: str = "fintech"):
        self.domain = domain
        self.lexicon = self._get_lexicon(domain)

    def _get_lexicon(self, domain: str) -> Dict[str, Any]:
        """
        Returns domain-specific terminology.
        """
        definitions = {
            "fintech": {
                "velocity": "Temporal Spike",
                "amount": "Volume Surge",
                "behavior": "Pattern Drift",
                "peer": "Peer Deviation",
                "desc_velocity": "Extreme acceleration in transaction frequency.",
                "desc_amount": "Transaction value exceeds 3-sigma of historical mean.",
                "desc_behavior": "Drastic shift in receiver diversity or location.",
                "entity": "Signal",
                "event": "Threshold Breach"
            },
            "healthcare": {
                "velocity": "Rapid Onset",
                "amount": "Vital Spike",
                "behavior": "Circadian Rhythm Break",
                "peer": "Cohort Deviation",
                "desc_velocity": "Sudden acceleration in biometric frequency.",
                "desc_amount": "Reading exceeds critical safety threshold.",
                "desc_behavior": "Patient activity does not match recovery profile.",
                "entity": "Patient Monitor",
                "event": "Clinical Alert"
            },
            "iot": {
                "velocity": "High Frequency Output",
                "amount": "Voltage/Pressure Surge",
                "behavior": "Operational Drift",
                "peer": "Cluster Variance",
                "desc_velocity": "Sensor reporting rate exceeds bandwidth allocation.",
                "desc_amount": "Telemetry value outside operational safety limits.",
                "desc_behavior": "Device state transition invalid.",
                "entity": "Sensor Node",
                "event": "Hardware Fault"
            }
        }
        return definitions.get(domain, definitions["fintech"])

    def generate_causal_chain(self, risk_factors: Dict[str, float]) -> List[Dict[str, str]]:
        """
        Generates a directed graph of Cause -> Event -> Effect
        """
        chain = []
        
        if not risk_factors:
            return []
            
        root_cause_key = max(risk_factors, key=risk_factors.get)
        root_score = risk_factors[root_cause_key]
        
        if root_score < 0.1:
            return []
            
        # Map technical keys to lexicon
        label_map = {
            "velocity_risk": self.lexicon["velocity"],
            "amount_risk": self.lexicon["amount"],
            "behavioral_risk": self.lexicon["behavior"],
            "peer_group_risk": self.lexicon["peer"],
            "time_pattern_risk": "Temporal Anomaly",
            "data_quality_risk": "Integrity Violation"
        }
        
        # Node 1: Root Cause
        chain.append({
            "label": label_map.get(root_cause_key, "Unknown Factor"),
            "type": "CAUSE",
            "color": "blue"
        })
        
        # Node 2: The Event
        if root_score > 0.8:
            chain.append({"label": f"Critical {self.lexicon['event']}", "type": "EVENT", "color": "orange"})
        elif root_score > 0.5:
             chain.append({"label": "Warning Threshold", "type": "EVENT", "color": "orange"})
             
        # Node 3: The Effect
        chain.append({"label": "Classification: Anomaly", "type": "EFFECT", "color": "red"})
        
        return chain

    def calculate_shap_values(self, risk_factors: Dict[str, float]) -> List[Dict[str, Any]]:
        """
        Simulates SHAP values with domain-aware descriptions.
        """
        if not risk_factors:
            return []
            
        total_risk = sum(risk_factors.values())
        if total_risk == 0:
            return []
            
        shap_values = []
        
        descriptions = {
            "velocity_risk": self.lexicon["desc_velocity"],
            "amount_risk": self.lexicon["desc_amount"],
            "behavioral_risk": self.lexicon["desc_behavior"],
            "peer_group_risk": f"Entity operating outside {self.lexicon['peer']} norms.",
            "time_pattern_risk": "Activity detected outside normal operational windows.",
            "new_entity_penalty": "Lack of historical baseline or trust anchor."
        }
        
        for factor, score in risk_factors.items():
            if score > 0.1:
                impact = int((score / total_risk) * 100)
                
                shap_values.append({
                    "label": factor.replace("_", " ").title(),
                    "impact": impact,
                    "desc": descriptions.get(factor, "Contributed to overall anomaly score."),
                    "color": "bg-red-500 shadow-red-500/20" if impact > 20 else "bg-orange-500 shadow-orange-500/20"
                })
                
        # Inject negative attribution (Safety/Trust factors)
        if risk_factors.get("amount_risk", 0) < 0.2:
             shap_values.append({
                    "label": "Within Safety Limits",
                    "impact": -15,
                    "desc": "Magnitude is within standard variance.",
                    "color": "bg-emerald-500 shadow-emerald-500/20"
                })
                
        return sorted(shap_values, key=lambda x: abs(x['impact']), reverse=True)

    def generate_narrative(self, entity_id: str, risk_factors: Dict[str, float], overall_score: float) -> str:
        """
        Generates the Context-Aware Narrative.
        """
        if overall_score < 0.5:
             return f"The {self.lexicon['entity']} {entity_id} is currently stable. Monitoring for potential drift."
             
        primary_factor = max(risk_factors, key=risk_factors.get)
        
        reasons = {
            "velocity_risk": self.lexicon["velocity"].lower(),
            "amount_risk": self.lexicon["amount"].lower(),
            "behavioral_risk": self.lexicon["behavior"].lower(),
            "peer_group_risk": self.lexicon["peer"].lower()
        }
        
        reason_text = reasons.get(primary_factor, "complex pattern violation")
        
        return f"The {self.lexicon['entity']} {entity_id} was flagged primarily due to {reason_text}. The model observed a multivariate outlier index of {overall_score * 10:.1f}. This behavior indicates a non-linear deviation from the established baseline, suggesting a high probability of {self.lexicon['event']}."
