from typing import Tuple

class RuleExecutor:
    """
    The Math Engine.
    Stateless check of values against baselines.
    """
    
    async def check_anomaly(self, value: float, baseline_avg: float, baseline_std: float, flow_direction: str = "UNKNOWN") -> Tuple[bool, str, str, float]:
        """
        Returns: (is_anomaly, rule_version, severity, confidence_score)
        """
        if baseline_std <= 0:
            baseline_std = 1.0 
            
        z_score = (value - baseline_avg) / baseline_std
        abs_z = abs(z_score)
        
        # Rule Set v1.2
        rule_version = "v1.2"
        
        # RECONCILIATION RULE (Strict Outflow Control)
        if flow_direction == "OUTFLOW" and value > (baseline_avg * 5):
             return True, "v1.2-RECON", "CRITICAL", 0.999
        
        if abs_z > 8.0:
            return True, rule_version, "CRITICAL", 0.99
        elif abs_z > 4.5:
            return True, rule_version, "HIGH", 0.85
        elif abs_z > 3.0:
            return True, rule_version, "MEDIUM", 0.60
            
        return False, rule_version, "LOW", 0.0
