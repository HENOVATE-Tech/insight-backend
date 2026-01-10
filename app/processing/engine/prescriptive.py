"""
Prescriptive Engine
Generates autonomous recommendations for system self-healing.
Domain-agnostic: Supports Fintech, IoT, Health, etc.
"""
from typing import List, Dict, Any

class PrescriptiveEngine:
    """
    The Strategist.
    Suggests rule changes and policy calibrations.
    """
    
    def __init__(self, domain: str = "fintech"):
        self.domain = domain
        
    def generate_prescriptions(self, drift_metrics: Dict[str, float]) -> List[Dict[str, Any]]:
        """
        Analyze system drift and suggest fixes based on domain.
        """
        prescriptions = []
        
        # 1. Check for High False Positive Rate
        false_positive_rate = drift_metrics.get("false_positive_rate", 0.05)
        
        if false_positive_rate > 0.15:
            if self.domain == "healthcare":
                 prescriptions.append({
                    "title": "Sensitivity Recalibration",
                    "impact": "Alert Fatigue Reduced",
                    "desc": f"High rate of non-actionable alarms. Recommend adjusting SPo2 trigger lag to {1.0 - false_positive_rate:.2f}s.",
                    "action": "Adjust Trigger",
                    "icon": "Target"
                })
            elif self.domain == "iot":
                 prescriptions.append({
                    "title": "Noise Filter Update",
                    "impact": "Bandwidth Saved",
                    "desc": "Sensor jitter detected. Apply Kalman Filter revision v2.3 to edge nodes.",
                    "action": "Deploy Filter",
                    "icon": "Wifi"
                })
            else: # Fintech/Default
                prescriptions.append({
                    "title": "Trust Calibration",
                    "impact": "Feedback Optimized",
                    "desc": f"Manual dismissals indicate a threshold shift to {1.0 - false_positive_rate:.2f} is required.",
                    "action": "Calibrate",
                    "icon": "Target"
                })
            
        # 2. Check for High Velocity Load
        velocity_load = drift_metrics.get("velocity_load", 0.4)
        if velocity_load > 0.8:
             if self.domain == "healthcare":
                prescriptions.append({
                    "title": "Triage Protocol Escalation",
                    "impact": "ED Overflow Prevented",
                    "desc": "Patient inflow surge detected. Activate Code Yellow diversion protocols.",
                    "action": "Escalate",
                    "icon": "Ambulance"
                })
             elif self.domain == "iot":
                 prescriptions.append({
                    "title": "Edge Throttling",
                    "impact": "Gateway Protected",
                    "desc": "Device swarm activity critical. Enable backpressure on MQTT brokers.",
                    "action": "Throttle",
                    "icon": "Server"
                })
             else:
                 prescriptions.append({
                    "title": "Quarantine Expansion",
                    "impact": "High Efficiency",
                    "desc": "Neural drift suggests increasing the temporal window for velocity checks by 15%.",
                    "action": "Update Policy",
                    "icon": "ShieldAlert"
                })

        # 3. Check for Data Efficacy / Redundancy
        redundency_score = drift_metrics.get("redundancy", 0.2)
        if redundency_score > 0.3:
            if self.domain == "healthcare":
                 prescriptions.append({
                    "title": "EHR Deduplication",
                    "impact": "Storage Optimized",
                    "desc": "Redundant vitals merging enabled for stable observation periods.",
                    "action": "Merge",
                    "icon": "Database"
                })
            else:
                prescriptions.append({
                    "title": "Payload Compression",
                    "impact": "Reduced Latency",
                    "desc": "Current data packets contain 30% redundant feature data. Auto-trimming enabled.",
                    "action": "Deploy Trim",
                    "icon": "Zap"
                })
            
        # Default recommendation if healthy
        if not prescriptions:
             prescriptions.append({
                "title": "System Nominal",
                "impact": "Optimal",
                "desc": "Operations within standard deviation. No intervention required.",
                "action": "Monitor",
                "icon": "CheckCircle"
            })
            
        return prescriptions

    def simulate_impact(self, policy_change: str, load_factor: float, noise_factor: float) -> Dict[str, Any]:
        """
        Simulate the effect of a policy change (Impact Simulation Lab logic)
        Returns time-series data for visualization.
        """
        import random
        import math
        
        base_quarantine = 20
        projected_impact = []
        
        # Generate 12 data points (24h period)
        for i in range(12):
            time_label = f"{i * 2}h"
            
            # Simulated oscillation
            wave = math.sin(i / 2.0) * 5
            
            # Base logic: Higher load = more quarantine, Higher noise = lower accuracy
            q_val = int((base_quarantine * load_factor) + (random.uniform(0, 5) * noise_factor) + wave)
            q_val = max(0, q_val)
            
            acc_val = max(75, 99.5 - (noise_factor * 0.8) - (load_factor * 0.5) + (wave / 10))
            
            projected_impact.append({
                "time": time_label,
                "quarantine": q_val,
                "accuracy": round(acc_val, 2)
            })
            
        max_q = max([d["quarantine"] for d in projected_impact])
        avg_acc = sum([d["accuracy"] for d in projected_impact]) / len(projected_impact)
        
        return {
            "scenario": policy_change,
            "load_factor": load_factor,
            "noise_factor": noise_factor,
            "projected_impact": projected_impact,
            "metrics": {
                "max_quarantine": max_q,
                "avg_accuracy": round(avg_acc, 2),
                "risk_of_false_positives": "HIGH" if (noise_factor > 0.4 or load_factor > 5.0) else "LOW"
            }
        }
