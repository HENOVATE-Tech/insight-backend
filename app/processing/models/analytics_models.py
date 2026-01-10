from datetime import datetime

class EntityProfile:
    def __init__(self, entity_id, tenant_id, avg_daily_volume=100.0, std_dev_volume=20.0):
        self.entity_id = entity_id
        self.tenant_id = tenant_id
        self.avg_daily_volume = avg_daily_volume
        self.std_dev_volume = std_dev_volume

class AnomalyEvent:
    def __init__(self, trace_id, entity_id, tenant_id, severity, anomaly_type, metric_name, actual_value, expected_value, deviation_score, human_explanation):
        self.trace_id = trace_id
        self.entity_id = entity_id
        self.tenant_id = tenant_id
        self.severity = severity
        self.anomaly_type = anomaly_type
        self.metric_name = metric_name
        self.actual_value = actual_value
        self.expected_value = expected_value
        self.deviation_score = deviation_score
        self.human_explanation = human_explanation
        self.timestamp = datetime.utcnow()
