
from prometheus_client import Counter, Histogram, Gauge

# Labels typically used: method, endpoint, status_code, tenant_id
COMMON_LABELS = ["method", "endpoint", "status"]

# Request Metrics
REQUEST_COUNT = Counter(
    "http_requests_total",
    "Total number of HTTP requests",
    COMMON_LABELS + ["tenant_tier"]
)

REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"]
)

# System Metrics
ACTIVE_CONNECTIONS = Gauge(
    "active_connections",
    "Number of active WebSocket/HTTP connections"
)

# Celery / Job Metrics (To be updated by workers)
JOB_QUEUE_DEPTH = Gauge(
    "job_queue_depth",
    "Current depth of Celery queues",
    ["queue_name"]
)

JOB_PROCESSING_TIME = Histogram(
    "job_processing_seconds",
    "Time taken to process background jobs",
    ["task_name", "status"]
)
