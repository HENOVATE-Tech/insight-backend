
from kombu import Queue

task_queues = (
    Queue("ingestion_fast"),
    Queue("ingestion_heavy"),
    Queue("reconciliation"),
    Queue("intelligence_cpu"),
    Queue("intelligence_gpu"),
    Queue("investigation"),
    Queue("system"),
    Queue("notifications"),
    Queue("dead_letter"),
)

task_default_queue = "ingestion_heavy"
task_default_exchange = "ingestion_heavy"
task_default_routing_key = "ingestion_heavy"

task_routes = {
    "workflows.ingestion_tasks.validate_file": {"queue": "ingestion_fast"},
    "workflows.ingestion_tasks.parse_file": {"queue": "ingestion_heavy"},
    "workflows.ingestion_tasks.process_dataset_task": {"queue": "ingestion_heavy"},
    "workflows.reconciliation_tasks.*": {"queue": "reconciliation"},
    "workflows.intelligence_tasks.cpu_*": {"queue": "intelligence_cpu"},
    "workflows.intelligence_tasks.gpu_*": {"queue": "intelligence_gpu"},
    "workflows.investigation_tasks.*": {"queue": "investigation"},
    "workflows.system_tasks.*": {"queue": "system"},
    "workflows.notification_tasks.*": {"queue": "notifications"},
}

task_acks_late = True
worker_prefetch_multiplier = 1

task_reject_on_worker_lost = True
task_default_delivery_mode = "persistent"

task_annotations = {
    "*": {
        "max_retries": 3,
        "default_retry_delay": 30,
    }
}

task_ignore_result = False

# Risk 1 Mitigation: Memory Constraints
worker_max_memory_per_child = 500000  # Restart worker if it exceeds 500MB
worker_max_tasks_per_child = 50      # Restart worker after 50 tasks (clears pandas fragmentation)

beat_schedule = {
    "run-health-checks-every-5-min": {
        "task": "workflows.system_tasks.run_health_checks",
        "schedule": 300.0, # 5 minutes
    },
    "run-source-polling-every-1-min": {
        "task": "workflows.system_tasks.run_source_polling",
        "schedule": 60.0, # 1 minute
    },
}
