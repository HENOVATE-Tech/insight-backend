import os
from dotenv import load_dotenv
from celery import Celery

# Load Env
load_dotenv()

# Celery Configuration
# Celery Configuration
# Using SQLite as broker and backend for easier local development on Windows
# without requiring Docker or a separate Redis service.
# CELERY_BROKER_URL = "sqla+sqlite:///celery_broker.sqlite"
# CELERY_RESULT_BACKEND = "db+sqlite:///celery_results.sqlite"

REDIS_URL = "redis://localhost:6379/0"

celery_app = Celery(
    "henovate_intelligence",
    broker=REDIS_URL,
    backend=REDIS_URL,
    include=[
        "workflows.ingestion_tasks",
        "workflows.reconciliation_tasks",
        "workflows.intelligence_tasks",
        "workflows.investigation_tasks",
        "workflows.system_tasks",
        "workflows.notification_tasks",
        "workflows.reporting_tasks",
    ]
)

# Load configuration from config file
celery_app.config_from_object("workflows.celery_config")

if __name__ == '__main__':
    celery_app.start()
