#!/bin/bash

# 1. Apply Database Migrations (Auto-Create Tables in Postgres)
echo "Running Database Migrations..."
python migrate_schema.py

# 2. Add Indices
echo "Optimizing Database..."
python optimize_db_indices.py

# 3. Start Celery Worker (Background)
# We use & to run it in the background of this same container
echo "Starting Background Worker..."
celery -A workflows.celery_app worker --loglevel=info &

# 4. Start API Server (Foreground)
# Gunicorn with Uvicorn workers for production performance
echo "Starting API Gateway..."
gunicorn main:app --workers 2 --worker-class uvicorn.workers.UvicornWorker --bind 0.0.0.0:8000
