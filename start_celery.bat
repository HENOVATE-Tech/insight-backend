@echo off
REM Henovate Insight - Celery Worker Startup Script
REM This starts Celery workers for high-performance processing

echo.
echo ========================================
echo   HENOVATE INSIGHT - CELERY WORKERS
echo ========================================
echo.

REM Check if Redis is running
echo [1/3] Checking Redis connection...
python -c "import redis; r=redis.Redis(); r.ping(); print('✅ Redis is running')" 2>nul
if errorlevel 1 (
    echo ❌ Redis is NOT running!
    echo.
    echo Please start Redis first:
    echo   Option 1: docker run -d -p 6379:6379 redis
    echo   Option 2: Start redis-server.exe
    echo   Option 3: Start Memurai service
    echo.
    pause
    exit /b 1
)

echo.
echo [2/3] Activating virtual environment...
call venv\Scripts\activate

echo.
echo [3/3] Starting Celery workers (20 workers)...
echo.
echo 🚀 Celery is starting...
echo 📊 Concurrency: 20 workers
echo 🎯 Queue: ingestion
echo.
echo Press Ctrl+C to stop workers
echo ========================================
echo.

celery -A workflows.celery_app worker --pool=solo --concurrency=20 --loglevel=info

echo.
echo Workers stopped.
pause
