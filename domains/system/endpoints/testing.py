from fastapi import APIRouter, HTTPException, Depends, Body
from typing import List, Dict, Any
import random
from datetime import datetime, timedelta
from app.core.models import UserAccount
from app.core.dependencies import get_current_user

router = APIRouter()

# --- Mock Data Generation ---
TX_TYPES = ["DEBIT", "CREDIT", "TRANSFER", "FEE", "TAX"]
CHANNELS = ["WEB", "MOBILE", "POS", "ATM", "API"]
STATUSES = ["SUCCESS", "FAILED", "PENDING", "REVERSED"]

def generate_mock_transaction(idx: int):
    amt = round(random.uniform(10.0, 50000.0), 2)
    return {
        "external_id": f"TX_{random.randint(100000, 999999)}_{idx}",
        "amount": amt,
        "currency": random.choice(["NGN", "USD", "GBP"]),
        "type": random.choice(TX_TYPES),
        "status": random.choice(STATUSES),
        "channel": random.choice(CHANNELS),
        "sender_name": "Mock Sender",
        "beneficiary_name": "Mock Receiver",
        "timestamp": (datetime.now() - timedelta(minutes=random.randint(0, 10000))).isoformat(),
        "metadata": {
            "node_id": f"node_{random.randint(1, 10)}",
            "lat": random.uniform(6.0, 7.0),
            "lng": random.uniform(3.0, 4.0)
        }
    }

@router.get("/test/pull")
async def pull_mock_data(limit: int = 100, user: UserAccount = Depends(get_current_user)):
    """
    Simulates a Pull API.
    Returns a batch of random transactions for testing your integration.
    """
    data = [generate_mock_transaction(i) for i in range(limit)]
    return {
        "status": "success",
        "count": len(data),
        "data": data,
        "source": "HENOVATE_MOCK_ENGINE",
        "notices": ["This is non-production simulation data."]
    }

@router.post("/test/push")
async def push_mock_data(
    data: List[Dict[str, Any]] = Body(...),
    user: UserAccount = Depends(get_current_user)
):
    """
    Simulates a Push API.
    Accepts any JSON list and returns success if format is valid.
    """
    received_count = len(data)
    # Simulate processing logic
    return {
        "status": "accepted",
        "message": f"Successfully received {received_count} records.",
        "ingestion_id": f"SIM_{random.randint(1000, 9999)}",
        "processing_time_ms": random.randint(5, 50),
        "tenant_id": user.tenant_id
    }

@router.get("/test/schema")
async def get_test_schema():
    """Returns the expected schema for the Push API"""
    return {
        "required_fields": ["external_id", "amount", "currency"],
        "optional_fields": ["type", "status", "sender_name", "beneficiary_name", "timestamp", "metadata"],
        "formats": {
            "amount": "float/number",
            "timestamp": "ISO-8601 string",
            "metadata": "object"
        }
    }
