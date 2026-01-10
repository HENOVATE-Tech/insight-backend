from fastapi import APIRouter
from pydantic import BaseModel
from typing import List

router = APIRouter()

class TransformStats(BaseModel):
    throughput: str
    successRate: str
    activeRules: str
    avgLatency: str

class TransformRule(BaseModel):
    id: str
    name: str
    type: str
    status: str
    performance: str
    lastRun: str

@router.get("/processing/transformation/stats", response_model=TransformStats)
async def get_transform_stats():
    # Return zero/empty state for now as there is no real processing yet
    return {
        "throughput": "0",
        "successRate": "0%",
        "activeRules": "0",
        "avgLatency": "0ms"
    }

@router.get("/processing/transformation/rules", response_model=List[TransformRule])
async def get_transform_rules():
    return []

@router.post("/processing/transformation/simulate")
async def simulate_transform(payload: dict):
    return {"status": "success", "message": "Simulation skipped (No data)"}
