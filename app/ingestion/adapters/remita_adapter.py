import requests
import hashlib
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class RemitaAdapter(BaseIngestionAdapter):
    """
    Driver for Remita (SystemSpecs).
    Complex Auth (MD5 Hash of params + API Key).
    """
    BASE_URL = "https://remitademo.net/remita/exapp/api/v1/send/api" # Demo default
    # Prod: https://login.remita.net/remita/exapp/api/v1/send/api

    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.merchant_id = config.get("merchant_id")
        self.api_key = config.get("api_key")
        self.base_url = config.get("endpoint", "https://login.remita.net/remita/exapp/api/v1/send/api")

    def _generate_hash(self, str_to_hash):
        return hashlib.sha512(str_to_hash.encode()).hexdigest()

    def test_connection(self) -> bool:
        # Remita difficult to "Ping", usually we check if we can generate a valid hash
        return bool(self.merchant_id and self.api_key)

    def get_latest_transactions(self, lookback_minutes: int = 15):
        from datetime import timedelta
        end_now = datetime.utcnow()
        start = end_now - timedelta(minutes=lookback_minutes)
        return self.fetch_transactions(start, end_now)

    def get_schema(self) -> Dict[str, Any]:
        return {
            "fields": [
                {"name": "rrr", "type": "string", "description": "Remita Retrieval Reference"},
                {"name": "orderId", "type": "string", "description": "Order ID"},
                {"name": "amount", "type": "float", "description": "Amount"},
                {"name": "transactionTime", "type": "datetime", "description": "Transaction Time"},
                {"name": "status", "type": "string", "description": "Payment Status"},
                {"name": "payerName", "type": "string", "description": "Payer Name"},
                {"name": "payerEmail", "type": "string", "description": "Payer Email"},
            ]
        }

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        # Remita usually requires specific RRR inquiry or bulk dump.
        # Direct date-range fetch is often not standard REST.
        # Assuming we use the "Get Transactions" report endpoint if available.
        # Otherwise, this driver might need to focus on Webhook ingests (PUSH).
        
        # Stub for pull-based Remita (often limited):
        return [] 
        
        # NOTE: Remita is heavily Webhook driven for real-time. 
        # We will rely on Universal Adapter's PUSH handling for Remita mostly.

    def fetch_metadata(self) -> Dict[str, Any]:
        return {}
