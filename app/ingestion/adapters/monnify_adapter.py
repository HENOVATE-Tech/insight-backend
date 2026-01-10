import requests
import base64
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class MonnifyAdapter(BaseIngestionAdapter):
    """
    Driver for Monnify API.
    Monnify uses OAuth2 (Basic Auth to get Bearer Token).
    """
    # Environment switch needed usually, defaulting to Prod
    BASE_URL = "https://api.monnify.com/api/v1"

    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.api_key = config.get("api_key") # API Key
        self.secret_key = config.get("secret_key") # Secret Key
        self._token = None

    def _get_token(self):
        """Monnify requires Login first to get Bearer"""
        if self._token: return self._token
        
        creds = f"{self.api_key}:{self.secret_key}"
        b64_creds = base64.b64encode(creds.encode()).decode()
        
        resp = requests.post(
            f"{self.BASE_URL}/auth/login",
            headers={"Authorization": f"Basic {b64_creds}"}
        )
        if resp.status_code == 200:
            self._token = resp.json()['responseBody']['accessToken']
            return self._token
        raise Exception("Monnify Auth Failed")

    def _headers(self):
        return {
            "Authorization": f"Bearer {self._get_token()}",
            "Content-Type": "application/json"
        }

    def test_connection(self) -> bool:
        try:
            self._get_token()
            return True
        except:
            return False

    def get_latest_transactions(self, lookback_minutes: int = 15):
        from datetime import timedelta
        end_now = datetime.utcnow()
        start = end_now - timedelta(minutes=lookback_minutes)
        return self.fetch_transactions(start, end_now)

    def get_schema(self) -> Dict[str, Any]:
        return {
            "fields": [
                {"name": "transactionReference", "type": "string", "description": "Monnify Reference"},
                {"name": "paymentReference", "type": "string", "description": "Payment Reference"},
                {"name": "amount", "type": "float", "description": "Amount Paid"},
                {"name": "currencyCode", "type": "string", "description": "Currency"},
                {"name": "paymentStatus", "type": "string", "description": "Status (PAID)"},
                {"name": "createdOn", "type": "datetime", "description": "Date Created"},
                {"name": "customerName", "type": "string", "description": "Customer Name"},
                {"name": "customerEmail", "type": "string", "description": "Customer Email"},
                {"name": "paymentMethod", "type": "string", "description": "Method"},
            ]
        }

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        all_txns = []
        page = 0 # Monnify is 0-indexed often
        size = 50
        
        while True:
            params = {
                "page": page,
                "size": size,
                # Monnify format might vary, checking standard docs
                # Usually no date filter on list endpoint, might need to filter client-side
                # or use specific search endpoint. Assuming search endpoint availability:
            }
            # Note: Monnify often separates Disbursements and Collections strictly
            
            # 1. Collections
            resp = requests.get(f"{self.BASE_URL}/transactions/search", headers=self._headers(), params=params)
             # If date filter supported: &from=...&to=...
             
            if resp.status_code != 200: break
            body = resp.json().get('responseBody', {})
            content = body.get('content', [])
            
            if not content: break
            
            for t in content:
                # Client-side date check if API doesn't support strict range
                created = t.get('createdOn') # "2024-05-20 10:00:00"
                # TODO: Parse and filter strictly if needed
                
                t['_henovate_source_type'] = 'monnify_collection'
                all_txns.append(t)
            
            if len(content) < size: break
            page += 1

        return all_txns

    def fetch_metadata(self) -> Dict[str, Any]:
        return {} # Wallet balance check specific to Monnify Disburse
