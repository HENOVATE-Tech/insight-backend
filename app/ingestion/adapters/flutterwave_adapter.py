import requests
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class FlutterwaveAdapter(BaseIngestionAdapter):
    """
    Driver for Flutterwave API (v3).
    """
    BASE_URL = "https://api.flutterwave.com/v3"

    def _headers(self):
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json"
        }

    def test_connection(self) -> bool:
        try:
            resp = requests.get(f"{self.BASE_URL}/transactions", params={"limit": 1}, headers=self._headers())
            return resp.status_code == 200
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
                {"name": "id", "type": "integer", "description": "Flutterwave ID"},
                {"name": "tx_ref", "type": "string", "description": "Transaction Reference"},
                {"name": "flw_ref", "type": "string", "description": "Flutterwave Reference"},
                {"name": "amount", "type": "float", "description": "Amount"},
                {"name": "currency", "type": "string", "description": "Currency Code"},
                {"name": "status", "type": "string", "description": "Payment Status"},
                {"name": "charge_type", "type": "string", "description": "Card/Bank/Momo"},
                {"name": "created_at", "type": "datetime", "description": "Timestamp"},
                {"name": "customer.email", "type": "string", "description": "Payer Email"},
                {"name": "customer.name", "type": "string", "description": "Payer Name"},
            ]
        }

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        all_txns = []
        page = 1
        
        while True:
            params = {
                "from": start_date.strftime("%Y-%m-%d"),
                "to": end_date.strftime("%Y-%m-%d"),
                "status": "successful", # We usually only want successful ones for recon
                "page": page
            }
            resp = requests.get(f"{self.BASE_URL}/transactions", headers=self._headers(), params=params)
            
            if resp.status_code != 200: break
            data = resp.json().get('data', [])
            
            # API variability handling (sometimes data is list, sometimes dict with pagination meta)
            # FLW v3 'data' key usually contains the list directly in this endpoint
            
            if not data: break
            
            for t in data:
                t['_henovate_source_type'] = 'flutterwave_transaction'
                all_txns.append(t)
                
            page += 1
            if len(data) < 10: break # Default limit often small

        return all_txns

    def fetch_metadata(self) -> Dict[str, Any]:
        """Check Wallet Balance"""
        try:
            # Requires explicit currency usually, defaulting to NGN
            resp = requests.get(f"{self.BASE_URL}/balances/NGN", headers=self._headers())
            if resp.status_code == 200:
                return resp.json().get('data', {})
            return {}
        except:
            return {}
