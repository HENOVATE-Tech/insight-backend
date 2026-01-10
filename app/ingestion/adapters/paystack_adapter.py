import requests
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class PaystackAdapter(BaseIngestionAdapter):
    """
    Driver for Paystack API.
    Ingests: Collections (Transactions) & Transfers.
    """
    BASE_URL = "https://api.paystack.co"

    def _headers(self):
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json"
        }

    def test_connection(self) -> bool:
        try:
            # Lightweight call: List first 1 transaction
            resp = requests.get(f"{self.BASE_URL}/transaction?perPage=1", headers=self._headers())
            return resp.status_code == 200
        except:
            return False

    def get_latest_transactions(self, lookback_minutes: int = 15):
        from datetime import timedelta
        end_now = datetime.utcnow()
        start = end_now - timedelta(minutes=lookback_minutes)
        return self.fetch_transactions(start, end_now)

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        """
        Paystack Pagination is page-based.
        Flow:
        1. Fetch Transactions (Collections)
        2. Fetch Transfers (Payouts) - Optional based on config
        """
        all_txns = []
        
        # 1. Collections (Inflow)
        page = 1
        while True:
            params = {
                "from": start_date.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                "to": end_date.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                "perPage": 100,
                "page": page
            }
            resp = requests.get(f"{self.BASE_URL}/transaction", headers=self._headers(), params=params)
            if resp.status_code != 200: break
            
            data = resp.json().get('data', [])
            if not data: break
            
            # Enrich with source_type for Universal Adapter to identify flow
            for t in data:
                t['_henovate_source_type'] = 'paystack_collection'
                all_txns.append(t)
            
            page += 1
            if len(data) < 100: break # End of list

        # 2. Transfers (Outflow)
        if self.config.get("include_transfers", True):
            page = 1
            while True:
                params = {
                    "from": start_date.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    "to": end_date.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    "perPage": 100,
                    "page": page
                }
                resp = requests.get(f"{self.BASE_URL}/transfer", headers=self._headers(), params=params)
                if resp.status_code != 200: break
                
                data = resp.json().get('data', [])
                if not data: break
                
                for t in data:
                    t['_henovate_source_type'] = 'paystack_transfer'
                    all_txns.append(t)
                
                page += 1
                if len(data) < 100: break

        return all_txns

    def fetch_metadata(self) -> Dict[str, Any]:
        """Get Balance"""
        try:
            resp = requests.get(f"{self.BASE_URL}/balance", headers=self._headers())
            if resp.status_code == 200:
                return resp.json().get('data', [])
            return {}
        except:
            return {}

    def get_schema(self) -> Dict[str, Any]:
        """
        Paystack Standard Schema (Collections & Transfers)
        """
        return {
            "fields": [
                {"name": "id", "type": "integer", "description": "Unique Paystack ID"},
                {"name": "domain", "type": "string", "description": "Environment (live/test)"},
                {"name": "status", "type": "string", "description": "Transaction Status (success/failed)"},
                {"name": "reference", "type": "string", "description": "Transaction Reference"},
                {"name": "amount", "type": "integer", "description": "Amount in Kobo (Minor Unit)"},
                {"name": "message", "type": "string", "description": "Response Message"},
                {"name": "gateway_response", "type": "string", "description": "Gateway Response"},
                {"name": "paid_at", "type": "datetime", "description": "Payment Date"},
                {"name": "created_at", "type": "datetime", "description": "Creation Date"},
                {"name": "channel", "type": "string", "description": "Payment Channel (card, bank, ussd)"},
                {"name": "currency", "type": "string", "description": "Currency Code (NGN)"},
                {"name": "ip_address", "type": "string", "description": "Payer IP Address"},
                {"name": "metadata", "type": "json", "description": "Custom Metadata"},
                {"name": "fees", "type": "integer", "description": "Processing Fee"},
                {"name": "customer.email", "type": "string", "description": "Customer Email"},
                {"name": "customer.customer_code", "type": "string", "description": "Customer Code"},
                {"name": "authorization.authorization_code", "type": "string", "description": "Card Auth Code"},
                {"name": "authorization.bin", "type": "string", "description": "Card BIN"},
                {"name": "authorization.last4", "type": "string", "description": "Card Last 4 Digits"},
                {"name": "authorization.bank", "type": "string", "description": "Card Issuer Bank"},
            ]
        }
