import requests
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class XeroAdapter(BaseIngestionAdapter):
    """
    Driver for Xero Accounting API.
    Ingests: Bank Transactions, Invoices.
    """
    BASE_URL = "https://api.xero.com/api.xro/2.0"

    def _headers(self):
        return {
            "Authorization": f"Bearer {self.api_key}", # Xero uses OAuth2 Access Token
            "Accept": "application/json",
            "Xero-Tenant-Id": self.config.get("tenant_id")
        }

    def test_connection(self) -> bool:
        try:
            resp = requests.get(f"{self.BASE_URL}/Organisations", headers=self._headers())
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
                {"name": "BankTransactionID", "type": "string", "description": "Xero ID"},
                {"name": "Date", "type": "datetime", "description": "Transaction Date"},
                {"name": "Status", "type": "string", "description": "Status (AUTHORISED)"},
                {"name": "LineAmountTypes", "type": "string", "description": "Tax Inclusion Type"},
                {"name": "Contact.Name", "type": "string", "description": "Contact Name"},
                {"name": "Total", "type": "float", "description": "Total Amount"},
                {"name": "Reference", "type": "string", "description": "Reference"},
                {"name": "Type", "type": "string", "description": "SPEND or RECEIVE"},
            ]
        }

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        all_txns = []
        
        # 1. Bank Transactions
        page = 1
        while True:
            params = {
                "where": f"Date >= DateTime({start_date.year},{start_date.month},{start_date.day}) && Date <= DateTime({end_date.year},{end_date.month},{end_date.day})",
                "page": page
            }
            resp = requests.get(f"{self.BASE_URL}/BankTransactions", headers=self._headers(), params=params)
             
            if resp.status_code != 200: break
            data = resp.json().get('BankTransactions', [])
            if not data: break
            
            for t in data:
                t['_henovate_source_type'] = 'xero_bank_txn'
                all_txns.append(t)
            
            page += 1
            if len(data) < 100: break

        return all_txns

    def fetch_metadata(self) -> Dict[str, Any]:
        return {}
