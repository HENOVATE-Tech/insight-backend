import requests
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class RestAdapter(BaseIngestionAdapter):
    """
    Driver for Generic REST APIs.
    Supports GET (Polling) interactions.
    """

    def _headers(self):
        headers = {
             "Content-Type": "application/json",
             "User-Agent": "Henovate-Insight/1.0" 
        }
        # Ignore placeholders often used in UI
        if self.api_key and str(self.api_key).strip() not in ["optional_if_public", "", "********"]:
             # Basic Bearer default, can be customized via config if needed later
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    def test_connection(self) -> bool:
        try:
            # Basic connectivity check
            resp = requests.get(self.endpoint, headers=self._headers(), timeout=10)
            return resp.status_code in [200, 201, 202]
        except:
            return False

    def get_latest_transactions(self, lookback_minutes: int = 15):
        # Forward to fetch_transactions for simplicity
        return self.fetch_transactions(datetime.utcnow(), datetime.utcnow())

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        """
        Generic Fetch.
        Does not support complex pagination (yet).
        Simply hits the endpoint and expects a list or a dict with a list.
        """
        print(f"🌍 [RestAdapter] Hits: {self.endpoint}")
        
        try:
            # We ignore dates for generic APIs unless we know the query param schema
            # Future: Use config to map { "start_param": "from", "end_param": "to" }
            headers = self._headers()
            resp = requests.get(self.endpoint, headers=headers, timeout=30)
            
            if resp.status_code != 200:
                msg = f"API Error {resp.status_code}: {resp.text[:100]}"
                print(f"⚠️ [RestAdapter] {msg}")
                raise Exception(msg)

            data = resp.json()

            # Smart Unpacking: Handle both [ ... ] and { "data": [ ... ] } and { "results": [ ... ] }
            if isinstance(data, list):
                return data
            elif isinstance(data, dict):
                for key in ['data', 'results', 'items', 'events', 'transactions']:
                    if key in data and isinstance(data[key], list):
                        return data[key]
                # Fallback: Treat the single dict as one record (unlikely for "transactions" but possible)
                return [data]
            
            return []
        except Exception as e:
            print(f"❌ [RestAdapter] Fetch Error: {e}")
            return []

    def fetch_metadata(self) -> Dict[str, Any]:
        return {}

    def get_schema(self) -> Dict[str, Any]:
        """
        Dynamically infer schema by fetching 1 record.
        """
        print(f"🔍 [RestAdapter] Detecting schema for: {self.endpoint}")
        try:
            records = self.fetch_transactions(datetime.utcnow(), datetime.utcnow())
            if not records:
                print("⚠️ [RestAdapter] No records found during schema detection.")
                return {"fields": []}
            
            sample = records[0]
            fields = []
            
            def flatten(item, parent_key=''):
                if isinstance(item, dict):
                    for k, v in item.items():
                        new_key = f"{parent_key}.{k}" if parent_key else k
                        if isinstance(v, dict):
                            flatten(v, new_key)
                        elif isinstance(v, list) and len(v) > 0:
                            # Sample first item of list if it's a dict
                            if isinstance(v[0], dict):
                                flatten(v[0], new_key)
                        else:
                            fields.append({
                                "name": new_key,
                                "type": "string" if isinstance(v, str) else "integer" if isinstance(v, int) else "json",
                                "description": "Inferred Field"
                            })
                elif isinstance(item, list) and len(item) > 0:
                    flatten(item[0], parent_key)
            
            flatten(sample)
            print(f"✅ [RestAdapter] Detected {len(fields)} fields.")
            return {"fields": fields[:100]} # Increased limit
        except Exception as e:
            msg = str(e)
            print(f"❌ [RestAdapter] Schema Detection Failed: {msg}")
            return {"fields": [], "error": f"Connection Failed: {msg}"}
