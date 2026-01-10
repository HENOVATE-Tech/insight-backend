from abc import ABC, abstractmethod
from typing import List, Dict, Any, Generator
from datetime import datetime

class BaseIngestionAdapter(ABC):
    """
    Abstract Base Class for all Ingestion Drivers.
    Contract:
    1. Connect to Source
    2. Fetch Data (Time-windowed)
    3. Normalize to Standard Format
    """

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.api_key = config.get("api_key")
        self.endpoint = config.get("endpoint")
        
        # Security: Prevent SSRF
        if self.endpoint:
            from app.core.security.network_validator import NetworkSecurity
            if not NetworkSecurity.is_safe_host(self.endpoint):
                raise ValueError(f"Security Policy Violation: Host '{self.endpoint}' is blocked.")

    @abstractmethod
    def test_connection(self) -> bool:
        """Verify credentials are valid"""
        pass

    @abstractmethod
    def get_latest_transactions(self, lookback_minutes: int = 15):
        """Fetch transactions from the source"""
        raise NotImplementedError

    def get_schema(self):
        """Return the native schema fields of the source"""
        return {"fields": []}

    def measure_latency(self) -> int:
        """
        Measure the time taken to reach the source in milliseconds.
        Default implementation: override in subclasses if specific health check endpoint exists.
        """
        import time
        start = time.time()
        try:
            # Simple check: try to fetch 1 record or just check connection
            # If test_connection is implemented, use it
            self.test_connection()
            return int((time.time() - start) * 1000)
        except Exception:
            return -1 # Down

    @abstractmethod
    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        """
        Pull transactions within the window.
        Must return RAW dictionaries (normalization happens in Universal Adapter).
        """
        pass

    @abstractmethod
    def fetch_metadata(self) -> Dict[str, Any]:
        """Fetch account balance, currency, etc."""
        pass

    @abstractmethod
    def get_schema(self) -> Dict[str, Any]:
        """
        Return the schema definition for this adapter.
        Used by the Frontend to show 'Detected Source Fields'.
        Returns:
            {
                "fields": [
                    {"name": "field_name", "type": "string", "description": "optional desc"}
                ]
            }
        """
        pass
