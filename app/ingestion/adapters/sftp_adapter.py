try:
    import paramiko
except ImportError:
    paramiko = None

import csv
import io
from datetime import datetime
from typing import List, Dict, Any
from app.ingestion.adapters.base_adapter import BaseIngestionAdapter

class SFTPAdapter(BaseIngestionAdapter):
    """
    Driver for Secure FTP (Legacy Banks).
    Reads CSV/MT940 files from remote folder.
    """

    def _get_sftp_client(self):
        if not paramiko:
            raise ImportError("paramiko is required for SFTPAdapter. Please install it.")
        
        transport = paramiko.Transport((self.config['host'], int(self.config.get('port', 22))))
        transport.connect(username=self.config['username'], password=self.config['password'])
        return paramiko.SFTPClient.from_transport(transport)

    def test_connection(self) -> bool:
        try:
            client = self._get_sftp_client()
            client.listdir('.')
            client.close()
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
                {"name": "Date", "type": "string", "description": "Transaction Date"},
                {"name": "Amount", "type": "string", "description": "Transaction Amount"},
                {"name": "Description", "type": "string", "description": "Narration"},
                {"name": "Reference", "type": "string", "description": "Transaction Reference"},
                {"name": "Sender", "type": "string", "description": "Sender Name"},
                {"name": "Receiver", "type": "string", "description": "Receiver Name"},
            ]
        }

    def fetch_transactions(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        client = self._get_sftp_client()
        remote_path = self.config.get('folder_path', '/reports')
        
        all_txns = []
        
        try:
            files = client.listdir(remote_path)
            # Naive implementation: Read ALL CSVs. 
            # Real prod would track processed files or check file modification time matches window.
            
            for filename in files:
                if filename.endswith('.csv'):
                    with client.open(f"{remote_path}/{filename}", 'r') as f:
                         # Read CSV
                         content = f.read().decode('utf-8')
                         reader = csv.DictReader(io.StringIO(content))
                         for row in reader:
                             row['_henovate_source_type'] = 'sftp_csv_row'
                             row['_source_file'] = filename
                             all_txns.append(row)
        finally:
            client.close()

        return all_txns

    def fetch_metadata(self) -> Dict[str, Any]:
        return {}
