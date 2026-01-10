import pandas as pd
from typing import List, Dict, Any, Generator
import os

import numpy as np

class FileParser:
    """
    Handles parsing of uploaded files (CSV, Excel) into dictionaries.
    """
    
    @staticmethod
    def parse_preview(file_path: str, row_limit: int = 5) -> Dict[str, Any]:
        """
        Reads the first few rows to infer columns and samples.
        """
        ext = os.path.splitext(file_path)[1].lower()
        
        try:
            if ext == '.csv':
                df = pd.read_csv(file_path, nrows=row_limit)
            elif ext in ['.xlsx', '.xls']:
                df = pd.read_excel(file_path, nrows=row_limit)
            elif ext == '.json':
                # Try reading line-delimited first, else standard json
                try:
                    df = pd.read_json(file_path, lines=True, nrows=row_limit)
                except ValueError:
                    df = pd.read_json(file_path)
                    if len(df) > row_limit:
                        df = df.head(row_limit)
            else:
                raise ValueError(f"Unsupported file type: {ext}")
            
            # Robust NaN sanitization
            df = df.replace({np.nan: None})
            
            # Robust Serialization (Handles NaN -> null, Timestamp -> ISO string)
            import json
            normalized_samples = json.loads(df.to_json(orient='records', date_format='iso'))
            
            return {
                "columns": list(df.columns),
                "samples": normalized_samples,
                "preview_rows": len(df)
            }
        except Exception as e:
            raise ValueError(f"Failed to parse file: {str(e)}")

    @staticmethod
    def yield_records(file_path: str, chunk_size: int = 1000, sheet_name: str = None, skip_rows: int = 0) -> Generator[Dict[str, Any], None, None]:
        """
        Yields records from the file in chunks.
        """
        ext = os.path.splitext(file_path)[1].lower()
        
        try:
            if ext == '.csv':
                # Use skiprows in read_csv
                for chunk in pd.read_csv(file_path, chunksize=chunk_size, skiprows=skip_rows):
                    chunk = chunk.where(pd.notnull(chunk), None)
                    for record in chunk.to_dict(orient='records'):
                        yield record
            elif ext in ['.xlsx', '.xls']:
                # read_excel doesn't support chunksize easily like read_csv, so we read all or use a generator
                # For Excel, we read the specific sheet
                df = pd.read_excel(file_path, sheet_name=sheet_name if sheet_name else 0, skiprows=skip_rows)
                df = df.where(pd.notnull(df), None)
                
                # Convert Timestamp to str explicitly
                for record in df.to_dict(orient='records'):
                    cleaned_record = {}
                    for k, v in record.items():
                        if hasattr(v, 'isoformat'): # Handles Timestamp, datetime
                            cleaned_record[k] = v.isoformat()
                        else:
                            cleaned_record[k] = v
                    yield cleaned_record
            elif ext == '.json':
                try:
                    for chunk in pd.read_json(file_path, lines=True, chunksize=chunk_size):
                        chunk = chunk.where(pd.notnull(chunk), None)
                        for record in chunk.to_dict(orient='records'):
                            yield record
                except ValueError:
                    df = pd.read_json(file_path)
                    df = df.where(pd.notnull(df), None)
                    for record in df.to_dict(orient='records'):
                        yield record
            else:
                raise ValueError(f"Unsupported file type: {ext}")
        except Exception as e:
            print(f"Error parsing file {file_path}: {e}")
            raise e
