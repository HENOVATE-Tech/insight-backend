import pandas as pd
import uuid
from typing import Dict, Any, Optional, List
from datetime import datetime
import os
from domains.data_prep.schemas import Operation, OperationType

# Import operations locally or pass them in to avoid circular dependency if structure is complex
# Assuming simple structure for now.
# We will need to import the operations class to execute them during replay.
from domains.data_prep.operations import DataPrepOperations

class DataSession:
    def __init__(self, session_id: str, dataset_id: str, user_id: str, df: pd.DataFrame):
        self.session_id = session_id
        self.dataset_id = dataset_id
        self.user_id = user_id
        
        # Immutable Origin
        self.original_df = df.copy() 
        
        # Current State (View)
        self.df = df.copy()
        
        self.created_at = datetime.utcnow()
        self.last_accessed = datetime.utcnow()
        self.history: List[Operation] = []

    def touch(self):
        self.last_accessed = datetime.utcnow()

    def apply_operation(self, operation: Operation) -> pd.DataFrame:
        """
        Applies a new operation to the current state and records it.
        """
        self.touch()
        
        # Execute the single operation on the current DF
        # This is optimization: instead of replaying all, we just apply the new one.
        # But for correctness with "Undo", we must ensure we can replay.
        
        new_df = self._execute_single_op(self.df, operation)
        self.df = new_df
        self.history.append(operation)
        return self.df

    def undo_last_operation(self) -> pd.DataFrame:
        """
        Reverts the last operation by replaying history [0:-1] on original_df.
        """
        self.touch()
        if not self.history:
            return self.df
        
        # Pop last
        self.history.pop()
        
        # Replay
        temp_df = self.original_df.copy()
        for op in self.history:
            temp_df = self._execute_single_op(temp_df, op)
        
        self.df = temp_df
        return self.df

    def _execute_single_op(self, df: pd.DataFrame, op: Operation) -> pd.DataFrame:
        """
        Maps OperationType to DataPrepOperations methods.
        """
        if op.type == OperationType.REMOVE_DUPLICATES:
            return DataPrepOperations.remove_duplicates(df, **op.params)
        elif op.type == OperationType.FILL_MISSING:
            return DataPrepOperations.fill_missing(df, **op.params)
        elif op.type == OperationType.DROP_MISSING:
            # Need to add this to DataPrepOperations if not there, or use pandas directly
            cols = op.params.get('columns', [])
            return df.dropna(subset=cols) if cols else df.dropna()
        elif op.type == OperationType.CLEAN_AUTO:
            return DataPrepOperations.auto_clean(df)
        elif op.type == OperationType.NORMALIZE_TEXT:
            # Bridge 'mode' from UI to 'casing/trim' in operations
            mode = op.params.get('mode', 'trim')
            casing = 'lower'
            trim = True
            remove_punct = False
            
            if mode == 'upper': casing = 'upper'
            elif mode == 'lower': casing = 'lower'
            elif mode == 'title': casing = 'title'
            elif mode == 'trim': casing = None; trim = True
            elif mode == 'remove_punct': casing = None; trim = False; remove_punct = True
            
            return DataPrepOperations.normalize_text(
                df, 
                columns=op.params.get('columns', []), 
                casing=casing, 
                trim=trim,
                remove_punct=remove_punct
            )
        elif op.type == OperationType.CHANGE_TYPE:
             return DataPrepOperations.convert_type(df, **op.params)
        elif op.type == OperationType.SPLIT_COLUMN:
             return DataPrepOperations.split_column(df, **op.params)
        elif op.type == OperationType.SORT:
             return DataPrepOperations.sort_values(df, **op.params)
        elif op.type == OperationType.FILTER:
             return DataPrepOperations.filter_query(df, **op.params)
        # Add other mappings
        return df

    def calculate_stats(self) -> Dict[str, Any]:
        return DataPrepOperations.calculate_profile(self.df)

    def generate_code(self) -> str:
        """
        Generates the full Python script for the current session.
        """
        code = ["import pandas as pd", "import numpy as np", "", "# Load Data", f"# df = pd.read_csv('{self.dataset_id}')", ""]
        
        for op in self.history:
            if op.python_code:
                code.append(f"# {op.description}")
                code.append(op.python_code)
                code.append("")
            else:
                 code.append(f"# Operation: {op.type} (Auto-generated)")
                 # We should ideally have code generation for every op
                 
        return "\n".join(code)

class DataSessionManager:
    _instance = None
    _sessions: Dict[str, DataSession] = {}

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(DataSessionManager, cls).__new__(cls)
        return cls._instance

    def create_session(self, dataset_id: str, user_id: str, file_path: str) -> DataSession:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")

        ext = os.path.splitext(file_path)[1].lower()
        if ext == '.csv':
            df = pd.read_csv(file_path)
        elif ext in ['.xlsx', '.xls']:
            df = pd.read_excel(file_path)
        else:
            raise ValueError(f"Unsupported file type: {ext}")

        session_id = str(uuid.uuid4())
        session = DataSession(session_id, dataset_id, user_id, df)
        self._sessions[session_id] = session
        return session

    def get_session(self, session_id: str) -> Optional[DataSession]:
        session = self._sessions.get(session_id)
        if session:
            session.touch()
        return session

    def close_session(self, session_id: str):
        if session_id in self._sessions:
            del self._sessions[session_id]

session_manager = DataSessionManager()
