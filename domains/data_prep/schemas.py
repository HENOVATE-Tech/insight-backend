from enum import Enum
from typing import Dict, Any, Optional, List
from pydantic import BaseModel
import uuid

class OperationType(str, Enum):
    CLEAN_AUTO = "auto_clean"
    REMOVE_DUPLICATES = "remove_duplicates"
    FILL_MISSING = "fill_missing"
    DROP_MISSING = "drop_missing"
    FILTER = "filter"
    SORT = "sort"
    NORMALIZE_TEXT = "normalize_text"
    RENAME_COLUMN = "rename_column"
    CHANGE_TYPE = "change_type"
    CUSTOM_PYTHON = "custom_python"
    SPLIT_COLUMN = "split_column"

class RuleLogicType(str, Enum):
    PYTHON = "python"
    REGEX = "regex"
    SQL = "sql"

class CleaningRule(BaseModel):
    id: str
    name: str
    type: str # 'transformation' or 'validation'
    description: str
    active: bool
    logicType: RuleLogicType
    script: str

class DryRunRequest(BaseModel):
    input_data: str # JSON string
    rule_ids: Optional[List[str]] = None # If null, use all active rules

class DryRunResponse(BaseModel):
    output_data: str
    success: bool
    error: Optional[str] = None
    logs: List[str] = []

class Operation(BaseModel):
    id: str
    type: OperationType
    params: Dict[str, Any] = {}
    description: str
    python_code: Optional[str] = None
    created_at: Optional[str] = None

class DataPrepSessionResponse(BaseModel):
    session_id: str
    file_info: Dict[str, Any]
    row_count: int
    column_count: int
    columns: List[str]
    preview: List[Dict[str, Any]]
    history: List[Operation] = []
    column_stats: Optional[Dict[str, Any]] = None

class ApplyOperationRequest(BaseModel):
    operation_type: OperationType
    params: Dict[str, Any] = {}
    columns: Optional[List[str]] = None

