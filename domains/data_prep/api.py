from fastapi import APIRouter, HTTPException, Depends, Body
from typing import Dict, Any, List, Optional
from app.core.session_manager import session_manager
from app.core.models import UserAccount
from app.core.dependencies import get_current_user
from .schemas import (
    Operation, OperationType, DataPrepSessionResponse, ApplyOperationRequest
)
from .services import DataPrepService
import uuid
import datetime

router = APIRouter(prefix="/data-prep", tags=["Data Preparation"])

@router.post("/workspace/init", response_model=DataPrepSessionResponse)
async def init_workspace(
    dataset_id: str = Body(...),
    file_path: str = Body(...),
    user: UserAccount = Depends(get_current_user)
):
    try:
        session = session_manager.create_session(
            dataset_id=dataset_id,
            user_id=str(user.id),
            file_path=file_path
        )
        
        df = session.df
        preview = df.head(100).fillna("").to_dict(orient="records")
        columns = list(df.columns)
        stats = session.calculate_stats() # Need to add this method or call ops directly
        
        return {
            "session_id": session.session_id,
            "row_count": len(df),
            "column_count": len(columns),
            "columns": columns,
            "column_stats": stats, # New field
            "preview": preview,
            "file_info": {"path": file_path, "name": "Uploaded File"}, # Mock info
            "history": []
        }
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="File not found")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/workspace/{session_id}/grid")
async def get_grid_data(
    session_id: str,
    start: int = 0,
    end: int = 100,
    user: UserAccount = Depends(get_current_user)
):
    session = session_manager.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session expired or invalid")
    
    df_slice = session.df.iloc[start:end]
    data = df_slice.fillna("").to_dict(orient="records")
    
    return {
        "start": start,
        "end": end,
        "data": data,
        "total_rows": len(session.df)
    }

@router.post("/workspace/{session_id}/apply")
async def apply_operation(
    session_id: str,
    payload: ApplyOperationRequest,
    user: UserAccount = Depends(get_current_user)
):
    session = session_manager.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session expired")
    
    try:
        # Merge top-level columns into params
        params = payload.params.copy()
        if payload.columns:
            params['columns'] = payload.columns
            
        python_code = ""
        desc = ""
        cols_str = ", ".join(params.get('columns', []))
        
        if payload.operation_type == OperationType.REMOVE_DUPLICATES:
            python_code = f"df = df.drop_duplicates()"
            desc = "Remove Duplicates"
        elif payload.operation_type == OperationType.FILL_MISSING:
            cols = params.get('columns', [])
            strategy = params.get('strategy', 'value')
            val = params.get('value', 'None')
            python_code = f"df = fill_missing(df, columns={cols}, strategy='{strategy}', value={val})"
            desc = f"Fill Missing ({strategy}) in {cols_str}"
        elif payload.operation_type == OperationType.CLEAN_AUTO:
            python_code = "df = auto_clean(df)"
            desc = "Auto Clean Dataset"
        elif payload.operation_type == OperationType.SPLIT_COLUMN:
             col = payload.params.get('column')
             delim = payload.params.get('delimiter', ',')
             python_code = f"df = split_column(df, '{col}', delimiter='{delim}')"
             desc = f"Split Column '{col}' by '{delim}'"
        elif payload.operation_type == OperationType.SORT:
            col = payload.params.get('column')
            asc = payload.params.get('ascending', True)
            python_code = f"df = df.sort_values(by='{col}', ascending={asc})"
            desc = f"Sort by {col} ({'ASC' if asc else 'DESC'})"
        elif payload.operation_type == OperationType.FILTER:
            query = payload.params.get('query')
            python_code = f"df = df.query('{query}')"
            desc = f"Filter: {query}"
        elif payload.operation_type == OperationType.NORMALIZE_TEXT:
            mode = params.get('mode', 'trim')
            python_code = f"df = normalize_text(df, columns={params.get('columns', [])}, mode='{mode}')"
            desc = f"Text {mode.capitalize()} on {cols_str}"
        elif payload.operation_type == OperationType.DROP_MISSING:
            cols = params.get('columns', [])
            python_code = f"df = df.dropna(subset={cols})"
            desc = f"Drop Missing rows based on {cols_str}"
        elif payload.operation_type == OperationType.CHANGE_TYPE:
            target = params.get('target_type', 'string')
            python_code = f"df = convert_type(df, columns={params.get('columns', [])}, target_type='{target}')"
            desc = f"Change type to {target} for {cols_str}"
        # Add more code generation logic...

        op = Operation(
            id=str(uuid.uuid4()),
            type=payload.operation_type,
            params=params,
            description=desc or str(payload.operation_type),
            python_code=python_code,
            created_at=datetime.datetime.utcnow().isoformat()
        )
        
        new_df = session.apply_operation(op)
        stats = session.calculate_stats()
        
        return {
            "success": True,
            "row_count": len(new_df),
            "preview": new_df.head(100).fillna("").to_dict(orient="records"),
            "column_stats": stats,
            "history": session.history
        }
        
    except Exception as e:
        import traceback
        traceback.print_exc()
        raise HTTPException(status_code=400, detail=str(e))

@router.post("/workspace/{session_id}/undo")
async def undo_last_operation(
    session_id: str,
    user: UserAccount = Depends(get_current_user)
):
    session = session_manager.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session expired")
    
    new_df = session.undo_last_operation()
    
    return {
        "success": True,
        "row_count": len(new_df),
        "preview": new_df.head(100).fillna("").to_dict(orient="records"),
        "history": session.history
    }

@router.get("/workspace/{session_id}/code")
async def get_session_code(
    session_id: str,
    user: UserAccount = Depends(get_current_user)
):
    session = session_manager.get_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session expired")
    
    return {"python_code": session.generate_code()}


# -----------------------------------------------------------------------------
# CLEANING ENGINE LOGIC (Rules & Dry Run)
# -----------------------------------------------------------------------------

# In-Memory Persistence (Mock DB for Demo)
MOCK_RULES_DB: List[Dict] = [
    { "id": '1', "name": 'Standardize Nulls', "type": 'transformation', "active": True, "description": "Converts 'nan', 'null' to real nulls.", "logicType": 'python', "script": "if str(value).lower() in ['nan', 'null', 'n/a']: return None" },
    { "id": '2', "name": 'Trim Whitespace', "type": 'transformation', "active": True, "description": "Removes leading/trailing spaces.", "logicType": 'python', "script": "if isinstance(value, str): return value.strip()\nreturn value" },
    { "id": '3', "name": 'Fix Text Casing', "type": 'transformation', "active": True, "description": "Title Case for names.", "logicType": 'regex', "script": "s/(?:^|\\s)\\S/\\u$&/g" },
    { "id": '4', "name": 'Currency Normalization', "type": 'transformation', "active": True, "description": "Extracts amount.", "logicType": 'python', "script": "import re\nif isinstance(value, str): return float(re.sub(r'[^0-9.]', '', value))\nreturn value" },
]

@router.get("/rules", response_model=List[dict]) # Relaxed response model
async def get_rules():
    return MOCK_RULES_DB

@router.post("/rules")
async def create_rule(
    rule: dict = Body(...)
):
    rule['id'] = str(uuid.uuid4())
    MOCK_RULES_DB.append(rule)
    return rule

@router.put("/rules/{rule_id}")
async def update_rule(
    rule_id: str,
    rule_data: dict = Body(...)
):
    for i, r in enumerate(MOCK_RULES_DB):
        if r['id'] == rule_id:
            # Update fields
            updated = {**r, **rule_data}
            MOCK_RULES_DB[i] = updated
            return updated
    raise HTTPException(status_code=404, detail="Rule not found")

@router.post("/rules/toggle/{rule_id}")
async def toggle_rule(rule_id: str):
    for r in MOCK_RULES_DB:
        if r['id'] == rule_id:
            r['active'] = not r['active']
            return {"success": True, "active": r['active']}
    raise HTTPException(status_code=404, detail="Rule not found")

import re
import json

@router.post("/dry-run", response_model=dict) # DryRunResponse
async def dry_run_rules(
    payload: dict = Body(...) # Should be DryRunRequest
):
    try:
        input_json_str = payload.get('input_data')
        try:
            data = json.loads(input_json_str)
        except:
            return {"success": False, "output_data": "", "error": "Invalid JSON Input"}

        # Determine rules to apply
        # For this demo, we apply global active rules to ALL fields recursively or specific heuristics
        # To make it "Smart", let's traverse the object
        
        active_rules = [r for r in MOCK_RULES_DB if r['active']]
        
        def apply_python_rule(val, script):
            # Safe-ish execution environment
            local_scope = {"value": val, "re": re}
            try:
                # Wrap script in a function to allow 'return'
                wrapped_script = f"def processor(value):\n" + "\n".join([f"    {line}" for line in script.split('\n')]) + "\nresult = processor(value)"
                exec(wrapped_script, {}, local_scope)
                return local_scope.get('result', val)
            except Exception as e:
                # Log error but return original
                return val

        def apply_regex_rule(val, script):
            if not isinstance(val, str): return val
            # Parse sed-like syntax: s/regex/replacement/flags
            # Very basic parser for demo
            if script.startswith("s/"):
                parts = script.split('/')
                if len(parts) >= 3:
                    pattern = parts[1]
                    repl = parts[2]
                    # Python re doesn't support /g (it's default for sub) or /u simply
                    # We just do a standard re.sub
                    return re.sub(pattern, repl, val)
            return val

        # Recursive cleaning function
        def clean_recursive(obj):
            if isinstance(obj, dict):
                return {k: clean_recursive(v) for k, v in obj.items()}
            elif isinstance(obj, list):
                return [clean_recursive(i) for i in obj]
            else:
                # Apply Rules to Scalar Value
                current_val = obj
                for rule in active_rules:
                    if rule['logicType'] == 'python':
                         # Specialized Heuristic for "Text Casing" -> only apply to strings
                         # Specialized Heuristic for "Currency" -> only apply if looks like currency?
                         # For generic engine, we normally apply to mapped columns.
                         # Here we just apply blindly for the "Demo Magic Effect"
                         current_val = apply_python_rule(current_val, rule['script'])
                    elif rule['logicType'] == 'regex':
                         current_val = apply_regex_rule(current_val, rule['script'])
                return current_val

        cleaned_data = clean_recursive(data)
        
        return {
            "success": True,
            "output_data": json.dumps(cleaned_data, indent=2),
            "logs": [f"Applied {len(active_rules)} rules to dataset."]
        }
        
    except Exception as e:
        import traceback
        traceback.print_exc()
        return {
            "success": False, 
            "output_data": "", 
            "error": str(e)
        }
