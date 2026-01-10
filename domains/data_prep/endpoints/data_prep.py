import os
import shutil
import uuid
from typing import List, Optional, Literal
from datetime import datetime

import pandas as pd
import numpy as np
from fastapi import APIRouter, Depends, HTTPException, UploadFile, File, Form, BackgroundTasks
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from infrastructure.database.session import get_db
from app.core.dependencies import get_current_user, log_audit_action
from app.core.models import UserAccount, Dataset
from app.services.data_prep_service import DataPrepService

router = APIRouter()

# --- Validations & Models ---

class InitRequest(BaseModel):
    dataset_id: str
    file_id: Optional[str] = None
    file_path: str  # Absolute or relative path to source file
    sheet_name: Optional[str] = None

class OperationRequest(BaseModel):
    operation_type: str
    columns: Optional[List[str]] = None
    params: Optional[dict] = {}

# In-Memory Cache REMOVED - Using DataPrepService with Persistence
# SESSIONS = {} 

@router.post("/workspace/init")
async def init_workspace(
    payload: InitRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    try:
        # 1. Resolve Target File Path
        target_path = payload.file_path
        abs_root = os.getcwd()

        def resolve_abs(p: str) -> str:
            if not p: return ""
            if os.path.isabs(p): return p
            # Try joining with abs_root
            return os.path.join(abs_root, p)

        if target_path:
            target_path = resolve_abs(target_path)

        # 2. Path Validation & Fallback
        if not target_path or not os.path.exists(target_path):
            # Query Dataset model for the path
            try:
                result = await db.execute(select(Dataset).where(Dataset.dataset_id == payload.dataset_id))
                ds = result.scalars().first()
                if ds and ds.file_manifest:
                    # Find file in manifest by ID or Name
                    for f in ds.file_manifest:
                        if f.get('id') == payload.file_id or f.get('name') == os.path.basename(payload.file_path or ""):
                            candidate = f.get('path')
                            if candidate:
                                abs_candidate = resolve_abs(candidate)
                                if os.path.exists(abs_candidate):
                                    target_path = abs_candidate
                                    break
                
                # Still not found? Try a direct search in the uploads folder for this dataset
                if not os.path.exists(target_path or ""):
                    eff_tenant = user.tenant_id
                    filename = os.path.basename(payload.file_path or "")
                    if filename:
                        alt_path = os.path.join(abs_root, "uploads", str(eff_tenant), payload.dataset_id, filename)
                        if os.path.exists(alt_path):
                            target_path = alt_path
            except Exception as e:
                print(f"Path resolution fallback failed: {e}")

        if not target_path or not os.path.exists(target_path):
             raise HTTPException(status_code=404, detail=f"File not found on server. Resolved to: {target_path}")

        # 3. Use DataPrepService for Session Init
        result_data = await DataPrepService.init_session(
            db=db,
            user_id=user.user_id,
            tenant_id=user.tenant_id,
            dataset_id=payload.dataset_id,
            file_path=target_path,
            file_id=payload.file_id,
            sheet_name=payload.sheet_name
        )

        # 4. Audit Log
        await log_audit_action(
            db=db,
            user_id=user.user_id,
            tenant_id=user.tenant_id,
            action="WORKSPACE_INIT",
            details={
                "resource_type": "DATASET",
                "resource_id": payload.dataset_id,
                "file": target_path,
                "session_id": result_data["session_id"]
            }
        )

        return result_data

    except Exception as e:
        import traceback
        print(f"FATAL ERROR in init_workspace: {e}")
        traceback.print_exc()
        if isinstance(e, HTTPException): raise e
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/workspace/{session_id}/apply")
async def apply_operation(
    session_id: str, 
    op: OperationRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    try:
        result = await DataPrepService.apply_operation(
            db=db,
            session_id=session_id,
            operation_type=op.operation_type,
            params=op.params or {},
            columns=op.columns or [],
            audit_user_id=user.user_id,
            audit_tenant_id=user.tenant_id
        )
        
        # Audit Log is now handled atomically inside apply_operation
        return result

    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    except Exception as e:
        import traceback
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/workspace/{session_id}/undo")
async def undo_operation(session_id: str):
    session = SESSIONS.get(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    
    # Simple Undo: Replay from original (inefficient for large data but safe)
    # Or pop last.
    if len(session.history) > 0:
        session.history.pop()
        # In real app, we'd replay. Here we can't easily undo without storing states.
        # For this MVP, let's just Reset to Original to prove concept, OR keep history states.
        # Ideally: SESSIONS should store stack of DFs? Heavy memory.
        # Hack: Reset to original and Replay remaining history.
        temp_df = session.original_df.copy()
        # Replay logic would go here... for now, clear to original (Hard Undo) if stack naive.
        # Let's just say "Undo not fully supported in MVP without heavy state" or implementing simple revert?
        # Let's just return original for now to allow "Reset".
        session.current_df = session.original_df # Placeholder
    
    preview_df = session.current_df.replace({np.nan: None})
    return {
        "preview": preview_df.head(100).to_dict(orient='records'),
        "history": session.history
    }

@router.get("/workspace/{session_id}/code")
async def get_code(
    session_id: str,
    db: AsyncSession = Depends(get_db)
):
    code = await DataPrepService.get_code(db, session_id)
    return {
        "python_code": code if code else "# Write your custom pandas transformations here...\nimport pandas as pd\n\ndef transform(df):\n    # df is your dataframe\n    return df"
    }

@router.post("/workspace/{session_id}/finalize")
async def finalize_workspace(
    session_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    try:
        result = await DataPrepService.finalize_session(db, session_id, user.user_id)
        return result
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/workspace/{session_id}/rows")
async def get_session_rows(
    session_id: str,
    limit: int = 100,
    offset: int = 0,
    db: AsyncSession = Depends(get_db)
):
    try:
        data = await DataPrepService.get_rows(db, session_id, limit, offset)
        return {"rows": data}
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

def _calculate_stats(df):
    stats = {}
    for col in df.columns:
        valid_count = int(df[col].count())
        null_count = int(df[col].isnull().sum())
        stats[col] = {
            "valid": valid_count,
            "missing": null_count,
            "type": str(df[col].dtype)
        }
    return stats


# -----------------------------------------------------------------------------
# RULES ENGINE & DRY RUN (Added for Cleaning Engine Support)
# -----------------------------------------------------------------------------
import re
import json

from fastapi import Body

# In-Memory Persistence (Mock DB for Demo)
MOCK_RULES_DB = [
    { "id": '1', "name": 'Standardize Nulls', "type": 'transformation', "active": True, "description": "Converts 'nan', 'null', 'n/a' to real nulls.", "logicType": 'python', "script": "if str(value).lower() in ['nan', 'null', 'n/a', 'undefined', '']: return None" },
    { "id": '2', "name": 'Trim Whitespace', "type": 'transformation', "active": True, "description": "Removes leading/trailing spaces from text.", "logicType": 'python', "script": "if isinstance(value, str): return value.strip()\nreturn value" },
    { "id": '3', "name": 'Fix Text Casing', "type": 'transformation', "active": True, "description": "Auto-capitalizes names (Title Case).", "logicType": 'regex', "script": "s/(?:^|\\s)\\S/\\u$&/g" },
    { "id": '4', "name": 'Currency Normalization', "type": 'transformation', "active": True, "description": "Extracts numeric amount from strings like '₦ 50,000'.", "logicType": 'python', "script": "import re\nif isinstance(value, str): return float(re.sub(r'[^0-9.]', '', value))\nreturn value" },
    { "id": '5', "name": 'Email Validation', "type": 'validation', "active": True, "description": "Quarantines invalid email formats.", "logicType": 'python', "script": "import re\nif not isinstance(value, str): return None\nif not re.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$', value):\n    return 'INVALID_EMAIL'\nreturn value" },
    { "id": '6', "name": 'Phone Normalization', "type": 'transformation', "active": True, "description": "Standardizes phone numbers to digits only.", "logicType": 'regex', "script": "s/[^0-9]//g" },
    { "id": '7', "name": 'Remove Special Chars', "type": 'transformation', "active": False, "description": "Removes non-alphanumeric characters.", "logicType": 'regex', "script": "s/[^a-zA-Z0-9\\s]//g" },
    { "id": '8', "name": 'Mask Credit Cards', "type": 'security', "active": True, "description": "Masks 16-digit card numbers.", "logicType": 'python', "script": "import re\nreturn re.sub(r'\\d{4}-\\d{4}-\\d{4}-(\\d{4})', '****-****-****-\\1', value)" },
    { "id": '9', "name": 'Date Standardization', "type": 'transformation', "active": True, "description": "Normalizes dates to ISO format YYYY-MM-DD.", "logicType": 'python', "script": "import pandas as pd\ntry:\n    return pd.to_datetime(value).strftime('%Y-%m-%d')\nexcept:\n    return value" },
    { "id": '10', "name": 'Boolean Normalization', "type": 'transformation', "active": True, "description": "Converts yes/no, 1/0 to boolean.", "logicType": 'python', "script": "if str(value).lower() in ['yes', '1', 'true']: return True\nif str(value).lower() in ['no', '0', 'false']: return False\nreturn value" },
    { "id": '11', "name": 'URL Validation', "type": 'validation', "active": True, "description": "Checks for valid http/https URLs.", "logicType": 'python', "script": "if not str(value).startswith(('http://', 'https://')): return 'INVALID_URL'\nreturn value" }
]

# -----------------------------------------------------------------------------
# AUTO-CORRECT LOGIC
# -----------------------------------------------------------------------------
def _autocorrect_script(script: str, logic_type: str) -> str:
    """
    Heuristically fixes common user errors in rule scripts.
    """
    if logic_type == 'python':
        # 1. Fix JavaScript-isms
        script = re.sub(r'\btrue\b', 'True', script)
        script = re.sub(r'\bfalse\b', 'False', script)
        script = re.sub(r'\bnull\b', 'None', script)
        
        # 2. Fix common variable typos
        script = script.replace('Value.', 'value.')
        
        # 3. Add missing imports
        if 're.' in script and 'import re' not in script:
            script = "import re\n" + script
        if 'json.' in script and 'import json' not in script:
            script = "import json\n" + script
            
        # 4. Handle "Implicit Return" for one-liners
        # If script is a single expression like "value.strip()", make it "return value.strip()"
        lines = [l.strip() for l in script.split('\n') if l.strip()]
        if len(lines) == 1 and not lines[0].startswith('return ') and not lines[0].startswith('if ') and not lines[0].startswith('def ') and not lines[0].startswith('import '):
             # Ensure it looks like an expression
             script = f"return {lines[0]}"

    elif logic_type == 'regex':
        # 1. Ensure it looks like a valid sed-style subst
        script = script.strip()
        if not script.startswith('s/'):
             # Assume they just pasted the regex pattern to remove things
             # e.g. "[^0-9]" -> "s/[^0-9]//g"
             script = f"s/{script}//g"
             
    return script

@router.get("/data-prep/rules")
async def get_rules():
    return MOCK_RULES_DB

@router.post("/data-prep/rules")
async def create_rule(
    rule: dict = Body(...)
):
    rule['id'] = str(uuid.uuid4())
    # Auto-Correct Script on Save
    if 'script' in rule and 'logicType' in rule:
        rule['script'] = _autocorrect_script(rule['script'], rule['logicType'])
        
    MOCK_RULES_DB.append(rule)
    return rule

@router.put("/data-prep/rules/{rule_id}")
async def update_rule(
    rule_id: str,
    rule_data: dict = Body(...)
):
    for i, r in enumerate(MOCK_RULES_DB):
        if r['id'] == rule_id:
            # Auto-Correct Script on Update
            if 'script' in rule_data and 'logicType' in rule_data:
                rule_data['script'] = _autocorrect_script(rule_data['script'], rule_data['logicType'])
            elif 'script' in rule_data and 'logicType' in r:
                 rule_data['script'] = _autocorrect_script(rule_data['script'], r['logicType'])
            
            # Update fields
            updated = {**r, **rule_data}
            MOCK_RULES_DB[i] = updated
            return updated
    raise HTTPException(status_code=404, detail="Rule not found")

@router.post("/data-prep/rules/toggle/{rule_id}")
async def toggle_rule(rule_id: str):
    for r in MOCK_RULES_DB:
        if r['id'] == rule_id:
            r['active'] = not r['active']
            return {"success": True, "active": r['active']}
    raise HTTPException(status_code=404, detail="Rule not found")

@router.post("/data-prep/dry-run")
async def dry_run_rules(
    payload: dict = Body(...) 
):
    try:
        input_json_str = payload.get('input_data')
        try:
            data = json.loads(input_json_str)
        except:
            return {"success": False, "output_data": "", "error": "Invalid JSON Input"}

        # Determine rules to apply
        active_rules = [r for r in MOCK_RULES_DB if r['active']]
        
        def apply_python_rule(val, script):
            # Auto-Correct Logic Runtime (safe-guard)
            script = _autocorrect_script(script, 'python')
            
            # Safe-ish execution environment
            local_scope = {"value": val, "re": re}
            try:
                # Wrap script in a function to allow 'return'
                wrapped_script = f"def processor(value):\n" + "\n".join([f"    {line}" for line in script.split('\n')]) + "\nresult = processor(value)"
                exec(wrapped_script, {}, local_scope)
                return local_scope.get('result', val)
            except Exception as e:
                return val

        def apply_regex_rule(val, script):
            if not isinstance(val, str): return val
            script = _autocorrect_script(script, 'regex')
            
            if script.startswith("s/"):
                parts = script.split('/')
                if len(parts) >= 3:
                    pattern = parts[1]
                    repl = parts[2]
                    return re.sub(pattern, repl, val)
            return val

        # Recursive cleaning function
        def clean_recursive(obj):
            if isinstance(obj, dict):
                return {k: clean_recursive(v) for k, v in obj.items()}
            elif isinstance(obj, list):
                return [clean_recursive(i) for i in obj]
            else:
                current_val = obj
                for rule in active_rules:
                    if rule['logicType'] == 'python':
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
