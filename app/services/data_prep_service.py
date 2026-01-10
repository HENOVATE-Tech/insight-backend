import os
import uuid
import pandas as pd
import numpy as np
import json
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update
from domains.system.models import AnalysisSession
from domains.ingestion_file.models import Dataset

# Directory for storing session data files
STORAGE_ROOT = os.path.join(os.getcwd(), "storage", "sessions")
os.makedirs(STORAGE_ROOT, exist_ok=True)

class DataPrepService:
    """
    Service to handle Data Preparation logic, decoupled from API endpoints.
    Persists state to disk (Parquet) and DB (AnalysisSession) to ensure
    statelessness across API restarts.
    """

    @staticmethod
    async def init_session(
        db: AsyncSession,
        user_id: str,
        tenant_id: str,
        dataset_id: str,
        file_path: str,
        file_id: Optional[str] = None,
        sheet_name: Optional[str] = None
    ) -> Dict[str, Any]:
        
        # 1. Check for existing active session for this file/sheet to avoid bloat
        stmt = select(AnalysisSession).where(
            AnalysisSession.user_id == user_id,
            AnalysisSession.tenant_id == tenant_id,
            AnalysisSession.status == "ACTIVE"
        )
        # Search in JSON results for file_id and sheet_name matching
        result = await db.execute(stmt)
        active_sessions = result.scalars().all()
        
        for sess in active_sessions:
            sess_meta = sess.result or {}
            if sess_meta.get("file_id") == file_id and sess_meta.get("sheet_name") == sheet_name:
                # Reuse existing session
                try:
                    df = DataPrepService._load_step(sess.analysis_id, sess_meta.get("current_step", 0))
                    return {
                        "session_id": sess.analysis_id,
                        "columns": list(df.columns),
                        "total_rows": len(df),
                        "preview": DataPrepService._get_preview(df),
                        "column_stats": DataPrepService._calculate_stats(df),
                        "history": sess_meta.get("history", [])
                    }
                except FileNotFoundError:
                    # Session data on disk missing, mark as EXPIRED and continue to create new
                    sess.status = "EXPIRED"
                    await db.commit()

        # 2. Create DB Record
        session_id = str(uuid.uuid4())
        new_session = AnalysisSession(
            analysis_id=session_id,
            user_id=user_id,
            tenant_id=tenant_id,
            filename=os.path.basename(file_path),
            status="ACTIVE",
            created_at=datetime.utcnow(),
            expires_at=datetime.utcnow() + timedelta(days=1),
            result={
                "history": [],
                "dataset_id": dataset_id,
                "file_id": file_id,
                "sheet_name": sheet_name,
                "current_step": 0,
                "file_path": file_path
            }
        )
        db.add(new_session)
        await db.commit()

        # 3. Load Data & Save Initial State
        try:
            print(f"[DataPrep] Loading file: {file_path}")
            df = DataPrepService._load_file(file_path, sheet_name=sheet_name)
            print(f"[DataPrep] Loaded DF. Shape: {df.shape}, Columns: {list(df.columns)}")
            
            # Save initialized state as step 0
            DataPrepService._save_step(session_id, 0, df)
        except Exception as e:
            print(f"[DataPrep] Error loading file: {e}")
            # Cleanup on failure
            await db.delete(new_session)
            await db.commit()
            raise ValueError(f"Failed to load file: {str(e)}")

        return {
            "session_id": session_id,
            "columns": list(df.columns),
            "total_rows": len(df),
            "preview": DataPrepService._get_preview(df),
            "column_stats": DataPrepService._calculate_stats(df)
        }

    @staticmethod
    async def apply_operation(
        db: AsyncSession,
        session_id: str,
        operation_type: str,
        params: Dict[str, Any],
        columns: List[str],
        audit_user_id: str = None,
        audit_tenant_id: str = None
    ) -> Dict[str, Any]:
        
        from app.core.models import AuditLog
        
        # 1. Load Session from DB
        stmt = select(AnalysisSession).where(AnalysisSession.analysis_id == session_id)
        result = await db.execute(stmt)
        session_record = result.scalars().first()

        if not session_record:
            raise ValueError("Session not found")

        # 2. Determine Current Step
        history = session_record.result.get("history", [])
        current_step = session_record.result.get("current_step", 0)

        # 3. Load Current DataFrame (from FS)
        try:
            df = DataPrepService._load_step(session_id, current_step)
        except FileNotFoundError:
            raise ValueError("Session data expired or not found on disk.")

        # 4. Apply Transformation Logic
        new_df, description, code = DataPrepService._transform(df, operation_type, params, columns)

        # 5. Save New State
        next_step = current_step + 1
        DataPrepService._save_step(session_id, next_step, new_df)

        # 6. Update DB
        new_history_item = {
            "id": str(uuid.uuid4()),
            "step": next_step,
            "type": operation_type,
            "description": description,
            "timestamp": datetime.utcnow().isoformat(),
            "code": code
        }
        history.append(new_history_item)
        
        updated_result = session_record.result.copy()
        updated_result["history"] = history
        updated_result["current_step"] = next_step
        
        stmt = update(AnalysisSession).where(AnalysisSession.analysis_id == session_id).values(result=updated_result)
        await db.execute(stmt)

        # 7. Transactional Audit Log
        if audit_user_id and audit_tenant_id:
            db.add(AuditLog(
                log_id=str(uuid.uuid4()),
                tenant_id=audit_tenant_id,
                user_id=audit_user_id,
                action="DATA_PREP_OP",
                details={
                    "session_id": session_id, 
                    "operation": operation_type,
                    "target_columns": columns,
                    "step": next_step,
                    "change_summary": description
                },
                created_at=datetime.utcnow()
            ))

        # 8. Commit Atomic Transaction
        await db.commit()

        return {
            "preview": DataPrepService._get_preview(new_df),
            "history": history,
            "column_stats": DataPrepService._calculate_stats(new_df),
            "total_rows": len(new_df)
        }

    @staticmethod
    async def get_rows(
        db: AsyncSession,
        session_id: str,
        limit: int = 100,
        offset: int = 0
    ) -> List[Dict]:
        from domains.system.models import AnalysisSession
        import numpy as np
        
        # 1. Load Session
        stmt = select(AnalysisSession).where(AnalysisSession.analysis_id == session_id)
        result = await db.execute(stmt)
        session_record = result.scalars().first()
        if not session_record:
             raise ValueError("Session not found")
             
        current_step = session_record.result.get("current_step", 0)
        
        # 2. Load DF
        df = DataPrepService._load_step(session_id, current_step)
        
        # 3. Slice
        # Handle bounds
        total = len(df)
        if offset >= total:
            return []
            
        end = offset + limit
        sliced_df = df.iloc[offset:end]
        
        return sliced_df.replace({np.nan: None}).to_dict(orient='records')

        # Return the code from the last operation
        return history[-1].get("code", "# Code not available")

    @staticmethod
    async def get_code(db: AsyncSession, session_id: str) -> str:
        stmt = select(AnalysisSession).where(AnalysisSession.analysis_id == session_id)
        result = await db.execute(stmt)
        session_record = result.scalars().first()
        if not session_record:
             return "# Session not found"
        
        history = session_record.result.get("history", [])
        if not history:
             return "# No operations applied yet"
             
        # Return the code from the last operation
        return history[-1].get("code", "# Code not available")

    @staticmethod
    async def finalize_session(
        db: AsyncSession,
        session_id: str,
        user_id: str
    ) -> Dict[str, Any]:
        """
        Commits the cleaned data from the session to the dataset manifest.
        Replaces the source path with the cleaned path so ingestion uses the new data.
        """
        # 1. Load Session
        stmt = select(AnalysisSession).where(AnalysisSession.analysis_id == session_id)
        result = await db.execute(stmt)
        session_record = result.scalars().first()

        if not session_record:
            raise ValueError("Session not found")

        current_step = session_record.result.get("current_step", 0)
        dataset_id = session_record.result.get("dataset_id")
        file_id = session_record.result.get("file_id")
        
        # 2. Load latest DF
        df = DataPrepService._load_step(session_id, current_step)

        # 3. Save to dataset storage
        # Path: uploads/{tenant_id}/{dataset_id}/cleaned_{file_id}.csv
        tenant_id = session_record.tenant_id
        upload_dir = os.path.join(os.getcwd(), "uploads", str(tenant_id), str(dataset_id))
        os.makedirs(upload_dir, exist_ok=True)
        
        cleaned_filename = f"cleaned_{file_id}.csv"
        cleaned_path = os.path.join(upload_dir, cleaned_filename)
        df.to_csv(cleaned_path, index=False)

        # 4. Update Dataset Manifest
        ds_stmt = select(Dataset).where(Dataset.dataset_id == dataset_id)
        ds_result = await db.execute(ds_stmt)
        dataset = ds_result.scalars().first()
        
        if dataset:
            manifest = list(dataset.file_manifest) if dataset.file_manifest else []
            updated = False
            for f in manifest:
                if f.get('id') == file_id:
                    f['path'] = cleaned_path
                    f['status'] = 'CLEANED'
                    f['cleaned_at'] = datetime.utcnow().isoformat()
                    updated = True
                    break
            
            if updated:
                dataset.file_manifest = manifest
                dataset.status = "Cleaned"
                await db.commit()

        # 5. Mark session as COMMITTED
        session_record.status = "COMMITTED"
        await db.commit()

        return {"status": "SUCCESS", "cleaned_path": cleaned_path}

    # --- Internal Helpers ---

    @staticmethod
    def _load_file(path: str, sheet_name: Optional[str] = None) -> pd.DataFrame:
        ext = os.path.splitext(path)[1].lower()
        try:
            if ext in ['.xlsx', '.xls']:
                return pd.read_excel(path, sheet_name=sheet_name if sheet_name else 0)
            
            # Handle CSV and text-based files with encoding fallbacks
            try:
                return pd.read_csv(path, encoding='utf-8')
            except UnicodeDecodeError:
                return pd.read_csv(path, encoding='latin1')
            except Exception as csv_err:
                if ext == '.csv':
                    raise csv_err
                # If not .csv, maybe it's not a text file at all
                raise ValueError(f"Could not parse file as CSV: {csv_err}")

        except Exception as e:
            print(f"CRITICAL: Failed to load file {path}: {e}")
            raise ValueError(f"Error loading file: {str(e)}")

    @staticmethod
    def _save_step(session_id: str, step: int, df: pd.DataFrame):
        session_dir = os.path.join(STORAGE_ROOT, session_id)
        os.makedirs(session_dir, exist_ok=True)
        # Use Parquet for fast I/O and type preservation
        file_path = os.path.join(session_dir, f"step_{step}.parquet")
        # Ensure string conversion for object types to avoid parquet errors with mixed types
        # Or allow loose conversion
        df.to_parquet(file_path, index=False)

    @staticmethod
    def _load_step(session_id: str, step: int) -> pd.DataFrame:
        file_path = os.path.join(STORAGE_ROOT, session_id, f"step_{step}.parquet")
        if not os.path.exists(file_path):
             raise FileNotFoundError(f"Step {step} not found for session {session_id}")
        return pd.read_parquet(file_path)

    @staticmethod
    def _get_preview(df: pd.DataFrame, limit: int = 20000) -> List[Dict]:
        return df.head(limit).replace({np.nan: None}).to_dict(orient='records')

    @staticmethod
    def _calculate_stats(df: pd.DataFrame) -> Dict:
        stats = {}
        for col in df.columns[:50]: # Limit column stats to avoid huge payload
            stats[col] = {
                "valid": int(df[col].count()),
                "missing": int(df[col].isnull().sum()),
                "total": len(df),
                "type": str(df[col].dtype)
            }
        return stats

    @staticmethod
    def _transform(df: pd.DataFrame, op_type: str, params: Dict, columns: List[str]):
        """
        Pure Transformation Logic
        Returns: (new_df, description, generated_code)
        """
        new_df = df.copy()
        desc = op_type
        code = ""
        
        cols = columns if columns else new_df.columns

        # --- Logic Mapping ---
        if op_type == 'normalize_text' or op_type in ['upper', 'lower', 'trim', 'title']:
             mode = params.get('mode', op_type)
             # Sanitize
             if mode not in ['upper', 'lower', 'trim', 'title', 'remove_punct']:
                  mode = 'trim'
                  
             for col in cols:
                if col in new_df.columns and new_df[col].dtype == 'object':
                    if mode == 'trim':
                        new_df[col] = new_df[col].str.strip()
                        code = f"df['{col}'] = df['{col}'].str.strip()"
                        desc = f"Trim {col}"
                    elif mode == 'upper':
                        new_df[col] = new_df[col].str.upper()
                        code = f"df['{col}'] = df['{col}'].str.upper()"
                        desc = f"Upper {col}"
                    elif mode == 'lower':
                        new_df[col] = new_df[col].str.lower()
                        code = f"df['{col}'] = df['{col}'].str.lower()"
                        desc = f"Lower {col}"
                    elif mode == 'title':
                        new_df[col] = new_df[col].str.title()
                        code = f"df['{col}'] = df['{col}'].str.title()"
                        desc = f"Title {col}"
        
        elif op_type == 'fill_missing':
            val = params.get('value')
            strategy = params.get('strategy')
            for col in cols:
                if strategy == 'mean' and pd.api.types.is_numeric_dtype(new_df[col]):
                    mean_val = new_df[col].mean()
                    new_df[col] = new_df[col].fillna(mean_val)
                    desc = f"Fill missing {col} with Mean"
                    code = f"df['{col}'] = df['{col}'].fillna(df['{col}'].mean())"
                elif val is not None:
                     new_df[col] = new_df[col].fillna(val)
                     desc = f"Fill missing {col} with '{val}'"
                     code = f"df['{col}'] = df['{col}'].fillna('{val}')"

        elif op_type == 'drop_missing':
             new_df = new_df.dropna(subset=cols)
             desc = f"Drop missing in {cols}"
             code = f"df = df.dropna(subset={cols})"

        elif op_type == 'remove_duplicates':
             subset = cols if cols else None
             new_df = new_df.drop_duplicates(subset=subset)
             desc = "Remove Duplicates"
             code = f"df = df.drop_duplicates(subset={subset})"

        elif op_type == 'update_cell':
            row_idx = params.get('row_index')
            col_name = params.get('column')
            new_val = params.get('value')
            if row_idx is not None and col_name in new_df.columns:
                # Handle possible numeric conversion
                try:
                    # If existing is numeric, try convert
                    if pd.api.types.is_numeric_dtype(new_df[col_name]):
                        new_val = float(new_val)
                except:
                    pass
                new_df.at[row_idx, col_name] = new_val
                desc = f"Update cell [{row_idx}, {col_name}] to {new_val}"
                code = f"new_df.at[{row_idx}, '{col_name}'] = {repr(new_val)}"

        elif op_type == 'run_custom_code':
            user_code = params.get('code', '')
            local_scope = {"df": new_df, "pd": pd, "np": np}
            try:
                exec(user_code, {}, local_scope)
                if 'transform' in local_scope and callable(local_scope['transform']):
                    new_df = local_scope['transform'](local_scope['df'])
                elif 'df' in local_scope:
                    new_df = local_scope['df']
                desc = "Run Custom Code"
                code = user_code
            except Exception as e:
                raise ValueError(f"Custom code execution failed: {e}")

        return new_df, desc, code
