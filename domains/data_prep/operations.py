from typing import List, Optional, Dict, Any, Union
import pandas as pd
import numpy as np

class DataPrepOperations:
    """
    Library of Pandas transformations for the Data Prep Engine.
    All methods return a transformed DataFrame (or modify inplace if specified, though immutable is safer for undo).
    """

    @staticmethod
    def fill_missing(df: pd.DataFrame, columns: List[str], strategy: str, value: Optional[Any] = None) -> pd.DataFrame:
        """
        Fills missing values in specified columns.
        Strategies: 'value', 'mean', 'median', 'mode', 'forward_fill', 'backward_fill'
        """
        df_new = df.copy()
        for col in columns:
            if col not in df_new.columns:
                continue
            
            if strategy == 'value' and value is not None:
                df_new[col] = df_new[col].fillna(value)
            elif strategy == 'mean' and pd.api.types.is_numeric_dtype(df_new[col]):
                df_new[col] = df_new[col].fillna(df_new[col].mean())
            elif strategy == 'median' and pd.api.types.is_numeric_dtype(df_new[col]):
                df_new[col] = df_new[col].fillna(df_new[col].median())
            elif strategy == 'mode':
                mode_val = df_new[col].mode()
                if not mode_val.empty:
                    df_new[col] = df_new[col].fillna(mode_val[0])
            elif strategy == 'forward_fill':
                df_new[col] = df_new[col].fillna(method='ffill')
            elif strategy == 'backward_fill':
                df_new[col] = df_new[col].fillna(method='bfill')
        
        return df_new

    @staticmethod
    def remove_duplicates(df: pd.DataFrame, columns: Optional[List[str]] = None) -> pd.DataFrame:
        """
        Removes duplicate rows.
        """
        return df.drop_duplicates(subset=columns)

    @staticmethod
    def normalize_text(df: pd.DataFrame, columns: List[str], casing: Optional[str] = 'lower', trim: bool = True, remove_punct: bool = False) -> pd.DataFrame:
        """
        Standardizes text columns: casing (lower, upper, title), trimming whitespace, and punctuation removal.
        """
        df_new = df.copy()
        for col in columns:
            if col not in df_new.columns:
                continue
            
            series = df_new[col].astype(str)
            if trim:
                series = series.str.strip()
            
            if remove_punct:
                series = series.str.replace(r'[^\w\s]', '', regex=True)
            
            if casing == 'lower':
                series = series.str.lower()
            elif casing == 'upper':
                series = series.str.upper()
            elif casing == 'title':
                series = series.str.title()
            
            df_new[col] = series
        return df_new

    @staticmethod
    def convert_type(df: pd.DataFrame, columns: List[str], target_type: str) -> pd.DataFrame:
        """
        Converts column data types.
        Types: 'numeric', 'datetime', 'string'
        """
        df_new = df.copy()
        for col in columns:
            if col not in df_new.columns:
                continue
                
            try:
                if target_type == 'numeric':
                    df_new[col] = pd.to_numeric(df_new[col], errors='coerce')
                elif target_type == 'datetime':
                    df_new[col] = pd.to_datetime(df_new[col], errors='coerce')
                elif target_type == 'string':
                    df_new[col] = df_new[col].astype(str)
            except Exception:
                pass # Fail silently for robust preview
        return df_new
    
    @staticmethod
    def auto_clean(df: pd.DataFrame) -> pd.DataFrame:
        """
        Powerful automated cleaning:
        1. Auto-detect types
        2. Trim all strings
        3. Drop empty columns
        4. Fill numeric missing with median? (Maybe too aggressive for auto, stick to safe ops)
        """
        df_new = df.copy()
        
        # 1. Drop completely empty cols/rows
        df_new.dropna(how='all', axis=1, inplace=True)
        df_new.dropna(how='all', axis=0, inplace=True)
        
        # 2. String cleanup
        str_cols = df_new.select_dtypes(include=['object']).columns
        for col in str_cols:
            df_new[col] = df_new[col].astype(str).str.strip().replace('nan', np.nan).replace('None', np.nan)
            
        return df_new

    @staticmethod
    def calculate_profile(df: pd.DataFrame) -> Dict[str, Any]:
        """
        Calculates quality profile for the dataframe.
        Returns: { col_name: { valid: %, missing: %, unique: int, type: str } }
        """
        profile = {}
        total_rows = len(df)
        if total_rows == 0:
            return {}

        for col in df.columns:
            nulls = df[col].isnull().sum()
            uniques = df[col].nunique()
            dtype = str(df[col].dtype)
            
            profile[col] = {
                "total": total_rows,
                "missing": int(nulls),
                "valid": total_rows - int(nulls),
                "missing_pct": round((nulls / total_rows) * 100, 1),
                "unique": int(uniques),
                "type": dtype
            }
        return profile

    @staticmethod
    def split_column(df: pd.DataFrame, column: str, delimiter: str = ",") -> pd.DataFrame:
        """
        Splits a column into multiple columns based on a delimiter.
        """
        df_new = df.copy()
        if column not in df_new.columns:
            return df_new
            
        # Split
        split_data = df_new[column].astype(str).str.split(delimiter, expand=True)
        
        # Rename new columns
        new_cols = [f"{column}_{i+1}" for i in range(split_data.shape[1])]
        split_data.columns = new_cols
        
        # Concatenate and drop original (optional, but usually desired)
        # For safety/auditable, maybe keep original? User said "separate into columns", implies replacement or expansion.
        # Let's keep original for now and append new ones next to it or at end.
        df_final = pd.concat([df_new, split_data], axis=1)
        
        return df_final

    @staticmethod
    def sort_values(df: pd.DataFrame, column: str, ascending: bool = True) -> pd.DataFrame:
        """Sorts the dataframe."""
        if column not in df.columns:
            return df
        return df.sort_values(by=column, ascending=ascending)

    @staticmethod
    def filter_query(df: pd.DataFrame, query: str) -> pd.DataFrame:
        """Filters rows using a pandas query string."""
        try:
            return df.query(query)
        except Exception:
            return df

data_prep_ops = DataPrepOperations()
