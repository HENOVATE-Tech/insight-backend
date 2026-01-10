import re
from typing import Dict, Any, Optional, Tuple
from datetime import datetime
import dateparser
from decimal import Decimal, InvalidOperation

class DataCleanser:
    """
    The Janitor.
    Specializes in cleaning 'dirty' financial data from legacy systems.
    Handles typos, weird formatting, and inconsistent types.
    """

    @staticmethod
    def clean_nulls(val: Any) -> Any:
        """RULE-001: Null Normalization"""
        if val is None: return None
        s = str(val).strip().lower()
        if s in ['nan', 'none', 'null', '', 'n/a', 'na', '-', '?']:
            return None
        return val

    @staticmethod
    def clean_boolean(val: Any) -> Optional[bool]:
        """RULE-010: Boolean Normalization"""
        if val is None: return None
        if isinstance(val, bool): return val
        
        s = str(val).strip().lower()
        if s in ['true', 'yes', 'y', '1', 't', 'on', 'active']:
            return True
        if s in ['false', 'no', 'n', '0', 'f', 'off', 'inactive']:
            return False
        return None

    @staticmethod
    def clean_text_case(val: Any, mode: str = 'title') -> Optional[str]:
        """RULE-006: Text Case Standardization"""
        if val is None: return None
        s = str(val).strip()
        if mode == 'upper': return s.upper()
        if mode == 'lower': return s.lower()
        if mode == 'title': return s.title()
        return s

    @staticmethod
    def clean_amount(val: Any, allow_negative: bool = True) -> Tuple[float, float, Optional[str]]:
        """
        Cleans currency strings, detects embedded currency symbols/codes.
        Returns (cleaned_amount, confidence_penalty, detected_currency)
        Updated for RULE-011 and RULE-013
        """
        if val is None:
            return 0.0, 0.5, None
        
        # If already numeric, return early
        if isinstance(val, (int, float, Decimal)):
            v = float(val)
            if not allow_negative and v < 0: return abs(v), 0.3, None
            return v, 0.0, None

        penalty = 0.0
        s_val = str(val).strip().upper()
        detected_curr = None

        # 1. Advanced Currency Detection (Prioritized)
        currency_map = {
            '₦': 'NGN', 'NGN': 'NGN', 'NAIRA': 'NGN',
            '$': 'USD', 'USD': 'USD', 'DOLLAR': 'USD',
            '€': 'EUR', 'EUR': 'EUR', 'EURO': 'EUR',
            '£': 'GBP', 'GBP': 'GBP', 'POUND': 'GBP',
            '¥': 'JPY', 'JPY': 'JPY', 'YEN': 'JPY',
            'GHS': 'GHS', '₵': 'GHS', 'CEDIS': 'GHS',
            'KES': 'KES', 'KSH': 'KES',
            'ZAR': 'ZAR', 'RAND': 'ZAR',
            'CAD': 'CAD', 'AUD': 'AUD', 'CHF': 'CHF', 'CNY': 'CNY', 'INR': 'INR'
        }
        
        # Check for symbols first (single chars)
        for symbol, code in currency_map.items():
            if len(symbol) == 1 and symbol in s_val:
                detected_curr = code
                break
        
        # Then check for multi-char codes/names with boundaries
        if not detected_curr:
            for symbol, code in currency_map.items():
                if len(symbol) > 1:
                    # Look for code as a standalone word
                    if re.search(rf'\b{re.escape(symbol)}\b', s_val):
                        detected_curr = code
                        break

        # 2. Clean to Number
        # Handle European format: 1.000,00 -> 1000.00
        if ',' in s_val and '.' not in s_val:
            if re.search(r',\d{1,2}$', s_val):
                s_val = s_val.replace(',', '.')
            else:
                s_val = s_val.replace(',', '') # thousands sep
        elif ',' in s_val and '.' in s_val:
            if s_val.rfind(',') > s_val.rfind('.'):
                s_val = s_val.replace('.', '').replace(',', '.')
            else:
                s_val = s_val.replace(',', '')

        # Remove anything that is NOT a digit, dot, minus, plus, e/E
        clean_s = re.sub(r'[^\d\.\-\+eE]', '', s_val)
        
        try:
            if not clean_s or clean_s in ['-', '+', '.', '-.', '+.']: 
                return 0.0, 0.5, detected_curr
            
            clean_val = float(Decimal(clean_s))
            if not allow_negative and clean_val < 0:
                clean_val = abs(clean_val)
                penalty += 0.3
            return clean_val, penalty, detected_curr
        except (InvalidOperation, ValueError):
            match = re.search(r'[-+]?\s*\d*\.\d+|\d+', s_val)
            if match:
                penalty += 0.2
                try:
                    v = float(match.group().replace(' ', ''))
                    if not allow_negative and v < 0: v = abs(v)
                    return v, penalty, detected_curr
                except: pass
            return 0.0, 1.0, None

    @staticmethod
    def clean_date(val: Any) -> Tuple[datetime, float]:
        """
        Uses fuzzy logic to parse dates in almost any format.
        RULE-005
        """
        dt = None
        if isinstance(val, datetime):
            dt = val
        elif not val or str(val).lower() in ['nan', 'none', 'null', '']:
            return None, 1.0
        else:
            try:
                # Use dateparser for 'human' dates
                dt = dateparser.parse(str(val))
            except:
                pass
            
        if dt:
            # RULE-005 Fix: Ensure Naive (Database consistency)
            if dt.tzinfo is not None:
                # Convert to UTC then strip tzinfo
                dt = dt.astimezone(None).replace(tzinfo=None)
            return dt, 0.0
            
        return None, 1.0

    @staticmethod
    def sanitize_string(val: Any) -> str:
        """
        Removes HTML tags, excessive whitespace, and potential injection patterns.
        RULE-016, RULE-017
        """
        if val is None: return "UNKNOWN"
        s = str(val).strip()
        
        # RULE-017: Fix common encoding issues
        try:
            s = s.encode('utf-8', 'replace').decode('utf-8')
        except: pass

        # Remove HTML
        s = re.sub('<[^<]+?>', '', s)
        # Normalize whitespace (RULE-021)
        s = " ".join(s.split())
        return s[:255] # Truncate for DB safety

    @staticmethod
    def clean_email(val: Any) -> Optional[str]:
        """RULE-030: Email Validation & Normalization"""
        if val is None: return None
        s = str(val).strip().lower()
        # Basic Regex
        if re.match(r"[^@]+@[^@]+\.[^@]+", s):
            return s
        return None

    @staticmethod
    def clean_phone(val: Any) -> Optional[str]:
        """RULE-031: Phone Number Standardization"""
        if val is None: return None
        s = str(val).strip()
        # Remove non-numeric except +
        s = re.sub(r'[^\d+]', '', s)
        if len(s) < 7: return None # Too short
        return s

    @staticmethod
    def parse_complex_column(val: Any) -> Dict[str, Any]:
        """
        Detects and unwraps 'packed' columns.
        Enhanced for USER feedback: handles comma, colon, quote separation better.
        Example: 'Name: John, Age: 30' or '"id":"123", "val":500'
        """
        if not val:
            return {}
        
        # If it is already a dict, return it
        if isinstance(val, dict):
            return val
        # If it is a list, try to extract the first dict
        if isinstance(val, list):
            if len(val) > 0 and isinstance(val[0], dict):
                return val[0]
            return {} # Can't parse list of non-dicts yet
            
        if not isinstance(val, str):
            return {}
            
        if len(val) > 8192: # Safety cap
            return {}

        s_val = val.strip()
        extracted = {}

        # 1. Try JSON directly
        import json
        if (s_val.startswith('{') and s_val.endswith('}')) or (s_val.startswith('[') and s_val.endswith(']')):
            try:
                parsed = json.loads(s_val)
                if isinstance(parsed, dict): return parsed
                if isinstance(parsed, list) and len(parsed) > 0 and isinstance(parsed[0], dict):
                    return parsed[0] # Return first item of list
            except: pass

        # 2. Try Key-Value Pairs (Name: Value)
        # Matches "Key: Value" or "Key=Value" separated by commas or newlines
        # We need a robust regex that assumes keys are somewhat identifier-like
        
        # Strategy: Split by delimiter (, or ;) then check for K:V
        if ':' in s_val or '=' in s_val:
            # Check if it's strictly delimited
            delimiters = [',', ';', '|', '\n']
            best_delimiter = ','
            
            for delim in delimiters:
                if delim in s_val:
                    # Count splits
                    parts = s_val.split(delim)
                    # Check if most parts look like K:V or K=V
                    score = sum(1 for p in parts if ':' in p or '=' in p)
                    if score > len(parts) / 2:
                        best_delimiter = delim
                        break
            
            parts = s_val.split(best_delimiter)
            for part in parts:
                if ':' in part:
                    k, v = part.split(':', 1)
                    extracted[k.strip().replace('"','').replace("'", "")] = v.strip().replace('"','').replace("'", "")
                elif '=' in part:
                    k, v = part.split('=', 1)
                    extracted[k.strip().replace('"','').replace("'", "")] = v.strip().replace('"','').replace("'", "")
        
        # 3. If that didn't yield much, try the quoted regex approach
        if not extracted:
             # Pattern: "Key": "Value" or Key="Value"
             pattern = r'(?:["\']?([\w\s]+)["\']?)\s*[:=]\s*(?:["\']?([^,;\}]+)["\']?)'
             matches = re.finditer(pattern, s_val)
             for match in matches:
                 k, v = match.groups()
                 if k and v:
                     extracted[k.strip()] = v.strip()

        # 4. Fallback: Split by Comma/Pipe if no keys found, assign generic keys?
        # User said "split data into diffrenent column"
        # If we just have "Value1, Value2, Value3" (CSV inside CSV)
        if not extracted and (',' in s_val or '|' in s_val):
             # Only if it looks like a list
             if '|' in s_val: delim = '|'
             else: delim = ','
             
             parts = [p.strip() for p in s_val.split(delim)]
             # Heuristic: If part count is between 2 and 10, expand it
             if 1 < len(parts) < 15:
                 for idx, p in enumerate(parts):
                     extracted[f"split_col_{idx+1}"] = p

        return extracted

class IngestionIntelligence:
    """
    Fuzzy Schema Mapping.
    If the fixed mapping fails, this engine 'detects' the data.
    """
    
    # Core Financial Hints
    AMOUNT_HINTS = ['amount', 'amt', 'value', 'val', 'price', 'tx_val', 'sum', 'total', 'volume', 'debit', 'credit', 'principal', 'tran_amt', 'transaction_amount']
    REF_HINTS = ['ref', 'id', 'trace', 'transaction_id', 'uuid', 'ext_id', 'external_reference', 'correlation_id', 'session_id', 'request_id', 'receipt_no', 'invoice_id', 'tran_id']
    SENDER_HINTS = ['sender', 'from', 'originator', 'source', 'remitter', 'payer', 'initiator', 'src_acc', 'debited_acc', 'source_account']
    RECEIVER_HINTS = ['receiver', 'to', 'destination', 'beneficiary', 'payee', 'recipient', 'dest_acc', 'credited_acc', 'dest_account', 'target']
    DATE_HINTS = ['date', 'time', 'timestamp', 'val_date', 'value_date', 'created_at', 'tran_date', 'occurred_at', 'period', 'timestamp_utc']
    CURRENCY_HINTS = ['currency', 'ccy', 'curr', 'iso', 'coin', 'unit']

    # Banking & Account Hints
    BANK_HINTS = ['bank_name', 'bank', 'fi_name', 'depository', 'institution', 'bank_code', 'sort_code', 'bic', 'swift']
    ACC_HINTS = ['account_number', 'acc_no', 'account', 'iban', 'account_id', 'account_name', 'ledger_id', 'virtual_account']
    BANK_CODE_HINTS = ['bank_code', 'routing', 'bsb', 'sort_code', 'bic', 'swift', 'routing_number', 'branch_code']
    
    # Fintech & Digital Hints
    WALLET_HINTS = ['wallet', 'wallet_id', 'user_id', 'balance_id', 'sub_account', 'virtual_wallet']
    GATEWAY_HINTS = ['gateway', 'processor', 'provider', 'merchant_id', 'aggregator', 'channel', 'platform']
    DEVICE_HINTS = ['device', 'fingerprint', 'ip_address', 'location', 'browser', 'os', 'mac_address']

    # Revenue & Compliance Hints
    TAX_HINTS = ['tax', 'vat', 'fee', 'charge', 'commission', 'assessment', 'levy', 'duty', 'withholding']
    REVENUE_HINTS = ['revenue_head', 'budget_line', 'agency', 'mda', 'tin', 'tax_id', 'classification', 'cost_center']
    STATUS_HINTS = ['status', 'state', 'result', 'code', 'response', 'success', 'fail_reason', 'message']

    @classmethod
    def fuzzy_find(cls, data: Dict[str, Any], hints: list) -> Optional[str]:
        keys = list(data.keys())
        keys_lower = [k.lower() for k in keys]
        
        # 1. Exact Match (Cleanest)
        for h in hints:
            if h in keys_lower:
                return keys[keys_lower.index(h)]
        
        # 2. Word Boundary Match (e.g. "tran_amt" matches hint "amt")
        for h in hints:
            # Avoid single/double char hints for regex to prevent noise
            if len(h) < 3: continue 
            
            pattern = re.compile(rf'\b{re.escape(h)}\b|\b{re.escape(h)}_|_{re.escape(h)}\b', re.IGNORECASE)
            for k in keys:
                if pattern.search(k):
                    return k
        
        # 3. Substring with Priority (Longest hints first to be more specific)
        sorted_hints = sorted(hints, key=len, reverse=True)
        for h in sorted_hints:
            if len(h) < 4: continue # Only longer substrings for safety
            for k in keys:
                if h in k.lower():
                    return k
                
        return None

    @classmethod
    def analyze_record(cls, raw_data: Dict[str, Any]) -> Dict[str, str]:
        """
        Detects the schema of a raw record.
        Returns a dictionary mapping Canonical Fields -> Source Keys.
        """
        mapping = {}
        
        # Mappings Map: Canonical Field vs Its hints
        field_hints = {
            'amount': cls.AMOUNT_HINTS,
            'external_ref': cls.REF_HINTS,
            'sender': cls.SENDER_HINTS,
            'receiver': cls.RECEIVER_HINTS,
            'date': cls.DATE_HINTS,
            'currency': cls.CURRENCY_HINTS,
            'bank_name': cls.BANK_HINTS,
            'account_number': cls.ACC_HINTS,
            'bank_code': cls.BANK_CODE_HINTS,
            'wallet_id': cls.WALLET_HINTS,
            'gateway_name': cls.GATEWAY_HINTS,
            'ip_address': cls.DEVICE_HINTS,
            'tax_amount': cls.TAX_HINTS,
            'revenue_head': cls.REVENUE_HINTS,
            'status': cls.STATUS_HINTS,
            'tax_payer_id': ['tin', 'tax_id', 'payer_id']
        }

        for canon_field, hints in field_hints.items():
            found_key = cls.fuzzy_find(raw_data, hints)
            if found_key:
                mapping[canon_field] = found_key

        return mapping
