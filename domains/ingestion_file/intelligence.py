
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
        # If there's a comma AND a dot, and the comma is after the dot? No.
        # If there's only a comma and it looks like a decimal separator (e.g. 100,50)
        if ',' in s_val and '.' not in s_val:
            # Check if comma is at the end (e.g. 100,00)
            if re.search(r',\d{1,2}$', s_val):
                s_val = s_val.replace(',', '.')
            else:
                s_val = s_val.replace(',', '') # thousands sep
        elif ',' in s_val and '.' in s_val:
            # Check which one comes last
            if s_val.rfind(',') > s_val.rfind('.'):
                # European: 1.234,56
                s_val = s_val.replace('.', '').replace(',', '.')
            else:
                # Standard: 1,234.56
                s_val = s_val.replace(',', '')

        # Remove anything that is NOT a digit, dot, minus, plus, e/E
        clean_s = re.sub(r'[^\d\.\-\+eE]', '', s_val)
        
        try:
            # Handle empty or just symbols
            if not clean_s or clean_s in ['-', '+', '.', '-.', '+.']: 
                return 0.0, 0.5, detected_curr
            
            # Use Decimal for high precision before converting to float
            clean_val = float(Decimal(clean_s))
            
            # RULE-011: Negative Value Handling
            if not allow_negative and clean_val < 0:
                # Option A: Absolute
                clean_val = abs(clean_val)
                penalty += 0.3
            
            return clean_val, penalty, detected_curr
        except (InvalidOperation, ValueError):
            # Fallback regex search
            match = re.search(r'[-+]?\s*\d*\.\d+|\d+', s_val)
            if match:
                penalty += 0.2
                try:
                    val = float(match.group().replace(' ', ''))
                    if not allow_negative and val < 0: val = abs(val) # RULE-011
                    return val, penalty, detected_curr
                except: pass
            return 0.0, 1.0, None

    @staticmethod
    @staticmethod
    def clean_date(val: Any) -> Tuple[Optional[datetime], float]:
        """
        Uses fuzzy logic to parse dates in almost any format.
        RULE-005
        """
        # SAFEGUARD: Convert Pandas Timestamp/NaT to native Python objects if possible
        if hasattr(val, 'to_pydatetime'):
            val = val.to_pydatetime()

        if isinstance(val, datetime):
            return val, 0.0
        
        if not val or str(val).lower() in ['nan', 'none', 'null', '', 'nat']:
            return None, 1.0
            
        try:
            # Use dateparser for 'human' dates
            dt = dateparser.parse(str(val))
            if dt:
                return dt, 0.0
        except:
            pass
            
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
    AMOUNT_HINTS = ['amount', 'amt', 'value', 'val', 'price', 'tx_val', 'sum', 'total', 'volume', 'debit', 'credit', 'principal', 'tran_amt', 'transaction_amount', 'amount (ngn)', 'amount paid', 'net settlement', 'gross_amount', 'base_amount', 'txn_amt', 'tran amount']
    REF_HINTS = ['ref', 'id', 'trace', 'transaction_id', 'uuid', 'ext_id', 'external_reference', 'correlation_id', 'session_id', 'request_id', 'receipt_no', 'invoice_id', 'tran_id', 'transaction reference', 'payment_ref', 'merchant reference', 'gateway reference', 'provider_ref', 'rrn', 'stan', 'audit_no']
    SENDER_HINTS = ['sender', 'from', 'originator', 'source', 'remitter', 'payer', 'initiator', 'src_acc', 'debited_acc', 'source_account', 'sender_name', 'payer_name', 'originating_institution']
    RECEIVER_HINTS = ['receiver', 'to', 'destination', 'beneficiary', 'payee', 'recipient', 'dest_acc', 'credited_acc', 'dest_account', 'target', 'receiver_name', 'beneficiary_name', 'receiving_institution']
    DATE_HINTS = ['date', 'time', 'timestamp', 'val_date', 'value_date', 'created_at', 'tran_date', 'occurred_at', 'period', 'timestamp_utc', 'transaction date', 'posting date', 'paid at', 'value date', 'trans_date', 'booking_date', 'request_time']
    CURRENCY_HINTS = ['currency', 'ccy', 'curr', 'iso', 'coin', 'unit', 'currency_code', 'base_ccy']

    # Banking & Account Hints
    BANK_HINTS = ['bank_name', 'bank', 'fi_name', 'depository', 'institution', 'bank_code', 'sort_code', 'bic', 'swift', 'receiving_bank', 'originating_bank']
    ACC_HINTS = ['account_number', 'acc_no', 'account', 'iban', 'account_id', 'account_name', 'ledger_id', 'virtual_account', 'nuban', 'wallet_number', 'customer_account']
    BANK_CODE_HINTS = ['bank_code', 'routing', 'bsb', 'sort_code', 'bic', 'swift', 'routing_number', 'branch_code', 'bank_id']
    
    # Fintech & Digital Hints
    WALLET_HINTS = ['wallet', 'wallet_id', 'user_id', 'balance_id', 'sub_account', 'virtual_wallet', 'ledger_wallet', 'customer_id']
    GATEWAY_HINTS = ['gateway', 'processor', 'provider', 'merchant_id', 'aggregator', 'channel', 'platform', 'payment_gateway', 'payment_method']
    DEVICE_HINTS = ['device', 'fingerprint', 'ip_address', 'location', 'browser', 'os', 'mac_address', 'pos_id', 'terminal_id']

    # Revenue & Compliance Hints
    TAX_HINTS = ['tax', 'vat', 'fee', 'charge', 'commission', 'assessment', 'levy', 'duty', 'withholding', 'service_fee', 'processing_fee']
    REVENUE_HINTS = ['revenue_head', 'budget_line', 'agency', 'mda', 'tin', 'tax_id', 'classification', 'cost_center', 'revenue_code', 'payment_item']
    STATUS_HINTS = ['status', 'state', 'result', 'code', 'response', 'success', 'fail_reason', 'message', 'txn_status', 'trans_status']
    SETTLEMENT_AMOUNT_HINTS = ['settlement_amount', 'set_amt', 'net_settled', 'settled_val', 'payout_amount', 'net_amount']
    SETTLEMENT_REF_HINTS = ['settlement_ref', 'set_ref', 'settlement_id', 'payout_ref', 'batch_reference']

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
            'tax_payer_id': ['tin', 'tax_id', 'payer_id'],
            'settlement_amount': cls.SETTLEMENT_AMOUNT_HINTS,
            'settlement_ref': cls.SETTLEMENT_REF_HINTS,
            
            # Deep Government Semantics
            'rrr_number': ['rrr', 'remita_ref', 'gifmis_ref'],
            'revenue_code': ['revenue_code', 'rev_code', 'item_code'],
            'revenue_name': ['revenue_name', 'item_name', 'description_of_revenue'],
            'revenue_head': ['revenue_head', 'rev_head', 'head_code'],
            'mda_name': ['mda', 'ministry', 'agency', 'department', 'organization', 'biller'],
            'mda_id': ['mda_code', 'agency_code', 'org_id'],
            'fiscal_year': ['fiscal_year', 'fa_year', 'year'],
            'economic_segment': ['economic_segment', 'econ_code', 'geo_code'],
            'admin_segment': ['admin_segment', 'admin_code'],
            'programme_segment': ['programme_segment', 'prog_code'],
            'location_segment': ['location_segment', 'loc_code', 'state_code'],

            # Deep Banking Semantics
            'swift_bic': ['swift', 'bic', 'swift_code'],
            'instrument_type': ['instrument', 'channel', 'mode'],
            'terminal_id': ['terminal_id', 'pos_id', 'terminal'],
            'session_id': ['session_id', 'session_ref'],
            
            # Deep Fintech Semantics
            'device_id': ['device_id', 'device_fingerprint', 'imei'],
            'ip_address': ['ip_address', 'client_ip', 'ip'],
            'wallet_id': ['wallet', 'wallet_id', 'user_id', 'account_id'],
            'wallet_type': ['wallet_type', 'account_type'],
            'wallet_balance_before': ['balance_before', 'old_balance', 'prev_bal'],
            'wallet_balance_after': ['balance_after', 'new_balance', 'curr_bal'],
            'float_account_indicator': ['is_float', 'float_flag'],
            'psp_name': ['psp', 'provider', 'processor'],
            
            # Lending
            'loan_id': ['loan_id', 'loan_ref', 'credit_id'],
            'loan_type': ['loan_type', 'credit_type', 'product_type'],
            'principal_amount': ['principal', 'loan_amount'],
            'interest_rate': ['interest_rate', 'rate'],
            'interest_amount': ['interest_amount', 'interest'],
            'repayment_amount': ['repayment', 'installment'],
            'outstanding_balance': ['outstanding', 'loan_balance'],
            'loan_status': ['loan_status', 'credit_status'],

            # Wealth & Investment
            'investment_account_id': ['inv_acc_id', 'portfolio_id'],
            'investment_type': ['inv_type', 'asset_type'],
            'instrument_code': ['instrument', 'ticker', 'symbol'],
            'units_quantity': ['units', 'quantity', 'qty'],
            'unit_price': ['unit_price', 'price_per_unit'],
            'market_value': ['market_value', 'valuation'],
            'yield_amount': ['yield', 'dividend', 'profit'],

            # Trading
            'trade_id': ['trade_id', 'deal_id'],
            'asset_class': ['asset_class', 'class'],
            'order_type': ['order_type', 'side'], # BUY/SELL
            'order_quantity': ['order_qty', 'size'],
            'executed_price': ['exec_price', 'fill_price'],
            'executed_value': ['exec_value', 'trade_val'],
            'trade_status': ['trade_status', 'execution_status'],
            
            # Regulatory
            'regulator_code': ['regulator', 'cbn_code', 'sec_code'],
            'reporting_category': ['report_cat', 'return_type'],
            'reporting_period': ['report_period', 'period'],

            # --- DEEP BANKING SEMANTICS ---
            # Identifiers
            'rrn': ['rrn', 'retrieval_ref', 'retrieval_reference_number', 'ret_ref'],
            'swift_mt_reference': ['swift_ref', 'mt103', 'mt202', 'imad', 'omad'],
            'clearing_reference': ['nip_ref', 'nep_ref', 'clearing_ref', 'session_id'],
            
            # Monetary
            'vat_amount': ['vat', 'tax_amt', 'vat_charge'],
            'stamp_duty_amount': ['stamp_duty', 'spt', 'stamp_charge'],
            'cash_reserve_impact': ['crr', 'cash_reserve', 'crr_amt'],
            'liquidity_ratio_impact': ['lr_impact', 'liq_ratio'],

            # Channels & Terminals
            'atm_terminal_id': ['atm_id', 'terminal_id', 'atm_code'],
            'branch_code': ['branch', 'sol_id', 'branch_code'],
            'channel_reference': ['channel_ref', 'cbs_ref'],

            # Accounts
            'source_account_number': ['source_acct', 'debit_acct', 'src_account'],
            'destination_account_number': ['dest_acct', 'credit_acct', 'beneficiary_acct'],
            'account_status': ['acct_status', 'frozen_status'],
            'nostro_account': ['nostro', 'correspondent_acct'],
            
            # Cards
            'card_pan_masked': ['pan', 'masked_pan', 'card_number', 'card_no'],
            'card_network': ['scheme', 'visa', 'mastercard', 'verve'],
            'authorization_code': ['auth_code', 'approval_code', 'auth_id'],
            'chargeback_flag': ['chargeback', 'dispute_flag', 'cb_status'],

            # Trade Finance
            'trade_reference': ['lc_ref', 'form_m', 'trade_ref'],
            'instrument_type': ['instrument', 'lc_type', 'guarantee_type'],
            'issuing_bank': ['issuer', 'issuing_inst'],

            # Compliance
            'sanctions_screening_status': ['sanction_status', 'blacklist_check', 'ofac_status'],
            'ip_address': ['ip_address', 'client_ip', 'ip'],
            'wallet_id': ['wallet', 'wallet_id', 'user_id'],
            
            # Integrity
            'api_event_id': ['event_id', 'webhook_id', 'api_ref'],
            'data_hash': ['hash', 'checksum', 'signature', 'integrity_hash'],
            'absence_classification': ['absence', 'missing_reason', 'null_reason'],
            'confidence_reason': ['confidence_reason', 'score_basis', 'match_logic'],

            # --- EXTENDED GOVERNMENT CANONICAL FIELDS (88 Fields Coverage) ---
            # 1. Transaction Identity
            'internal_transaction_id': ['internal_id', 'txn_id', 'trans_id'],
            'batch_reference': ['batch_ref', 'batch_id', 'file_ref'],
            
            # 2. Monetary Amounts
            'gross_amount': ['gross_amount', 'total_amount', 'gross_val'],
            'net_amount': ['net_amount', 'net_val', 'amount_after_deduction'],
            'fee_amount': ['fee', 'charge', 'service_charge'],
            'commission_amount': ['commission', 'comm_amt', 'agent_fee'],
            'expected_amount': ['expected_amount', 'bill_amount', 'invoice_amount'],
            'variance_amount': ['variance', 'diff', 'shortfall'],

            # 3. Date & Time
            'transaction_date': ['transaction_date', 'trans_date', 'txn_date'],
            'value_date': ['value_date', 'val_date'],
            'posting_date': ['posting_date', 'post_date'],
            'reversal_date': ['reversal_date', 'rev_date'],

            # 4. Flow & Status
            'debit_credit_indicator': ['dr_cr', 'd_c', 'direction'],
            'transaction_type': ['txn_type', 'trans_type', 'payment_type'],
            'reversal_flag': ['is_reversal', 'reversed'],
            'partial_flag': ['is_partial', 'part_payment'],

            # 5. Channel
            'collection_channel': ['channel', 'collection_mode', 'pay_channel'],
            'payment_gateway': ['gateway', 'processor', 'provider'],
            'agent_id': ['agent_id', 'collector_id'],

            # 6. Actors
            'payer_identifier': ['payer_id', 'customer_id', 'payer_ref'],
            'collector_identifier': ['collector_id', 'agent_code'],
            'merchant_identifier': ['merchant_id', 'merchant_code'],
            'beneficiary_identifier': ['beneficiary_id', 'receiver_id'],
            'organization_unit': ['org_unit', 'unit', 'dept'],
            'location_code': ['location_code', 'lga_code'],

            # 7. Revenue Classification
            'revenue_stream': ['revenue_stream', 'rev_stream'],
            'legal_basis_code': ['legal_basis', 'law_code', 'enactment'],
            'revenue_category': ['revenue_category', 'rev_cat'],

            # 8. Revenue Ownership
            'revenue_owner_entity': ['rev_owner', 'owner_entity'],
            'collecting_entity': ['collecting_entity', 'collector'],
            'beneficiary_entity': ['beneficiary_entity', 'beneficiary'],
            'revenue_account_type': ['account_type', 'rev_acc_type'],
            'fiscal_jurisdiction': ['jurisdiction', 'state', 'federal'],

            # 9. Revenue Recognition
            'revenue_recognition_status': ['rec_status', 'recognition_status'],
            'revenue_recognition_date': ['rec_date', 'recognition_date'],
            'recognition_trigger': ['rec_trigger', 'trigger_event'],
            'recognition_method': ['rec_method', 'method'],

            # 10. Revenue Splitting
            'revenue_gross_amount': ['rev_gross', 'gross_rev'],
            'revenue_net_amount': ['rev_net', 'net_rev'],
            'revenue_retained_amount': ['retained_amt', 'retained'],
            'revenue_shared_amount': ['shared_amt', 'shared'],
            'revenue_leakage_amount': ['leakage', 'lost_rev'],
            'revenue_split_rule_id': ['split_rule', 'rule_id'],
            'revenue_split_ratio': ['split_ratio', 'sharing_ratio', 'percentage'],
            'revenue_split_amount': ['split_amt', 'share_amt'],
            'revenue_split_beneficiary': ['split_bene', 'share_holder'],
            'revenue_split_status': ['split_status', 'sharing_status'],

            # 11. Fiscal Budget
            'budget_code': ['budget_code', 'vote_code'],
            'appropriation_code': ['appropriation', 'appr_code'],
            'fiscal_period': ['period', 'month', 'quarter'],

            # 12. Settlement Assurance
            'settlement_account_type': ['set_acc_type', 'settlement_type'],
            'settlement_channel': ['set_channel', 'payout_channel'],
            'is_confirmed_in_gifmis': ['gifmis_status', 'is_gifmis'],
            'leakage_alert': ['leakage_flag', 'is_leakage'],
            'settlement_confidence_score': ['set_score', 'confidence']
        }

        for canon_field, hints in field_hints.items():
            found_key = cls.fuzzy_find(raw_data, hints)
            if found_key:
                mapping[canon_field] = found_key

        return mapping
