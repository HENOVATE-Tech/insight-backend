from typing import Dict, Any, Optional
from datetime import datetime
from uuid import uuid4
from app.ingestion.schemas.transaction import RawTransaction
from app.ingestion.intelligence import DataCleanser, IngestionIntelligence

class IngestionAdapter:
    """
    The Universal Translator (Upgraded).
    Now with fuzzy intelligence and deep cleaning capabilities.
    """
    
    def __init__(self, mapping_config: Dict[str, str] = None, transformations: Dict[str, str] = None):
        self.mapping = mapping_config or {}
        self.transformations = transformations or {}
        self.cleanser = DataCleanser()

    def normalize(self, raw_data: Dict[str, Any], tenant_id: str, source_id: str, ingestion_mode: str = "PUSH") -> Optional[RawTransaction]:
        try:
            # 1. Helper to fetch value from path
            def get_val(data, path):
                if not path: return None
                keys = path.split('.')
                val = data
                for k in keys:
                    if isinstance(val, dict):
                        val = val.get(k)
                    else:
                        return None
                    if val is None: return None
                return val

            # 0. PRE-PROCESSING: Unpack "dirty" complex columns (USER REQUEST: SPLIT)
            # Handles cases where one column contains "amount:500, ref:123" or JSON
            expanded_data = raw_data.copy()
            for key, value in raw_data.items():
                # Heuristic: String with potential delimiters
                if isinstance(value, str) and ((':' in value or '=' in value or '|' in value or '{' in value) and len(value) > 3):
                    # Potential complex column
                    unpacked = self.cleanser.parse_complex_column(value)
                    if unpacked:
                        # Merge unpacked data. 
                        # We apply a prefix if collision with existing key? 
                        # For ingestion, if 'amount' is packed inside 'data', we want 'amount'.
                        for k, v in unpacked.items():
                            if k not in expanded_data or not expanded_data[k]:
                                expanded_data[k] = v
            
            # Switch context to use expanded data
            raw_data = expanded_data

            # 2. Field Discovery (Strict Mapping + Intelligence Fallback)
            # We ALWAYS analyze to have a per-field fallback
            intelligence_mapped = IngestionIntelligence.analyze_record(raw_data)
            
            def resolve_field(canonical_key, mapping_key):
                # Try explicit mapping (path like 'user.id')
                val = get_val(raw_data, self.mapping.get(mapping_key))
                if val is not None: return val
                # Fallback to fuzzy intelligence
                intel_key = intelligence_mapped.get(canonical_key)
                if intel_key: return raw_data.get(intel_key)
                return None

            # 5. Extract Cleaning Rules
            cleaning_rules = self.transformations.get('cleaning_rules', {})

            # RULE-001 & RULE-002: Null & Mandatory
            
            # Helper to apply common string cleaners
            def clean_string_field(val, rules, field_type=None):
                if val is None: return None
                # RULE-001: Null Normalization
                if rules.get('null_normalization', True):
                    val = self.cleanser.clean_nulls(val)
                    if val is None: return None
                
                # RULE-021: Trim Whitespace
                if rules.get('trim_whitespace', True) and isinstance(val, str):
                    val = val.strip()

                # RULE-006: Text Case
                if rules.get('text_case_standardization', False) and isinstance(val, str):
                    if field_type == 'name':
                         val = self.cleanser.clean_text_case(val, 'title')
                    elif field_type == 'email':
                         val = val.lower()

                # RULE-017: Encoding
                if rules.get('encoding_repair', True) and isinstance(val, str):
                     val = self.cleanser.sanitize_string(val)
                     
                # New Validations
                if field_type == 'email' and rules.get('validate_emails', False):
                     val = self.cleanser.clean_email(val)
                elif field_type == 'phone' and rules.get('validate_phone_numbers', False):
                     val = self.cleanser.clean_phone(val)

                return val

            # 3. EXTRACTION & CLEANING
            
            # Amount & Embedded Currency
            raw_amt = resolve_field('amount', 'amount')
            # RULE-011: Negative Value Handling
            allow_neg = not cleaning_rules.get('negative_value_handling', False)
            
            amount, amt_penalty, amount_embedded_currency = self.cleanser.clean_amount(raw_amt, allow_negative=allow_neg)
            
            # Reference
            raw_ref = resolve_field('external_ref', 'external_ref')
            raw_ref = clean_string_field(raw_ref, cleaning_rules)
            external_ref = self.cleanser.sanitize_string(raw_ref) if raw_ref else f"GEN_{uuid4()}"
            
            # Date
            raw_date = resolve_field('date', 'date')
            timestamp, date_penalty = self.cleanser.clean_date(raw_date)
            
            # RULE-005 Relaxation: Default to NOW/IngestionTime if missing
            if not timestamp:
                timestamp = datetime.utcnow()
                date_penalty = 0.5
            
            # Sender/Receiver (NEW Validation Application)
            raw_sender = resolve_field('sender', 'sender') or resolve_field('sender', 'sender_id')
            sender_id = clean_string_field(raw_sender, cleaning_rules, field_type='name') # Heuristic: sender might be name
            
            # Check if Sender/Receiver are Email/Phone
            # If map says it's email, or value looks like email
            if sender_id and '@' in sender_id:
                  sender_id = clean_string_field(sender_id, cleaning_rules, field_type='email')
            # RULE-005: Date Normalization (Implicit in clean_date)
            
            # 4. Flow Direction Logic
            flow_dir = self.mapping.get("default_flow_type")
            if not flow_dir:
                raw_flow = resolve_field('status', 'flow_field') or raw_data.get('type')
                if raw_flow and str(raw_flow).lower() in ["credit", "cr", "in", "deposit"]:
                    flow_dir = "INFLOW"
                else:
                    flow_dir = "OUTFLOW"

            # 5. Currency Resolution Logic
            record_currency = resolve_field('currency', 'currency')
            # RULE-013: Currency Normalization (Clean Code)
            if record_currency and cleaning_rules.get('currency_normalization', True):
                 # We assume clean_amount logic or basic strip
                 record_currency = str(record_currency).strip().upper()[:3]
                 
            embedded_currency = amount_embedded_currency
            config_currency = self.mapping.get("default_currency")
            
            final_currency = "NGN" # Absolute Fallback
            if record_currency and str(record_currency).strip():
                final_currency = str(record_currency).strip().upper()[:3] 
            elif embedded_currency:
                final_currency = embedded_currency
            elif config_currency:
                final_currency = config_currency

            # 6. Quality Score Calculation
            quality_score = 1.0

            # ADAPTIVE SCORING: For API/Logs, Amount is less critical than for Bank Statements
            if ingestion_mode in ["API", "PULL", "WEBHOOK", "REST"] and amount == 0.0:
                 # Reduce penalty for missing amount in API mode (Treat as Event Log)
                 amt_penalty = min(amt_penalty, 0.1)

            quality_score -= amt_penalty
            quality_score -= date_penalty
            if not raw_ref: quality_score -= 0.1
            
            # Confidence penalty if we relied heavily on intelligence for core fields
            if not (self.mapping.get("amount") and self.mapping.get("external_ref")):
                quality_score *= 0.8 

            # RULE-002: Mandatory Field Enforcement
            if cleaning_rules.get('mandatory_field_enforcement', True):
                # Relaxed: Allow 0 amount if we have a valid reference AND timestamp. 
                # This allows "Log" type data or non-financial events.
                if amount == 0.0 and amt_penalty > 0.8: 
                    if not (external_ref and timestamp): # Only drop if we ALSO lack other criticals like Ref
                         # print(f"DEBUG DROP: Amount 0, Ref={external_ref}, Time={timestamp}")
                         return None 
                
                # Timestamp is now guaranteed by Line 118 default, so this check acts as a sanity check
                if not timestamp:
                     return None # Should not happen

            if quality_score < 0.3:
                print(f"🚨 [Ingest] Dropping Critically Dirty Record ({quality_score})")
                return None

            # 7. Entity Cleaning (Names)
            sender_raw = clean_string_field(resolve_field('sender', 'sender'), cleaning_rules)
            receiver_raw = clean_string_field(resolve_field('receiver', 'receiver'), cleaning_rules)
            
            if cleaning_rules.get('text_case_standardization', False):
                 sender_raw = self.cleanser.clean_text_case(sender_raw, 'title')
                 receiver_raw = self.cleanser.clean_text_case(receiver_raw, 'title')

            # DEBUG LOGGING FOR GITHUB ISSUE
            try:
                with open("debug_ingest.txt", "a") as f:
                    f.write(f"Record: Ref={external_ref}, Amount={amount}, Mode={ingestion_mode}\n")
                    f.write(f"Raw Keys: {list(raw_data.keys())}\n")
                    f.write(f"Mapped Amount Key: {self.mapping.get('amount')}\n")
                    f.write(f"Resolved Raw Amount: {raw_amt}\n")
                    f.write("-" * 20 + "\n")
            except: pass

            return RawTransaction(
                tenant_id=tenant_id,
                source_type=ingestion_mode.lower(),
                ingestion_mode=ingestion_mode,
                raw_payload=raw_data,
                external_ref_id=external_ref,
                amount_major=amount,
                currency=final_currency,
                flow_direction=flow_dir,
                timestamp=timestamp,
                quality_score=max(0.0, quality_score),
                sender_id=self.cleanser.sanitize_string(sender_raw),
                receiver_id=self.cleanser.sanitize_string(receiver_raw),
                description=clean_string_field(resolve_field('description', 'description'), cleaning_rules),
                category=clean_string_field(resolve_field('category', 'category'), cleaning_rules),
                channel=clean_string_field(resolve_field('channel', 'channel'), cleaning_rules),
                tax_amount=self.cleanser.clean_amount(resolve_field('tax_amount', 'tax_amount'))[0],
                fee_amount=self.cleanser.clean_amount(resolve_field('fee_amount', 'fee_amount'))[0],
                location_city=self.cleanser.clean_text_case(resolve_field('location_city', 'location_city'), 'title') if cleaning_rules.get('text_case_standardization') else resolve_field('location_city', 'location_city'),
                location_country=resolve_field('location_country', 'location_country'),
                ip_address=resolve_field('ip_address', 'ip_address'),
                bank_name=clean_string_field(resolve_field('bank_name', 'bank_name'), cleaning_rules),
                bank_code=resolve_field('bank_code', 'bank_code'),
                account_number=resolve_field('account_number', 'account_number'),
                account_type=resolve_field('account_type', 'account_type'),
                swift_bic=resolve_field('swift_bic', 'swift_bic'),
                sort_code=resolve_field('sort_code', 'sort_code'),
                ledger_balance_after=self.cleanser.clean_amount(resolve_field('ledger_balance_after', 'ledger_balance_after'))[0], 
                wallet_id=resolve_field('wallet_id', 'wallet_id'),
                gateway_name=resolve_field('gateway_name', 'gateway_name'),
                merchant_id=resolve_field('merchant_id', 'merchant_id'),
                pos_terminal_id=resolve_field('pos_terminal_id', 'pos_terminal_id'),
                device_fingerprint=resolve_field('device_fingerprint', 'device_fingerprint'),
                payment_method_type=resolve_field('payment_method_type', 'payment_method_type'),
                revenue_head=resolve_field('revenue_head', 'revenue_head'),
                agency_code=resolve_field('agency_code', 'agency_code'),
                assessment_id=resolve_field('assessment_id', 'assessment_id'),
                tax_payer_id=resolve_field('tax_payer_id', 'tax_payer_id'),
                payment_item_code=resolve_field('payment_item_code', 'payment_item_code'),
                commission_amount=self.cleanser.clean_amount(resolve_field('commission_amount', 'commission_amount'))[0],
                settlement_splits=resolve_field('settlement_splits', 'settlement_splits') or [],
                settlement_amount=self.cleanser.clean_amount(resolve_field('settlement_amount', 'settlement_amount'))[0],
                settlement_ref=resolve_field('settlement_ref', 'settlement_ref'),
                status="SUCCESS"
            )
        except Exception as e:
            print(f"❌ Critical Normalization Error: {e}")
            return None
