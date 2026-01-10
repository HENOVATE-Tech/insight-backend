
from typing import Dict, Any, Optional
from uuid import uuid4
from domains.ingestion_file.schemas import RawTransaction
from domains.ingestion_file.intelligence import DataCleanser, IngestionIntelligence

class IngestionAdapter:
    """
    The Universal Translator (Upgraded).
    Now with fuzzy intelligence and deep cleaning capabilities.
    """
    
    def __init__(self, mapping_config: Dict[str, str] = None, transformations: Dict[str, str] = None):
        self.mapping = mapping_config or {}
        self.transformations = transformations or {}
        self.cleanser = DataCleanser()
        self._intel_cache = {} # Performance: Cache discovery results

    def normalize(self, raw_data: Dict[str, Any], tenant_id: str, source_id: str, ingestion_mode: str = "PUSH") -> Tuple[Optional[RawTransaction], Optional[str]]:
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
            
            # DEFENSIVE: Ensure transformations is a dict
            config = self.transformations if isinstance(self.transformations, dict) else {}
            
            if config.get('unpack_complex', True):
                for key, value in raw_data.items():
                    # Optimization: Skip expensive parsing for non-strings or very short strings
                    # Also skip if it looks like a clean date/time (contains : but is a standard format)
                    if isinstance(value, str) and len(value) > 5:
                        # If it contains core JSON/KV markers but isn't just a timestamp
                        if (':' in value or '=' in value or '|' in value or '{' in value):
                            # Heuristic: If it has multiple colons it might be a timestamp (H:M:S) 
                            # If it doesn't have a delimiter like , or ; or | and it has colons, it's likely just a time string
                            if value.count(':') > 1 and not any(d in value for d in [',', ';', '|', '=']):
                                continue
                                
                            unpacked = self.cleanser.parse_complex_column(value)
                            if unpacked:
                                for k, v in unpacked.items():
                                    if k not in expanded_data or not expanded_data[k]:
                                        expanded_data[k] = v
            
            raw_data = expanded_data

            # 2. Field Discovery (Strict Mapping + Intelligence Fallback)
            # Optimization: Cache mapping if keys are the same (Common in CSV/Batch)
            keys_hash = tuple(sorted(raw_data.keys()))
            if config.get('fuzzy_discovery', True):
                if keys_hash in self._intel_cache:
                    intelligence_mapped = self._intel_cache[keys_hash]
                else:
                    intelligence_mapped = IngestionIntelligence.analyze_record(raw_data)
                    self._intel_cache[keys_hash] = intelligence_mapped
            else:
                intelligence_mapped = {}
            
            def resolve_field(canonical_key, mapping_key):
                # Try explicit mapping (path like 'user.id')
                val = get_val(raw_data, self.mapping.get(mapping_key))
                if val is not None: return val
                # Fallback to fuzzy intelligence
                intel_key = intelligence_mapped.get(canonical_key)
                if intel_key: return raw_data.get(intel_key)
                return None

            # 5. Extract Cleaning Rules
            # Rule Application Context
            # cleaning_rules IS the config dict now
            cleaning_rules = config 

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
            quality_score -= amt_penalty
            quality_score -= date_penalty
            if not raw_ref: quality_score -= 0.1
            
            # Confidence penalty if we relied heavily on intelligence for core fields
            if not (self.mapping.get("amount") and self.mapping.get("external_ref")):
                quality_score *= 0.8 

            # RULE-002: Mandatory Field Enforcement
            if cleaning_rules.get('mandatory_field_enforcement', True):
                if amount == 0.0 and amt_penalty > 0.8: # Likely failed parse
                     print(f"DEBUG: Dropped due to bad amount: {amount} | penalty: {amt_penalty}", flush=True)
                     return None, f"Invalid Amount: {raw_amt} -> {amount}"
                if not timestamp:
                     print(f"DEBUG: Dropped due to NO TIMESTAMP | raw_date: {raw_date}", flush=True)
                     return None, f"Missing/Invalid Date: {raw_date}"

            # Dynamic Quality Threshold
            threshold = self.transformations.get('quality_threshold', 0.4)
            if quality_score < threshold:
                print(f"🚨 [Ingest] Dropping Record below Threshold {threshold} ({quality_score})")
                return None, f"Low Quality Score: {quality_score} < {threshold}"

            # 7. Entity Cleaning (Names)
            sender_raw = clean_string_field(resolve_field('sender', 'sender'), cleaning_rules)
            receiver_raw = clean_string_field(resolve_field('receiver', 'receiver'), cleaning_rules)
            
            if cleaning_rules.get('text_case_standardization', False):
                 sender_raw = self.cleanser.clean_text_case(sender_raw, 'title')
                 receiver_raw = self.cleanser.clean_text_case(receiver_raw, 'title')

            txn_obj = RawTransaction(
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
                
                # Settlement Data
                settlement_amount=self.cleanser.clean_amount(resolve_field('settlement_amount', 'settlement_amount'))[0],
                settlement_ref=resolve_field('settlement_ref', 'settlement_ref'),
                category=clean_string_field(resolve_field('category', 'category'), cleaning_rules),
                channel=clean_string_field(resolve_field('channel', 'channel'), cleaning_rules),
                tax_amount=self.cleanser.clean_amount(resolve_field('tax_amount', 'tax_amount'))[0],
                fee_amount=self.cleanser.clean_amount(resolve_field('fee_amount', 'fee_amount'))[0],
                location_city=self.cleanser.clean_text_case(resolve_field('location_city', 'location_city'), 'title') if cleaning_rules.get('text_case_standardization') else resolve_field('location_city', 'location_city'),
                location_country=resolve_field('location_country', 'location_country'),
                ip_address=resolve_field('ip_address', 'ip_address'),
                bank_name=clean_string_field(resolve_field('bank_name', 'bank_name'), cleaning_rules),
                bank_code=str(resolve_field('bank_code', 'bank_code')).split('.')[0] if resolve_field('bank_code', 'bank_code') else None,
                account_number=str(resolve_field('account_number', 'account_number')).split('.')[0] if resolve_field('account_number', 'account_number') else None,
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
                revenue_head_name=resolve_field('revenue_head_name', 'revenue_head_name'),
                agency_code=resolve_field('agency_code', 'agency_code'),
                mda_id=resolve_field('mda_id', 'mda_id'),
                mda_name=resolve_field('mda_name', 'mda_name'),
                assessment_id=resolve_field('assessment_id', 'assessment_id'),
                tax_payer_id=resolve_field('tax_payer_id', 'tax_payer_id'),
                payer_type=resolve_field('payer_type', 'payer_type'),
                nin=resolve_field('nin', 'nin'),
                bvn=resolve_field('bvn', 'bvn'),
                business_reg_no=resolve_field('business_reg_no', 'business_reg_no'),
                payment_item_code=resolve_field('payment_item_code', 'payment_item_code'),
                
                # Deep Government Semantics
                rrr_number=resolve_field('rrr_number', 'rrr_number'),
                fiscal_year=resolve_field('fiscal_year', 'fiscal_year'),
                economic_segment=resolve_field('economic_segment', 'economic_segment'),
                admin_segment=resolve_field('admin_segment', 'admin_segment'),
                programme_segment=resolve_field('programme_segment', 'programme_segment'),
                location_segment=resolve_field('location_segment', 'location_segment'),

                # --- 88-FIELD GOV MAPPING EXPANSION ---
                
                # 2. Identity
                internal_transaction_id=resolve_field('internal_transaction_id', 'internal_transaction_id'),
                batch_reference=resolve_field('batch_reference', 'batch_reference'),
                
                # 3. Monetary Amounts (Extended)
                gross_amount=self.cleanser.clean_amount(resolve_field('gross_amount', 'gross_amount'))[0],
                expected_amount=self.cleanser.clean_amount(resolve_field('expected_amount', 'expected_amount'))[0],
                confirmed_settled_amount=self.cleanser.clean_amount(resolve_field('settled_amount', 'settled_amount'))[0], # Using custom var to avoid clash
                variance_amount=self.cleanser.clean_amount(resolve_field('variance_amount', 'variance_amount'))[0],
                commission_amount=self.cleanser.clean_amount(resolve_field('commission_amount', 'commission_amount'))[0],

                # 4. Dates
                transaction_date=self.cleanser.clean_date(resolve_field('transaction_date', 'transaction_date'))[0],
                posting_date=self.cleanser.clean_date(resolve_field('posting_date', 'posting_date'))[0],
                reversal_date=self.cleanser.clean_date(resolve_field('reversal_date', 'reversal_date'))[0],
                revenue_recognition_date=self.cleanser.clean_date(resolve_field('revenue_recognition_date', 'revenue_recognition_date'))[0],

                # 5. Flow & Status
                debit_credit_indicator=resolve_field('debit_credit_indicator', 'debit_credit_indicator'),
                transaction_type=resolve_field('transaction_type', 'transaction_type'),
                reversal_flag=self.cleanser.clean_boolean(resolve_field('reversal_flag', 'reversal_flag')),
                partial_flag=self.cleanser.clean_boolean(resolve_field('partial_flag', 'partial_flag')),

                # 6. Channel
                collection_channel=resolve_field('collection_channel', 'collection_channel'),
                agent_id=resolve_field('agent_id', 'agent_id'),

                # 7. Actors
                payer_identifier=resolve_field('payer_identifier', 'payer_identifier'),
                collector_identifier=resolve_field('collector_identifier', 'collector_identifier'),
                merchant_identifier=resolve_field('merchant_identifier', 'merchant_identifier'),
                beneficiary_identifier=resolve_field('beneficiary_identifier', 'beneficiary_identifier'),
                organization_unit=resolve_field('organization_unit', 'organization_unit'),
                location_code=resolve_field('location_code', 'location_code'),

                # 8. Revenue Classification
                revenue_stream=resolve_field('revenue_stream', 'revenue_stream'),
                legal_basis_code=resolve_field('legal_basis_code', 'legal_basis_code'),
                revenue_category=resolve_field('revenue_category', 'revenue_category'),
                revenue_code=resolve_field('revenue_code', 'revenue_code'),
                revenue_name=resolve_field('revenue_name', 'revenue_name'),

                # 9. Revenue Ownership
                revenue_owner_entity=resolve_field('revenue_owner_entity', 'revenue_owner_entity'),
                collecting_entity=resolve_field('collecting_entity', 'collecting_entity'),
                beneficiary_entity=resolve_field('beneficiary_entity', 'beneficiary_entity'),
                revenue_account_type=resolve_field('revenue_account_type', 'revenue_account_type'),
                fiscal_jurisdiction=resolve_field('fiscal_jurisdiction', 'fiscal_jurisdiction'),
                
                # 10. Revenue Recognition
                revenue_recognition_status=resolve_field('revenue_recognition_status', 'revenue_recognition_status'),
                recognition_trigger=resolve_field('recognition_trigger', 'recognition_trigger'),
                recognition_method=resolve_field('recognition_method', 'recognition_method'),

                # 11. Revenue Splitting
                revenue_gross_amount=self.cleanser.clean_amount(resolve_field('revenue_gross_amount', 'revenue_gross_amount'))[0],
                revenue_net_amount=self.cleanser.clean_amount(resolve_field('revenue_net_amount', 'revenue_net_amount'))[0],
                revenue_retained_amount=self.cleanser.clean_amount(resolve_field('revenue_retained_amount', 'revenue_retained_amount'))[0],
                revenue_shared_amount=self.cleanser.clean_amount(resolve_field('revenue_shared_amount', 'revenue_shared_amount'))[0],
                revenue_leakage_amount=self.cleanser.clean_amount(resolve_field('revenue_leakage_amount', 'revenue_leakage_amount'))[0],
                revenue_split_rule_id=resolve_field('revenue_split_rule_id', 'revenue_split_rule_id'),
                revenue_split_ratio=self.cleanser.clean_amount(resolve_field('revenue_split_ratio', 'revenue_split_ratio'))[0],
                revenue_split_amount=self.cleanser.clean_amount(resolve_field('revenue_split_amount', 'revenue_split_amount'))[0],
                revenue_split_beneficiary=resolve_field('revenue_split_beneficiary', 'revenue_split_beneficiary'),
                revenue_split_status=resolve_field('revenue_split_status', 'revenue_split_status'),

                # 12. Fiscal Budget
                budget_code=resolve_field('budget_code', 'budget_code'),
                appropriation_code=resolve_field('appropriation_code', 'appropriation_code'),
                fiscal_period=resolve_field('fiscal_period', 'fiscal_period'),

                # 13. Settlement Assurance
                settlement_account_type=resolve_field('settlement_account_type', 'settlement_account_type'),
                settlement_channel=resolve_field('settlement_channel', 'settlement_channel'),
                is_confirmed_in_gifmis=self.cleanser.clean_boolean(resolve_field('is_confirmed_in_gifmis', 'is_confirmed_in_gifmis')),
                leakage_alert=self.cleanser.clean_boolean(resolve_field('leakage_alert', 'leakage_alert')),
                settlement_confidence_score=int(resolve_field('settlement_confidence_score', 'settlement_confidence_score') or 0),
                
                # --- FINTECH MAPPING ---
                provider_reference=resolve_field('provider_reference', 'provider_reference'),
                session_id=resolve_field('session_id', 'session_id'),
                device_id=resolve_field('device_id', 'device_id'),
                msp_name=resolve_field('msp_name', 'psp_name'),
                service_charge_amount=self.cleanser.clean_amount(resolve_field('service_charge_amount', 'service_charge_amount'))[0],
                fx_spread=self.cleanser.clean_amount(resolve_field('fx_spread', 'fx_spread'))[0],
                economic_intent=resolve_field('economic_intent', 'economic_intent'),
                
                # Wallet
                wallet_type=resolve_field('wallet_type', 'wallet_type'),
                wallet_balance_before=self.cleanser.clean_amount(resolve_field('wallet_balance_before', 'wallet_balance_before'))[0],
                wallet_balance_after=self.cleanser.clean_amount(resolve_field('wallet_balance_after', 'wallet_balance_after'))[0],
                float_account_indicator=self.cleanser.clean_boolean(resolve_field('float_account_indicator', 'float_account_indicator')),

                # Lending
                loan_id=resolve_field('loan_id', 'loan_id'),
                loan_type=resolve_field('loan_type', 'loan_type'),
                principal_amount=self.cleanser.clean_amount(resolve_field('principal_amount', 'principal_amount'))[0],
                interest_rate=self.cleanser.clean_amount(resolve_field('interest_rate', 'interest_rate'))[0],
                interest_amount=self.cleanser.clean_amount(resolve_field('interest_amount', 'interest_amount'))[0],
                repayment_amount=self.cleanser.clean_amount(resolve_field('repayment_amount', 'repayment_amount'))[0],
                outstanding_balance=self.cleanser.clean_amount(resolve_field('outstanding_balance', 'outstanding_balance'))[0],
                loan_status=resolve_field('loan_status', 'loan_status'),
                
                # Investment
                investment_account_id=resolve_field('investment_account_id', 'investment_account_id'),
                investment_type=resolve_field('investment_type', 'investment_type'),
                instrument_code=resolve_field('instrument_code', 'instrument_code'),
                units_quantity=self.cleanser.clean_amount(resolve_field('units_quantity', 'units_quantity'))[0],
                unit_price=self.cleanser.clean_amount(resolve_field('unit_price', 'unit_price'))[0],
                market_value=self.cleanser.clean_amount(resolve_field('market_value', 'market_value'))[0],
                yield_amount=self.cleanser.clean_amount(resolve_field('yield_amount', 'yield_amount'))[0],
                maturity_date=self.cleanser.clean_date(resolve_field('maturity_date', 'maturity_date'))[0],

                # Trading
                trade_id=resolve_field('trade_id', 'trade_id'),
                asset_class=resolve_field('asset_class', 'asset_class'),
                symbol=resolve_field('symbol', 'symbol'),
                order_type=resolve_field('order_type', 'order_type'),
                order_quantity=self.cleanser.clean_amount(resolve_field('order_quantity', 'order_quantity'))[0],
                executed_price=self.cleanser.clean_amount(resolve_field('executed_price', 'executed_price'))[0],
                executed_value=self.cleanser.clean_amount(resolve_field('executed_value', 'executed_value'))[0],
                trade_status=resolve_field('trade_status', 'trade_status'),
                
                # Regulatory
                regulator_code=resolve_field('regulator_code', 'regulator_code'),
                reporting_category=resolve_field('reporting_category', 'reporting_category'),
                reporting_period=resolve_field('reporting_period', 'reporting_period'),

                # --- BANKING MAPPING ---
                rrn=resolve_field('rrn', 'rrn'),
                swift_mt_reference=resolve_field('swift_mt_reference', 'swift_mt_reference'),
                vat_amount=self.cleanser.clean_amount(resolve_field('vat_amount', 'vat_amount'))[0],
                stamp_duty_amount=self.cleanser.clean_amount(resolve_field('stamp_duty_amount', 'stamp_duty_amount'))[0],
                reversal_reason=resolve_field('reversal_reason', 'reversal_reason'),
                channel_reference=resolve_field('channel_reference', 'channel_reference'),
                atm_terminal_id=resolve_field('atm_terminal_id', 'atm_terminal_id'),
                branch_code=resolve_field('branch_code', 'branch_code'),
                
                source_account_number=resolve_field('source_account_number', 'source_account_number'),
                destination_account_number=resolve_field('destination_account_number', 'destination_account_number'),
                account_status=resolve_field('account_status', 'account_status'),
                nostro_account=resolve_field('nostro_account', 'nostro_account'),
                
                card_pan_masked=resolve_field('card_pan_masked', 'card_pan_masked'),
                card_network=resolve_field('card_network', 'card_network'),
                authorization_code=resolve_field('authorization_code', 'authorization_code'),
                chargeback_flag=self.cleanser.clean_boolean(resolve_field('chargeback_flag', 'chargeback_flag')),
                
                fx_transaction_type=resolve_field('fx_transaction_type', 'fx_transaction_type'),
                treasury_book=resolve_field('treasury_book', 'treasury_book'),
                hedging_indicator=self.cleanser.clean_boolean(resolve_field('hedging_indicator', 'hedging_indicator')),
                
                trade_reference=resolve_field('trade_reference', 'trade_reference'),
                issuing_bank=resolve_field('issuing_bank', 'issuing_bank'),
                
                clearing_system=resolve_field('clearing_system', 'clearing_system'),
                clearing_reference=resolve_field('clearing_reference', 'clearing_reference'),
                settlement_bank=resolve_field('settlement_bank', 'settlement_bank'),
                
                cash_reserve_impact=self.cleanser.clean_amount(resolve_field('cash_reserve_impact', 'cash_reserve_impact'))[0],
                liquidity_ratio_impact=self.cleanser.clean_amount(resolve_field('liquidity_ratio_impact', 'liquidity_ratio_impact'))[0],
                sanctions_screening_status=resolve_field('sanctions_screening_status', 'sanctions_screening_status'),
                
                mfb_classification=resolve_field('mfb_classification', 'mfb_classification'),
                group_lending_indicator=self.cleanser.clean_boolean(resolve_field('group_lending_indicator', 'group_lending_indicator')),
                agent_banking_flag=self.cleanser.clean_boolean(resolve_field('agent_banking_flag', 'agent_banking_flag')),
                
                # Integrity & Confidence
                api_event_id=resolve_field('api_event_id', 'api_event_id'),
                data_hash=resolve_field('data_hash', 'data_hash'),
                absence_classification=resolve_field('absence_classification', 'absence_classification'),
                confidence_reason=resolve_field('confidence_reason', 'confidence_reason'),

                # Financials (GovTech & Fintech)
                net_amount=self.cleanser.clean_amount(resolve_field('net_amount', 'net_amount'))[0],
                exchange_rate=self.cleanser.clean_amount(resolve_field('exchange_rate', 'exchange_rate'))[0],
                transaction_purpose=clean_string_field(resolve_field('purpose', 'transaction_purpose'), cleaning_rules),

                # Fintech Accounts
                source_account_id=resolve_field('source_account_id', 'source_account_id'),
                destination_account_id=resolve_field('destination_account_id', 'destination_account_id'),
                source_account_type=resolve_field('source_account_type', 'source_account_type'),
                destination_account_type=resolve_field('destination_account_type', 'destination_account_type'),
                opening_balance=self.cleanser.clean_amount(resolve_field('opening_balance', 'opening_balance'))[0],
                closing_balance=self.cleanser.clean_amount(resolve_field('closing_balance', 'closing_balance'))[0],
                available_balance_after=self.cleanser.clean_amount(resolve_field('available_balance_after', 'available_balance_after'))[0],
                
                # KYC / Risk
                customer_type=resolve_field('customer_type', 'customer_type'),
                kyc_level=resolve_field('kyc_level', 'kyc_level'),
                velocity_flag=resolve_field('velocity_flag', 'velocity_flag'),
                aml_flag=resolve_field('aml_flag', 'aml_flag'),
                sanction_check_status=resolve_field('sanction_check_status', 'sanction_check_status'),
                compliance_status=resolve_field('compliance_status', 'compliance_status'),

                # Forensic & Traceability
                network_latency=resolve_field('network_latency', 'network_latency'),
                ledger_partition=resolve_field('ledger_partition', 'ledger_partition'),
                settlement_id=resolve_field('settlement_id', 'settlement_id'),

                # Disputes
                dispute_id=resolve_field('dispute_id', 'dispute_id'),
                chargeback_status=resolve_field('chargeback_status', 'chargeback_status'),
                support_ticket_id=resolve_field('support_ticket_id', 'support_ticket_id'),

                settlement_status=clean_string_field(resolve_field('settlement_status', 'settlement_status'), cleaning_rules),
                settlement_batch_id=resolve_field('settlement_batch_id', 'settlement_batch_id'),
                settlement_account=resolve_field('settlement_account', 'settlement_account'),
                settlement_date=self.cleanser.clean_date(resolve_field('settlement_date', 'settlement_date'))[0],
                
                # Core Banking
                transaction_code=resolve_field('transaction_code', 'transaction_code'),
                posting_type=resolve_field('posting_type', 'posting_type'),
                debit_account_no=resolve_field('debit_account_no', 'debit_account_no'),
                credit_account_no=resolve_field('credit_account_no', 'credit_account_no'),
                debit_gl_account=resolve_field('debit_gl_account', 'debit_gl_account'),
                credit_gl_account=resolve_field('credit_gl_account', 'credit_gl_account'),
                instrument_type=resolve_field('instrument_type', 'instrument_type'),
                instrument_reference=resolve_field('instrument_reference', 'instrument_reference'),
                value_date=self.cleanser.clean_date(resolve_field('value_date', 'value_date'))[0],

                authorized_by=resolve_field('authorized_by', 'authorized_by'),

                # Inter-Bank
                network_transaction_id=resolve_field('network_transaction_id', 'network_transaction_id'),
                sending_bank_code=resolve_field('sending_bank_code', 'sending_bank_code'),
                receiving_bank_code=resolve_field('receiving_bank_code', 'receiving_bank_code'),
                message_type_indicator=resolve_field('message_type_indicator', 'message_type_indicator'),
                processing_code=resolve_field('processing_code', 'processing_code'),
                response_code=resolve_field('response_code', 'response_code'),
                retrieval_reference_number=resolve_field('retrieval_reference_number', 'retrieval_reference_number'),
                trace_audit_number=resolve_field('trace_audit_number', 'trace_audit_number'),  

                # Regulatory
                rtgs_reference=resolve_field('rtgs_reference', 'rtgs_reference'),
                finality_flag=resolve_field('finality_flag', 'finality_flag'),
                pep_flag=resolve_field('pep_flag', 'pep_flag'),

                status="SUCCESS"
            )
            return txn_obj, None
        except Exception as e:
            print(f"CRITICAL Normalization Error: {e}", flush=True)
            return None, f"Exception: {str(e)}"
