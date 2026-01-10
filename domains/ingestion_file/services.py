
from typing import List, Dict, Any, Optional
from uuid import uuid4
from datetime import datetime
from sqlalchemy.ext.asyncio import AsyncSession
from domains.ingestion_api.models import CanonicalTransaction, GovernmentTransaction, FintechTransaction, BankTransaction
from domains.intelligence.models import QuarantinedRecord
from domains.ingestion_api.models import SourceConfig
from domains.ingestion_file.adapter import IngestionAdapter
from domains.ingestion_file.gatekeeper import IngestionGatekeeper
from domains.ingestion_file.models import Dataset
from sqlalchemy import select
from domains.data_prep.services import DataPrepService  # Injected Dependency

class IngestionService:
    """
    Unified Ingestion Logic.
    Separates the concerns of 'File Upload' and 'API Connectivity'.
    """
    
    @staticmethod
    async def process_records(
        db: AsyncSession,
        tenant_id: str,
        records: List[Dict[str, Any]],
        dataset_id: Optional[str] = None,
        source_id: Optional[str] = None,
        source_type: Optional[str] = None,
        mapping: Optional[dict] = None,
        transformations: Optional[dict] = None,
        ingestion_mode: str = "BATCH",
        filename: Optional[str] = None,
        file_role: Optional[Dict] = None,
        pipeline_config: Optional[Dict] = None # Applied Pipeline Settings
    ) -> Dict[str, Any]:
        """
        The core engine that converts raw dicts to Canonical Transactions.
        Provides a consistent flow for both Files and Streams.
        """
        # 0. Resolve Adapter with provided mapping or default
        # Merge transformations from pipeline_config if available
        # transformations can be a list of cleaning rules or a dict of flags
        if isinstance(transformations, list):
            final_rules = transformations
            final_adapter_config = {"cleaning_rules": transformations}
        else:
            final_adapter_config = (transformations or {}).copy()
            final_rules = final_adapter_config.get('cleaning_rules', [])

        if pipeline_config and 'transformations' in pipeline_config:
            if isinstance(final_adapter_config, dict):
                final_adapter_config.update(pipeline_config['transformations'])
            
        adapter = IngestionAdapter(mapping or {}, final_adapter_config)
        valid_items = []
        quarantined_items = []
        
        # Default Pipeline Config (Enable All if not provided)
        config = pipeline_config or {
            "stages": {
                "reception": True, "cleaning": True, "validation": True, "gatekeeper": True, "persistence": True,
                "reconciliation": False, "anomaly": False, "investigation": False
            }
        }
        stages = config.get("stages", {})

        # Import BankStatement explicitly to avoid circular imports at top level if necessary
        from domains.reconciliation.models import BankStatement
        
        # Determine Role Context
        role_category = (file_role or {}).get("role_category")
        role_type = (file_role or {}).get("role_type")
        role_subtype = (file_role or {}).get("role_subtype")
        
        # Fallback to source_type if role_category not explicitly set (Legacy/Simple mode)
        final_source_type = (file_role or {}).get("source_type") or source_type or "transaction"

        for record in records:
            try:
                current_record = record
                
                # 0. STAGE: Cleaning Engine (Automation)
                if stages.get("cleaning", True):
                    # final_rules here contains the list of RecipeSteps from the frontend
                    current_record = DataPrepService.apply_cleaning_rules(current_record, custom_rules=final_rules)
                
                # 1. STAGE: Normalization (Validation/standardization)
                # If validation stage is disabled, we might skip strict checks, but we still need normalization to match DB schema.
                # For this implementation, we assume normalization is core to "Reception" but strict validation logic could be skipped inside adapter.
                # Here we just proceed with normalization as it's structurally required.
                norm, fail_reason = adapter.normalize(current_record, tenant_id, source_id, ingestion_mode)
                
                if norm:
                    # Enrich with source_type
                    if final_source_type:
                        norm.category = final_source_type
                    
                    # 2. STAGE: Gatekeeper (Security & Noise Filtering)
                    if stages.get("gatekeeper", True):
                        is_allowed, reason = IngestionGatekeeper.should_allow(norm)
                        if not is_allowed:
                            quarantined_items.append(QuarantinedRecord(
                                tenant_id=tenant_id,
                                source_id=source_id,
                                filename=filename,
                                raw_payload=record,
                                failure_reason=f"Gatekeeper Rejected: {reason}",
                                status="OPEN"
                            ))
                            continue
                    
                    # 3. STAGE: Persistence Strategy
                    if not stages.get("persistence", True):
                        continue # Skip saving if persistence is off (e.g. Dry Run)

                    # Persistence Strategy (Router via Role Category)
                    # EXTERNAL SOURCES (Counterparty, Settlement) -> BankStatement Table
                    # Also include legacy source_type checks for backward compat
                    is_external = role_category in ["COUNTERPARTY_RECORD", "SETTLEMENT_CONFIRMATION"] or \
                                  final_source_type in ["BANK_STATEMENT", "POS_LOG", "SETTLEMENT_REPORT", "THIRD_PARTY", "CUSTOM"]


                    # SAFEGUARD: Force Internal Classification for Internal Ledgers
                    if "internal" in filename.lower():
                        is_external = False
                        
                    if is_external:
                        # Route to BankStatement Table for Reconciliation
                        db_item = BankStatement(
                            statement_id=str(uuid4()),
                            tenant_id=tenant_id,
                            bank_name="Ingested Source", 
                            account_number="N/A", 
                            amount=norm.amount_major,
                            value_date=norm.timestamp or datetime.utcnow(),
                            description=norm.description,
                            bank_ref=norm.external_ref_id or f"EXT-{uuid4().hex[:8]}",
                            
                            dataset_id=dataset_id, # Link to Dataset Group
                            
                            # Metadata
                            role_category=role_category or "COUNTERPARTY_RECORD",
                            role_type=role_type or final_source_type,
                            role_subtype=role_subtype,
                            source_type=role_type or final_source_type, 
                            
                            is_matched=False,
                            created_at=datetime.utcnow()
                        )
                        valid_items.append(db_item)
                    
                    # INTERNAL SOURCES (Primary Record)
                    else:
                        
                        # Determine Model based on available data or config
                        # Ideally passed via pipeline_config, defaulting to Government for now given the previous context
                        target_sector = pipeline_config.get("sector", "GOVERNMENT") if pipeline_config else "GOVERNMENT"

                        if target_sector == "FINTECH":
                            txn = FintechTransaction(
                                id=str(uuid4()),
                                tenant_id=tenant_id,
                                
                                # 2. Identity
                                transaction_reference=norm.provider_reference or norm.external_ref_id or f"TXN-{uuid4().hex[:8]}", # Fintech uses Provider Ref often
                                external_reference=norm.external_ref_id,
                                internal_transaction_id=norm.internal_transaction_id,
                                provider_reference=norm.provider_reference,
                                trace_id=str(uuid4()),
                                batch_id=dataset_id,
                                session_id=norm.session_id,
                                batch_reference=norm.batch_reference or dataset_id,

                                # 3. Monetary
                                transaction_amount=norm.amount_major,
                                gross_amount=norm.gross_amount or norm.amount_major,
                                net_amount=norm.net_amount or norm.amount_major,
                                fee_amount=norm.fee_amount,
                                service_charge_amount=norm.service_charge_amount,
                                commission_amount=norm.commission_amount,
                                tax_amount=norm.tax_amount,
                                currency_code=norm.currency or "NGN",
                                exchange_rate=norm.exchange_rate,
                                fx_spread=norm.fx_spread,

                                # 4. Time
                                transaction_timestamp=norm.timestamp or datetime.utcnow(),
                                transaction_date=norm.transaction_date or (norm.timestamp.date() if norm.timestamp else None),
                                value_date=norm.value_date,
                                posting_date=norm.posting_date,
                                settlement_date=norm.settlement_date,
                                maturity_date=norm.maturity_date,
                                reversal_date=norm.reversal_date,

                                # 5. Flow
                                debit_credit_indicator=norm.debit_credit_indicator or norm.flow_direction,
                                transaction_type=norm.transaction_type or final_source_type,
                                transaction_status=norm.transaction_status or norm.status or "SUCCESS",
                                settlement_status=norm.settlement_status,
                                economic_intent=norm.economic_intent,
                                reversal_flag=norm.reversal_flag,
                                partial_flag=norm.partial_flag,

                                # 6. Payments
                                payment_channel=norm.collection_channel,
                                payment_method=norm.payment_method_type, # mapped to payment_method_type in Raw
                                psp_name=norm.msp_name,
                                gateway_name=norm.payment_gateway or norm.gateway_name,
                                bank_code=norm.bank_code,
                                account_number=norm.account_number,
                                terminal_id=norm.pos_terminal_id,
                                device_id=norm.device_id,
                                ip_address=norm.ip_address,

                                # 7. Wallet
                                wallet_id=norm.wallet_id,
                                wallet_type=norm.wallet_type,
                                wallet_balance_before=norm.wallet_balance_before,
                                wallet_balance_after=norm.wallet_balance_after,
                                float_account_indicator=norm.float_account_indicator,

                                # 8. Lending
                                loan_id=norm.loan_id,
                                loan_type=norm.loan_type,
                                principal_amount=norm.principal_amount,
                                interest_rate=norm.interest_rate,
                                interest_amount=norm.interest_amount,
                                repayment_amount=norm.repayment_amount,
                                outstanding_balance=norm.outstanding_balance,
                                loan_status=norm.loan_status,

                                # 9. Wealth
                                investment_account_id=norm.investment_account_id,
                                investment_type=norm.investment_type,
                                instrument_code=norm.instrument_code,
                                units_quantity=norm.units_quantity,
                                unit_price=norm.unit_price,
                                market_value=norm.market_value,
                                yield_amount=norm.yield_amount,

                                # 10. Trading
                                trade_id=norm.trade_id,
                                asset_class=norm.asset_class,
                                symbol=norm.symbol,
                                order_type=norm.order_type,
                                order_quantity=norm.order_quantity,
                                executed_price=norm.executed_price,
                                executed_value=norm.executed_value,
                                trade_status=norm.trade_status,

                                # 11. Risk
                                risk_score=int((1.0 - (norm.quality_score or 0)) * 100), # Inverse of quality? Or specific risk score?
                                fraud_flag=False, # Default
                                aml_flag=norm.aml_flag,
                                kyc_level=norm.kyc_level,
                                compliance_status=norm.compliance_status,

                                # 12. Regulatory
                                regulator_code=norm.regulator_code,
                                reporting_category=norm.reporting_category,
                                reporting_period=norm.reporting_period,

                                # 13. Source
                                source_system_name=file_role.get("source_type") if file_role else "FILE_UPLOAD",
                                source_record_id=str(source_id),
                                api_event_id=norm.api_event_id,
                                data_hash=norm.data_hash,
                                ingestion_timestamp=datetime.utcnow(),
                                
                                # 14. Confidence
                                confidence_score=int((norm.quality_score or 0) * 100),
                                absence_classification=norm.absence_classification,
                                confidence_reason=norm.confidence_reason,
                                
                                raw_payload=norm.raw_payload
                            )
                            valid_items.append(txn)

                        elif target_sector == "BANK":
                            txn = BankTransaction(
                                id=str(uuid4()),
                                tenant_id=tenant_id,
                                
                                # 2. Identity
                                transaction_reference=norm.transaction_reference or norm.external_ref_id or f"TXN-{uuid4().hex[:8]}",
                                external_reference=norm.external_ref_id,
                                internal_transaction_id=norm.internal_transaction_id or source_id,
                                rrn=norm.rrn,
                                swift_mt_reference=norm.swift_mt_reference,
                                trace_id=str(uuid4()),
                                batch_id=dataset_id,
                                batch_reference=norm.batch_reference or dataset_id,

                                # 3. Monetary
                                transaction_amount=norm.amount_major,
                                debit_amount=norm.amount_major if norm.debit_credit_indicator and str(norm.debit_credit_indicator).upper().startswith(('D', 'DR')) else 0,
                                credit_amount=norm.amount_major if norm.debit_credit_indicator and str(norm.debit_credit_indicator).upper().startswith(('C', 'CR')) else 0,
                                fee_amount=norm.fee_amount,
                                vat_amount=norm.vat_amount,
                                stamp_duty_amount=norm.stamp_duty_amount,
                                interest_amount=norm.interest_amount,
                                currency_code=norm.currency or "NGN",
                                exchange_rate=norm.exchange_rate,
                                fx_spread=norm.fx_spread,

                                # 4. Time
                                transaction_timestamp=norm.timestamp or datetime.utcnow(),
                                transaction_date=norm.transaction_date or (norm.timestamp.date() if norm.timestamp else None),
                                value_date=norm.value_date,
                                posting_date=norm.posting_date,
                                settlement_date=norm.settlement_date,
                                maturity_date=norm.maturity_date,
                                reversal_date=norm.reversal_date,

                                # 5. Nature
                                debit_credit_indicator=norm.debit_credit_indicator or norm.flow_direction,
                                transaction_type=norm.transaction_type or final_source_type,
                                transaction_status=norm.transaction_status or norm.status or "SUCCESS",
                                settlement_status=norm.settlement_status,
                                reversal_flag=norm.reversal_flag,
                                reversal_reason=norm.reversal_reason,

                                # 6. Channels
                                channel=norm.collection_channel,
                                channel_reference=norm.channel_reference,
                                atm_terminal_id=norm.atm_terminal_id,
                                pos_terminal_id=norm.pos_terminal_id,
                                branch_code=norm.branch_code,

                                # 7. Accounts
                                source_account_number=norm.source_account_number,
                                destination_account_number=norm.destination_account_number,
                                account_type=norm.account_type,
                                account_balance_before=norm.account_balance_before or norm.wallet_balance_before, # Fallback mapping
                                account_balance_after=norm.account_balance_after or norm.wallet_balance_after,
                                account_status=norm.account_status,
                                nostro_account=norm.nostro_account,

                                # 8. Cards
                                card_pan_masked=norm.card_pan_masked,
                                card_type=norm.card_type or norm.wallet_type, # Overlap potential
                                card_network=norm.card_network,
                                authorization_code=norm.authorization_code,
                                chargeback_flag=norm.chargeback_flag,

                                # 9. Loans
                                loan_id=norm.loan_id,
                                loan_type=norm.loan_type,
                                principal_amount=norm.principal_amount,
                                interest_rate=norm.interest_rate,
                                outstanding_balance=norm.outstanding_balance,
                                loan_status=norm.loan_status,

                                # 10. Treasury
                                fx_transaction_type=norm.fx_transaction_type,
                                treasury_book=norm.treasury_book,
                                hedging_indicator=norm.hedging_indicator,

                                # 11. Trade
                                trade_reference=norm.trade_reference,
                                instrument_type=norm.instrument_type or norm.investment_type, # Overlap potential
                                issuing_bank=norm.issuing_bank,
                                beneficiary_name=norm.beneficiary_identifier,

                                # 12. Clearing
                                clearing_system=norm.clearing_system,
                                clearing_reference=norm.clearing_reference,
                                settlement_bank=norm.settlement_bank,

                                # 13. Reg
                                regulator=norm.regulator_code,
                                cash_reserve_impact=norm.cash_reserve_impact,
                                liquidity_ratio_impact=norm.liquidity_ratio_impact,
                                sanctions_screening_status=norm.sanctions_screening_status,

                                # 14. MFB
                                mfb_classification=norm.mfb_classification,
                                group_lending_indicator=norm.group_lending_indicator,
                                agent_banking_flag=norm.agent_banking_flag,
                                
                                # 15. Risk
                                transaction_risk_score=norm.risk_score,
                                fraud_flag=norm.fraud_flag,
                                aml_flag=norm.aml_flag,

                                # 16. Audit
                                source_system=file_role.get("source_type") if file_role else "FILE_UPLOAD",
                                source_record_id=str(source_id),
                                ingestion_timestamp=datetime.utcnow(),
                                data_hash=norm.data_hash,
                                
                                # 17. Confidence
                                confidence_score=int((norm.quality_score or 0) * 100),
                                absence_classification=norm.absence_classification,
                                confidence_reason=norm.confidence_reason,
                                
                                raw_payload=norm.raw_payload
                            )
                            valid_items.append(txn)

                        else:
                            # Route to Government Transaction (System/Ledger Data)
                            txn = GovernmentTransaction(
                            id=str(uuid4()),
                            tenant_id=tenant_id,
                            
                            # 2. Transaction Identity
                            transaction_reference=norm.external_ref_id or f"TXN-{uuid4().hex[:8]}",
                            external_reference=norm.external_ref_id,
                            internal_transaction_id=norm.internal_transaction_id or source_id,
                            rrr_number=norm.rrr_number,
                            trace_id=str(uuid4()),
                            batch_id=dataset_id,
                            batch_reference=norm.batch_reference or dataset_id,
                            settlement_reference=norm.settlement_ref,

                            # 3. Monetary Amounts
                            transaction_amount=norm.amount_major,
                            gross_amount=norm.gross_amount or norm.amount_major,
                            net_amount=norm.net_amount or norm.amount_major,
                            fee_amount=norm.fee_amount,
                            commission_amount=norm.commission_amount, # New
                            tax_amount=norm.tax_amount,
                            expected_amount=norm.expected_amount, # New
                            settled_amount=norm.settled_amount or norm.settlement_amount,
                            variance_amount=norm.variance_amount, # New
                            currency=norm.currency or "NGN",
                            
                            # 4. Dates
                            transaction_timestamp=norm.timestamp or datetime.utcnow(),
                            transaction_date=norm.transaction_date or (norm.timestamp.date() if norm.timestamp else None),
                            value_date=norm.value_date,
                            posting_date=norm.posting_date,
                            reversal_date=norm.reversal_date,
                            
                            # 5. Flow
                            debit_credit_indicator=norm.debit_credit_indicator or norm.flow_direction,
                            transaction_type=norm.transaction_type or final_source_type,
                            transaction_status=norm.status or "SUCCESS",
                            settlement_status=norm.settlement_status,
                            reversal_flag=norm.reversal_flag,
                            partial_flag=norm.partial_flag,
                            
                            # 6. Channel
                            collection_channel=norm.collection_channel or norm.raw_payload.get('collection_channel') or ingestion_mode,
                            payment_gateway=norm.payment_gateway or norm.gateway_name,
                            bank_code=norm.bank_code,
                            account_number=norm.account_number,
                            terminal_id=norm.pos_terminal_id,
                            agent_id=norm.agent_id,

                            # 7. Actors
                            payer_identifier=norm.payer_identifier or norm.sender_id,
                            collector_identifier=norm.collector_identifier,
                            merchant_identifier=norm.merchant_identifier or norm.merchant_id,
                            beneficiary_identifier=norm.beneficiary_identifier or norm.receiver_id or norm.mda_id,
                            organization_unit=norm.organization_unit or norm.mda_name,
                            location_code=norm.location_code or norm.location_segment,
                            
                            # 8. Revenue Classification (Gov Specific)
                            revenue_code=norm.revenue_code or norm.revenue_head,
                            revenue_name=norm.revenue_name or norm.revenue_head_name,
                            revenue_head=norm.revenue_head,
                            revenue_stream=norm.revenue_stream or norm.transaction_purpose,
                            revenue_category=norm.revenue_category,
                            legal_basis_code=norm.legal_basis_code,
                            
                            # 9. Ownership
                            revenue_owner_entity=norm.revenue_owner_entity or norm.mda_name,
                            collecting_entity=norm.collecting_entity or norm.gateway_name or "System",
                            beneficiary_entity=norm.beneficiary_entity,
                            revenue_account_type=norm.revenue_account_type,
                            fiscal_jurisdiction=norm.fiscal_jurisdiction,
                            
                            # 10. Revenue Recognition
                            revenue_recognition_status=norm.revenue_recognition_status,
                            revenue_recognition_date=norm.revenue_recognition_date,
                            recognition_trigger=norm.recognition_trigger,
                            recognition_method=norm.recognition_method,
                            
                            # 11. Revenue Splitting (Deep Gov)
                            revenue_gross_amount=norm.revenue_gross_amount,
                            revenue_net_amount=norm.revenue_net_amount,
                            revenue_retained_amount=norm.revenue_retained_amount,
                            revenue_shared_amount=norm.revenue_shared_amount,
                            revenue_leakage_amount=norm.revenue_leakage_amount,
                            revenue_split_rule_id=norm.revenue_split_rule_id,
                            revenue_split_ratio=norm.revenue_split_ratio,
                            revenue_split_amount=norm.revenue_split_amount,
                            revenue_split_beneficiary=norm.revenue_split_beneficiary,
                            revenue_split_status=norm.revenue_split_status,

                            # 12. Fiscal / Segments (Deep Gov)
                            fiscal_year=int(norm.fiscal_year) if norm.fiscal_year and str(norm.fiscal_year).isdigit() else None,
                            fiscal_period=norm.fiscal_period,
                            budget_code=norm.budget_code,
                            appropriation_code=norm.appropriation_code,
                            
                            economic_segment=norm.economic_segment,
                            admin_segment=norm.admin_segment,
                            programme_segment=norm.programme_segment,
                            location_segment=norm.location_segment,
                            
                            # 13. Settlement Assurance
                            settlement_account_type=norm.settlement_account_type,
                            settlement_channel=norm.settlement_channel,
                            is_confirmed_in_gifmis=norm.is_confirmed_in_gifmis,
                            leakage_alert=norm.leakage_alert,
                            settlement_confidence_score=norm.settlement_confidence_score,

                            # 15. Audit
                            source_system_name=file_role.get("source_type") if file_role else "FILE_UPLOAD",
                            file_row_number=0, # TODO: Pass from parser
                            ingestion_timestamp=datetime.utcnow(),
                            
                            # 16. Confidence
                            confidence_score=int((norm.quality_score or 0) * 100),
                            
                            raw_payload=norm.raw_payload
                        )
                        valid_items.append(txn)

                        # INTRA-SOURCE RECONCILIATION:
                        # If record has a settlement amount/ref, create a paired BankStatement
                        # to confirm the funds movement side of the same source.
                        if norm.settlement_amount is not None or norm.settlement_ref:
                            settlement_stmt = BankStatement(
                                statement_id=str(uuid4()),
                                tenant_id=tenant_id,
                                bank_name="Internal Settlement Channel", 
                                account_number=norm.account_number or "N/A", 
                                amount=norm.settlement_amount if norm.settlement_amount is not None else norm.amount_major,
                                value_date=norm.timestamp or datetime.utcnow(),
                                description=f"Settlement: {norm.description}",
                                bank_ref=norm.settlement_ref or norm.external_ref_id,
                                dataset_id=dataset_id,
                                role_category="SETTLEMENT_CONFIRMATION",
                                is_matched=False,
                                created_at=datetime.utcnow()
                            )
                            valid_items.append(settlement_stmt)
                else:
                    # Normalization failed
                    quarantined_items.append(QuarantinedRecord(
                        tenant_id=tenant_id,
                        source_id=source_id,
                        filename=filename,
                        raw_payload=record,
                        failure_reason=f"Normalization Failed: {fail_reason or 'Missing critical fields'}",
                        status="OPEN"
                    ))
            except Exception as e:
                quarantined_items.append(QuarantinedRecord(
                    tenant_id=tenant_id,
                    source_id=source_id,
                    filename=filename,
                    raw_payload=record,
                    failure_reason=f"Processing Exception: {str(e)}",
                    status="OPEN"
                ))

        # Persist to DB
        # Persist to DB
        if valid_items:
            db.add_all(valid_items)
        if quarantined_items:
            db.add_all(quarantined_items)
            
        await db.flush() # Ensure ids are generated

        # Security: Audit Log (Immutable Trail)
        from app.core.dependencies import log_audit_action
        audit_status = "PARTIAL_SUCCESS" if quarantined_items else "SUCCESS"
        if not valid_items and not quarantined_items: audit_status = "SKIPPED"
        if not valid_items and quarantined_items: audit_status = "FAILED"

        db.add_all([
            # We can't import AuditLog here easily due to circulars, relying on helper
            # But helper is async and expects db... we can manual insert or use helper if imported
            # Let's use the helper pattern if possible, or just raw insert if simpler.
            # Using the helper from dependencies might be circular.
            # Let's look at dependencies.py again. It imports models.
            # safe to import log_audit_action inside function?
            # actually log_audit_action is in dependencies.py which imports models.
            # services.py imports models.
            # Circular risk: dependencies -> models -> ...
            # services -> dependencies? 
        ])
        
        try:
            # Manual Audit Log construction to avoid circular dep hell with dependencies.py
            from app.core.models import AuditLog
            audit_entry = AuditLog(
                log_id=str(uuid4()),
                tenant_id=tenant_id,
                user_id="SYSTEM" if ingestion_mode == "API_CONNECTIVITY" else "USER_UPLOAD", # Context specific? 
                action=f"INGESTION_{ingestion_mode}",
                details={
                    "source_id": source_id,
                    "dataset_id": dataset_id,
                    "valid_count": len(valid_items),
                    "quarantined_count": len(quarantined_items),
                    "filename": filename
                },
                created_at=datetime.utcnow()
            )
            db.add(audit_entry)
        except Exception as e:
            print(f"🚨 [Security] Failed to write Audit Log: {e}")



        # 4. Trigger AI Command Center (The Brain)
        # Only trigger StreamProcessor for Canonical Transactions (Ledger side)
        core_txns = [item for item in valid_items if isinstance(item, (CanonicalTransaction, GovernmentTransaction, FintechTransaction, BankTransaction))]
        
        if core_txns and source_type != "BANK_STATEMENT":
             try:
                from domains.ingestion_api.services import StreamProcessor
                processor = StreamProcessor()
                await processor.process_stream(core_txns, tenant_id=tenant_id, pipeline_config=pipeline_config)
             except Exception as e:
                print(f"🚨 [Ingestion] Brain Trigger Failed: {e}")

        return {
            "valid": len(valid_items),
            "quarantined": len(quarantined_items)
        }
class FileUploadIngestionService(IngestionService):
    """
    ENGINE A: File Ingestion (Batch).
    Handles reading from disk and per-file Source Type classification.
    """
    @classmethod
    async def ingest_dataset(
        cls, 
        db: AsyncSession, 
        tenant_id: str, 
        dataset_id: str, 
        file_manifest: Optional[List[Dict[str, Any]]] = None,
        chunk_size: int = 2000,
        pipeline_config: Optional[Dict] = None
    ):
        """
        Processes files in a dataset using a chunked streaming approach.
        Significantly faster and more memory-efficient for large files.
        """
        from domains.ingestion_file.parser import FileParser
        from domains.ingestion_file.models import Dataset
        from sqlalchemy import select
        import os

        # 1. Resolve manifest if not provided
        if file_manifest is None:
            result = await db.execute(
                select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == tenant_id)
            )
            dataset = result.scalars().first()
            if not dataset or not dataset.file_manifest:
                print(f"⚠️ [Ingestion] No manifest found for dataset {dataset_id}")
                return {"status": "error", "message": "No manifest found"}
            file_manifest = dataset.file_manifest

        metrics = {"total_valid": 0, "total_quarantined": 0, "files_processed": 0}

        # Fetch Tenant Sector Configuration
        from domains.governance.models import TenantConfig
        tenant_config = await db.scalar(select(TenantConfig).where(TenantConfig.tenant_id == tenant_id))
        sector = tenant_config.sector if tenant_config else "GOVERNMENT"
        print(f"DEBUG: [Ingestion] Resolved Sector for Tenant {tenant_id}: {sector}")

        if not pipeline_config:
            pipeline_config = {}
        pipeline_config["sector"] = sector
        
        for file_info in file_manifest:
            filename = file_info.get("name")
            file_path = file_info.get("path")
            
            print(f"DEBUG: [Ingest Service] Checking file {filename} at path: {file_path}")
            if not file_path or not os.path.exists(file_path):
                print(f"⚠️ [Ingest Service] File NOT FOUND or path empty: {filename} at {file_path}")
                continue

            print(f"DEBUG: [Ingestion] Starting chunked processing for: {filename} (Path: {file_path})")
            current_chunk = []
            
            try:
                # 2. Extract Metadata for Yielding
                sheet_name = file_info.get("sheet_name")
                skip_rows = file_info.get("skip_rows", 0)
                cleaning_rules = file_info.get("cleaning_rules", {})

                # Use the yield_records generator with sheet/skip support
                for record in FileParser.yield_records(file_path, sheet_name=sheet_name, skip_rows=skip_rows):
                    current_chunk.append(record)
                    
                    if len(current_chunk) >= chunk_size:
                        # Process Chunk
                        result = await cls.process_records(
                            db=db,
                            tenant_id=tenant_id,
                            dataset_id=dataset_id,
                            records=current_chunk,
                            filename=filename,
                            source_type=file_info.get("source_type"),
                            mapping=file_info.get("column_mapping"),
                            transformations=cleaning_rules, # Pass the rules!
                            ingestion_mode="UPLOAD",
                            file_role=file_info,
                            pipeline_config=pipeline_config
                        )
                        
                        # Commit progress frequently
                        await db.commit()
                        
                        metrics["total_valid"] += result["valid"]
                        metrics["total_quarantined"] += result["quarantined"]
                        
                        print(f"INFO: [Ingestion] Progress: {metrics['total_valid']} records processed for {filename}")
                        current_chunk = []

                # Final partial chunk
                if current_chunk:
                    result = await cls.process_records(
                        db=db,
                        tenant_id=tenant_id,
                        dataset_id=dataset_id,
                        records=current_chunk,
                        filename=filename,
                        source_type=file_info.get("source_type"),
                        mapping=file_info.get("column_mapping"),
                        transformations=cleaning_rules, # Pass the rules!
                        ingestion_mode="UPLOAD",
                        file_role=file_info,
                        pipeline_config=pipeline_config
                    )
                    await db.commit()
                    metrics["total_valid"] += result["valid"]
                    metrics["total_quarantined"] += result["quarantined"]

                metrics["files_processed"] += 1
                print(f"INFO: [Ingestion] Completed file: {filename}")

            except Exception as e:
                print(f"ERROR: Fatal error during chunked ingestion of {filename}: {e}")
                import traceback
                traceback.print_exc()
                continue
            
        return metrics

class ApiConnectivityIngestionService(IngestionService):
    """
    ENGINE B: API Connectivity (Stream/Push).
    Handles real-time gateway ingestion from external connectors.
    """
    @classmethod
    async def ingest_stream(cls, db: AsyncSession, tenant_id: str, source_id: str, payload: List[Dict[str, Any]], mapping: dict, transformations: dict, pipeline_config: Optional[Dict] = None):
        """
        Strictly for API-driven ingestion.
        """
        return await cls.process_records(
            db=db,
            tenant_id=tenant_id,
            records=payload,
            source_id=source_id,
            mapping=mapping,
            transformations=transformations,
            ingestion_mode="API_CONNECTIVITY",
            pipeline_config=pipeline_config
        )

class DatasetService:
    """
    Manages the Lifecycle of Datasets and Files.
    (CRUD, File Uploads, Previews)
    """
    
    @staticmethod
    async def create_dataset_entity(
        db: AsyncSession,
        user: Any, # UserAccount
        payload: dict
    ) -> Dataset:
        ds_type = payload.get("type", "SINGLE")
        ds_name = payload.get("name") or "Unnamed"
        
        new_dataset = Dataset(
            dataset_id=payload.get("id") or f"DS-{int(datetime.utcnow().timestamp())}",
            tenant_id=user.tenant_id,
            user_id=user.user_id,
            name=ds_name,
            tag_id=payload.get("tag_id"),
            type=ds_type,
            source_type=payload.get("source_type"),
            status=payload.get("status", "Processed"),
            file_manifest=payload.get("files", []),
            created_at=datetime.utcnow()
        )
        
        db.add(new_dataset)
        await db.commit()
        await db.refresh(new_dataset)
        return new_dataset

    @staticmethod
    async def handle_file_upload(
        db: AsyncSession,
        user: Any,
        dataset_id: str,
        file: Any, # UploadFile
        metadata: dict # role, type, sheet settings
    ) -> List[dict]:
        """
        Saves file to disk, parses (handles Multi-Sheet Excel), generates manifest entries.
        """
        import os
        import shutil
        import pandas as pd
        from uuid import uuid4

        # 1. Verify Dataset
        result = await db.execute(
            select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
        )
        dataset = result.scalars().first()
        if not dataset:
            raise ValueError("Dataset not found")

        try:
            # 2. Save File
            upload_dir = f"uploads/{user.tenant_id}/{dataset_id}"
            os.makedirs(upload_dir, exist_ok=True)
            file_path = os.path.join(upload_dir, file.filename)
            
            with open(file_path, "wb") as buffer:
                shutil.copyfileobj(file.file, buffer)
                # Flush and sync for Windows consistency
                buffer.flush()
                # os.fsync(buffer.fileno()) # Optional: ensure disk write
                
            # Security: Magic Number Validation
            from app.core.security.file_validator import FileValidator
            ext_hint = os.path.splitext(file.filename)[1].lower().replace('.', '')
            
            with open(file_path, "rb") as f:
                is_valid = FileValidator.validate_content_type(f, ext_hint)
                
            if not is_valid:
                if os.path.exists(file_path): os.remove(file_path)
                raise ValueError(f"Security Policy Violation: File content does not match extension '.{ext_hint}'")

        except Exception as e:
            if "used by another process" in str(e).lower():
                 raise RuntimeError(f"File Access Conflict: System is still processing a previous attempt. Please wait 5 seconds and try again. ({str(e)})")
            if os.path.exists(file_path): 
                 try: os.remove(file_path)
                 except: pass # Don't mask original error
            raise RuntimeError(f"Failed to process file: {str(e)}")

        # 3. Process File (Lightweight Metadata Extraction)
        new_manifest_entries = []
        
        try:
            ext = os.path.splitext(file.filename)[1].lower()
            
            # Metadata Extraction Settings
            sheet_name = metadata.get("sheet_name")
            
            if ext in ['.xlsx', '.xls']:
                # Use context manager to ensure Excel handle is closed
                with pd.ExcelFile(file_path) as xls:
                    target_sheets = [sheet_name] if sheet_name else xls.sheet_names
                    
                    for s_name in target_sheets:
                        file_id = str(uuid4())
                        
                        # Extract Metadata (Quick Read)
                        try:
                            temp_df = xls.parse(s_name, nrows=5)
                            # Estimate count for preview instead of full read for huge files
                            r_count = "Calculating..." 
                            cols = list(temp_df.columns)
                        except:
                            r_count = 0
                            cols = []

                        # Create entry
                        meta = {
                            "id": file_id,
                            "name": f"{file.filename} [{s_name}]",
                            "path": file_path,
                            "size": os.path.getsize(file_path),
                            "role_category": metadata.get("role_category"),
                            "role_type": metadata.get("role_type"),
                            "role_subtype": metadata.get("role_subtype"),
                            "sheet_name": s_name,
                            "skip_rows": metadata.get("skip_rows", 0),
                            "source_type": metadata.get("source_type") or "transaction",
                            "uploaded_at": datetime.utcnow().isoformat(),
                            "row_count": r_count,
                            "column_count": len(cols),
                            "columns": cols
                        }
                        new_manifest_entries.append(meta)
            else:
                # CSV/Other - Single Entry
                file_id = str(uuid4())
                
                # Extract Metadata safely
                try:
                    # Use specialized handler for CSV to ensure faster handle release
                    # For large files, we only read top rows
                    with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
                        temp_df = pd.read_csv(f, nrows=5)
                        
                        file_size = os.path.getsize(file_path)
                        # Speed optimization: Avoid full scan for files > 50MB
                        if file_size > 50 * 1024 * 1024:
                             r_count = "Large File (Pending Scan)"
                        else:
                             f.seek(0)
                             r_count = sum(1 for _ in f) - 1
                    
                    cols = list(temp_df.columns)
                except Exception as csv_err:
                    print(f"CSV Metadata Error: {csv_err}")
                    r_count = 0
                    cols = []

                meta = {
                    "id": file_id,
                    "name": file.filename,
                    "path": file_path,
                    "size": os.path.getsize(file_path),
                    "role_category": metadata.get("role_category"),
                    "role_type": metadata.get("role_type"),
                    "role_subtype": metadata.get("role_subtype"),
                    "sheet_name": None,
                    "skip_rows": metadata.get("skip_rows", 0),
                    "source_type": metadata.get("source_type") or "transaction",
                    "uploaded_at": datetime.utcnow().isoformat(),
                    "row_count": r_count,
                    "column_count": len(cols),
                    "columns": cols
                }
                new_manifest_entries.append(meta)

        except Exception as meta_error:
            # Fallback for failed read
            new_manifest_entries.append({
                "id": str(uuid4()),
                "name": file.filename,
                "path": file_path,
                "size": os.path.getsize(file_path),
                "uploaded_at": datetime.utcnow().isoformat(),
                "error": str(meta_error)
            })

        # 5. Update Manifest & Status
        current_manifest = list(dataset.file_manifest) if dataset.file_manifest else []
        current_manifest.extend(new_manifest_entries)
        
        dataset.file_manifest = current_manifest
        dataset.status = "Uploaded" # Ready for mapping/cleaning
        
        await db.commit()
        
        return new_manifest_entries

    @staticmethod
    async def get_file_preview(
        db: AsyncSession,
        user: Any,
        file_id: str,
        dataset_id: Optional[str] = None,
        query: str = "",
        limit: int = 50,
        offset: int = 0
    ) -> Dict[str, Any]:
        """
        Locates a file by ID and reads a slice of it using pandas.
        """
        from sqlalchemy import select
        import pandas as pd
        import os

        # 1. Find the file
        target_file = None
        
        if dataset_id:
            # DIRECT LOOKUP (Fast)
            result = await db.execute(
                select(Dataset).where(Dataset.dataset_id == dataset_id, Dataset.tenant_id == user.tenant_id)
            )
            ds = result.scalars().first()
            if ds and ds.file_manifest:
                for f in ds.file_manifest:
                    if f.get("id") == file_id:
                        target_file = f
                        break
        else:
            # SCAN ALL (Slow Fallback)
            result = await db.execute(
                select(Dataset).where(Dataset.tenant_id == user.tenant_id)
            )
            datasets = result.scalars().all()
            for ds in datasets:
                if not ds.file_manifest: continue
                for f in ds.file_manifest:
                    if f.get("id") == file_id:
                        target_file = f
                        break
                if target_file: break
            
        if not target_file:
            print(f"DEBUG PREVIEW: File ID {file_id} not found in any manifest")
            return None

        # 2. Read content
        try:
            file_path = target_file["path"]
            sheet_name = target_file.get("sheet_name")
            
            ext = os.path.splitext(file_path)[1].lower()
            
            if ext in ['.xlsx', '.xls']:
                with pd.ExcelFile(file_path) as xls:
                    df = pd.read_excel(xls, sheet_name=sheet_name if sheet_name else 0)
            else:
                with open(file_path, 'r', encoding='utf-8', errors='replace') as f:
                    df = pd.read_csv(f)
                
            # Pagination
            total_rows = len(df)
            df_slice = df.iloc[offset : offset + limit]
            records = df_slice.fillna("").to_dict(orient="records")
            
            return {
                "records": records,
                "total": total_rows,
                "page": (offset // limit) + 1,
                "pages": (total_rows // limit) + (1 if total_rows % limit > 0 else 0)
            }
            
        except Exception as e:
            raise RuntimeError(f"Failed to read file content: {str(e)}")
