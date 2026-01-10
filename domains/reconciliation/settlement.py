from app.core.models import CanonicalTransaction, ReconciliationRule
from uuid import uuid4
from datetime import datetime

class SettlementEngine:
    """
    The Single Source of Truth for Revenue Splits & Economic Logic.
    Adapts to Sector/Scenario Rules automatically.
    """
    
    @staticmethod
    async def verify_batch_aggregate(db, batch_id: str, expected_total: float, expected_count: int):
        """
        [AGGREGATE-FIRST MANIFESTO]
        Optimized O(1) Verification.
        Checks total volume and value of a batch against the bank statement/file header.
        
        Returns:
            - is_matched (bool): True if aggregates verify perfectly.
            - variance (float): The specific amount variance.
            - db_total (float): The actual sum in the database.
            - db_count (int): The actual count in the database.
        """
        from sqlalchemy import select, func
        from app.core.models import CanonicalTransaction
        
        # O(1) Aggregate Query
        query = select(
            func.sum(CanonicalTransaction.amount),
            func.count(CanonicalTransaction.transaction_id)
        ).where(CanonicalTransaction.batch_id == batch_id)
        
        result = await db.execute(query)
        db_total, db_count = result.fetchone()
        
        db_total = float(db_total or 0.0)
        db_count = int(db_count or 0)
        
        # Financial Precision Check (2 decimal places)
        variance = round(abs(db_total - expected_total), 2)
        count_match = (db_count == expected_count)
        
        is_matched = (variance == 0.0) and count_match
        
        return {
            "is_matched": is_matched,
            "variance": variance,
            "db_total": db_total,
            "db_count": db_count
        }

    @staticmethod
    async def calculate_splits(db, amount: float, scenario: str, rules_version: str = "v1"):
        """
        Routes the transaction dict to the correct logic block.
        Now supports DYNAMIC RULES from the Database.
        Returns: (fee, splits_list)
        """
        from domains.reconciliation.models import SettlementRuleSet
        from sqlalchemy import select
        from sqlalchemy.orm import selectinload

        # 1. Try Dynamic Lookup
        if db:
            try:
                stmt = select(SettlementRuleSet).where(
                    SettlementRuleSet.scenario_code == scenario,
                    SettlementRuleSet.is_active == True
                ).options(selectinload(SettlementRuleSet.splits))
                result = await db.execute(stmt)
                rule_set = result.scalars().first()
                
                if rule_set:
                    return SettlementEngine._apply_dynamic_rules(amount, rule_set)
            except Exception as e:
                print(f"Dynamic Rule Fetch Failed: {e}")
                # Fallthrough to hardcoded

        # 2. Fallback to Hardcoded Logic (Legacy Support)
        if scenario == "GOV_SMARTAIRS":
            return SettlementEngine._gov_smartairs_logic(amount)
        elif scenario == "PPP_TOLL_SYSTEM":
            return SettlementEngine._ppp_toll_logic(amount)
        elif scenario == "GOV_IDENTITY_VERIFY":
            return SettlementEngine._identity_verify_logic(amount)
        elif scenario == "CROSS_BORDER_FX":
            return SettlementEngine._fx_logic(amount)
        elif scenario == "MARKETPLACE_GIG":
            return SettlementEngine._marketplace_logic(amount)
        elif scenario == "MFB_DAILY":
            return SettlementEngine._mfb_logic(amount)
        elif scenario == "CAPITAL_INVEST":
            return SettlementEngine._capital_logic(amount)
        elif scenario == "FINTECH_AGGREGATOR":
            return SettlementEngine._fintech_logic(amount)
        elif scenario == "FEDERAL_TSA_SETTLEMENT":
            return SettlementEngine._federal_tsa_logic(amount)
        elif scenario == "INTERBANK_CLEARING":
            return SettlementEngine._interbank_clearing_logic(amount)
        else:
            return SettlementEngine._default_logic(amount)

    @staticmethod
    def _federal_tsa_logic(amount):
        """
        [FEDERAL SCALE] - The Treasury Single Account (TSA) Model.
        Reconciles Commercial Bank Sweeps vs CBN Credits.
        """
        # Usually 100% is swept, but we account for Statutory Charges (0.1% for NIBSS/Switching)
        switching_fee = round(amount * 0.001, 2) # 0.1% NIBSS/Remita Fee cap
        net_to_cbn = amount - switching_fee
        
        splits = [
            {"target": "CBN_TSA_MAIN_CONSOLIDATED", "amount": net_to_cbn, "type": "FED_REMITTANCE", "bank": "CBN"},
            {"target": "NIBSS_SETTLEMENT_FEE", "amount": switching_fee, "type": "INTERBANK_FEE", "bank": "COMMERCIAL"}
        ]
        return switching_fee, splits

    @staticmethod
    def _interbank_clearing_logic(amount):
        """
        [NIBSS / RTGS SCALE] - High-value interbank clearing.
        Handles NIP (Instant Payment) vs NEFT (Deferred) vs RTGS (Settlement).
        """
        # Complex fee structure: Interchange (0.5%), Switch Fee (Fixed), Settlement Cost (Fixed)
        interchange = round(amount * 0.005, 2)
        settlement_charge = 50.0 # Fixed RTGS/NIBSS session cost
        net_liquid = amount - interchange - settlement_charge
        
        splits = [
            {"target": "BENEFICIARY_BANK_NOSTRO", "amount": net_liquid, "type": "LIQUIDITY_SETTLEMENT"},
            {"target": "ISSUER_INTERCHANGE_REVENUE", "amount": interchange, "type": "INTERCHANGE"},
            {"target": "NIBSS_CLEARING_HOUSE_FEES", "amount": settlement_charge, "type": "CLEARING_COST"}
        ]
        return (interchange + settlement_charge), splits

    @staticmethod
    def _apply_dynamic_rules(amount: float, rule_set):
        """
        Executes the logic defined in the DB models.
        """
        splits = []
        fee_total = 0.0
        
        # Sort by priority
        sorted_splits = sorted(rule_set.splits, key=lambda s: s.priority)
        
        # Calculate Splits
        for rule in sorted_splits:
            split_amount = 0.0
            if rule.split_type == "PERCENTAGE":
                split_amount = round(amount * rule.value, 2)
            elif rule.split_type == "FIXED_AMOUNT":
                split_amount = rule.value
            
            # Add to list
            splits.append({
                "target": rule.target_account,
                "amount": split_amount,
                "type": rule.category,
                "ratio": rule.value if rule.split_type == "PERCENTAGE" else 0
            })
            
            # Track Platform Fees separate from Revenue Share? 
            # For now, simplest math:
            if rule.category == "FEE":
                fee_total += split_amount

        return fee_total, splits

    @staticmethod
    def _gov_smartairs_logic(amount):
        # 5% Platform, 95% Net -> 70% State, 20% LGA, 10% Agency
        fee = round(amount * 0.05, 2)
        net = amount - fee
        state = round(net * 0.70, 2)
        lga = round(net * 0.20, 2)
        agency = round(net * 0.10, 2)
        
        # Rounding Adjustment
        diff = net - (state + lga + agency)
        if diff != 0: agency += diff
            
        splits = [
            {"target": "ABIA_STATE_TREASURY", "amount": state, "ratio": 0.70, "type": "STATUTORY"},
            {"target": "LGA_CONSOLIDATED", "amount": lga, "ratio": 0.20, "type": "STATUTORY"},
            {"target": "REVENUE_AGENCY_OPS", "amount": agency, "ratio": 0.10, "type": "AGENCY_FEE"}
        ]
        return fee, splits

    @staticmethod
    def _ppp_toll_logic(amount):
        # VAT 7.5%, Levy 2.5%, Concession 12%, Govt 70%, Reserve Balance
        vat = round(amount * 0.075, 2)
        levy = round(amount * 0.025, 2)
        net = amount - vat - levy
        
        concession = round(net * 0.12, 2)
        govt = round(net * 0.70, 2)
        escrow = round(net - concession - govt, 2)
        
        splits = [
            {"target": "FIRS_VAT_ACC", "amount": vat, "type": "STATUTORY_DEDUCTION"},
            {"target": "STATE_MAINTENANCE_LEVY", "amount": levy, "type": "STATUTORY_DEDUCTION"},
            {"target": "STATE_CONSOLIDATED_REV", "amount": govt, "type": "GOVT_REMITTANCE"},
            {"target": "INFRA_ESCROW_RESERVE", "amount": escrow, "type": "ASSET_PROTECTION"}
        ]
        return concession, splits

    @staticmethod
    def _identity_verify_logic(amount):
        # 40% Platform, 35% NIMC, 15% Infra, 10% Tax
        platform = round(amount * 0.40, 2)
        nimc = round(amount * 0.35, 2)
        infra = round(amount * 0.15, 2)
        tax = round(amount * 0.10, 2)
        
        # Adjust Platform for rounding
        diff = amount - (platform + nimc + infra + tax)
        platform += diff
        
        splits = [
            {"target": "NIMC_REMITTANCE_ACC", "amount": nimc, "type": "DATA_AUTHORITY_SHARE"},
            {"target": "INFRA_PROVIDER_SETTLEMENT", "amount": infra, "type": "INFRA_COST"},
            {"target": "FIRS_VAT", "amount": tax, "type": "STATUTORY_TAX"}
        ]
        return platform, splits
        
    @staticmethod
    def _fx_logic(amount):
        # Logic described in scenarios
        fx_rate = 1500.0; spread = 20.0
        corresp = round(amount * 0.005, 2)
        plat = round(amount * 0.01, 2)
        net_usd = amount - corresp - plat
        payout_ngn = round(net_usd * (fx_rate - spread), 2)
        spread_usd = round(net_usd * (spread / fx_rate), 2)
        
        profit = plat + spread_usd
        splits = [
             {"target": "CORRESPONDENT_BANK_FEES", "amount": corresp, "type": "COST_OF_SALES"},
             {"target": "DESTINATION_PAYOUT", "amount": payout_ngn, "type": "FX_SETTLEMENT_OUT", "currency": "NGN"},
             {"target": "TREASURY_FX_SPREAD", "amount": spread_usd, "type": "SPREAD_INCOME"}
        ]
        return profit, splits
        
    @staticmethod
    def _marketplace_logic(amount):
        # 20% Comm, 5% Promo (Contra)
        comm = round(amount * 0.20, 2)
        promo = round(amount * 0.05, 2)
        vat = round(comm * 0.075, 2)
        prov_payout = amount - comm # Promo absorbed by platform
        
        profit = comm - promo
        splits = [
            {"target": "PROVIDER_WALLET", "amount": prov_payout, "type": "SETTLEMENT"},
            {"target": "MARKETING_PROMO_FUND", "amount": promo, "type": "CONTRA_REVENUE"},
            {"target": "FIRS_VAT_ON_FEE", "amount": vat, "type": "TAX_LIABILITY"}
        ]
        return profit, splits
        
    @staticmethod
    def _mfb_logic(amount):
        # 40% Savings, 50% Loan (80/20), 1% Agent
        savings = round(amount * 0.40, 2)
        loan_tot = round(amount * 0.50, 2)
        loan_prin = round(loan_tot * 0.80, 2)
        loan_int = round(loan_tot * 0.20, 2)
        agent = round(amount * 0.01, 2)
        wallet = amount - savings - loan_tot - agent
        
        splits = [
             {"target": "MEMBER_SAVINGS_LIABILITY", "amount": savings, "type": "DEPOSIT_LIABILITY"},
             {"target": "LOAN_PRINCIPAL_GL", "amount": loan_prin, "type": "ASSET_REDUCTION"},
             {"target": "LOAN_INTEREST_REVENUE", "amount": loan_int, "type": "REVENUE"},
             {"target": "AGENT_COMMISSION_PAYABLE", "amount": agent, "type": "EXPENSE_PAYABLE"},
             {"target": "MEMBER_WALLET_BALANCE", "amount": wallet, "type": "WALLET_CREDIT"}
        ]
        return loan_int, splits

    @staticmethod
    def _capital_logic(amount):
        mgmt = round(amount * 0.02, 2)
        reserve = round(amount * 0.10, 2)
        asset = amount - mgmt - reserve
        splits = [
             {"target": "CLIENT_CASH_RESERVE", "amount": reserve, "type": "CUSTODY_ASSET"},
             {"target": "POOLED_ASSET_ALLOCATION", "amount": asset, "type": "INVESTMENT_BOOKING"}
        ]
        return mgmt, splits

    @staticmethod
    def _fintech_logic(amount):
        interchange = min(2000, round(amount * 0.015, 2))
        switch = 20.0; comm = 100.0; vat = round(comm * 0.075, 2)
        deduct = interchange + switch + comm + vat
        merch = amount - deduct
        splits = [
            {"target": "MERCHANT_SETTLEMENT", "amount": merch, "type": "SETTLEMENT"},
            {"target": "NIBSS_SWITCH", "amount": switch, "type": "COST"},
            {"target": "ISSUER_INTERCHANGE", "amount": interchange, "type": "COST"},
            {"target": "FIRS_VAT", "amount": vat, "type": "TAX"}
        ]
        return comm, splits

    @staticmethod
    async def execute_expansion_phase(db, tenant_id: str, rule_set):
        """
        Pre-Reconciliation Expansion Phase.
        Takes transactions matching ONE_TO_MANY rules and creates virtual child records.
        Now dynamically supports Government, Fintech, and Bank sectors.
        """
        from sqlalchemy import select, update
        from domains.governance.models import TenantConfig
        from domains.ingestion_api.models import GovernmentTransaction, FintechTransaction, BankTransaction, CanonicalTransaction
        
        if not rule_set or not rule_set.rules:
            return 0
            
        # 1. Detect Sector to use the correct Table
        stmt_sector = select(TenantConfig.sector).where(TenantConfig.tenant_id == tenant_id)
        res_sector = await db.execute(stmt_sector)
        sector = res_sector.scalar() or "GOVERNMENT"
        
        if sector == "GOVERNMENT":
            TargetModel = GovernmentTransaction
            amount_attr = "transaction_amount"
        elif sector == "FINTECH":
            TargetModel = FintechTransaction
            amount_attr = "transaction_amount"
        elif sector == "BANK":
            TargetModel = BankTransaction
            amount_attr = "transaction_amount"
        else:
            TargetModel = CanonicalTransaction
            amount_attr = "amount_major"

        expansion_count = 0
        one_to_many_rules = [r for r in rule_set.rules if r.rule_type == 'ONE_TO_MANY']
        
        for rule in one_to_many_rules:
            logic = rule.logic_expression or {}
            splits = logic.get('splits', [])
            if not splits:
                continue
                
            # Filter Builder (Simplified)
            # Find transactions that match the conditions in logic.conditions
            conditions = logic.get('conditions', [])
            
            # Find candidate parent transactions
            stmt = select(TargetModel).where(
                TargetModel.tenant_id == tenant_id,
                TargetModel.is_derived == False,
                # Use sector-specific success status field if needed, but 'transaction_status' is common now
                # In models.py: Gov uses transaction_status, Fintech uses transaction_status, Bank uses transaction_status
                # Canonical uses 'status'
            )
            
            # Handle Status Field variance
            if sector == "CANONICAL": # if it fell through
                stmt = stmt.where(CanonicalTransaction.status == 'SUCCESS')
            else:
                stmt = stmt.where(TargetModel.transaction_status == 'SUCCESS')

            # Apply conditions from JSON logic
            for cond in conditions:
                field = cond.get('field')
                op = cond.get('operator')
                val = cond.get('value_target')
                
                # Dynamic Attribute lookup
                model_attr = getattr(TargetModel, field, None)
                if model_attr:
                    if op == 'EQUALS': stmt = stmt.where(model_attr == val)
                    elif op == 'GT': stmt = stmt.where(model_attr > val)
                    elif op == 'LT': stmt = stmt.where(model_attr < val)
                # Specialized amount handling
                elif field == 'amount':
                    if op == 'EQUALS': stmt = stmt.where(getattr(TargetModel, amount_attr) == float(val))
            
            result = await db.execute(stmt)
            parents = result.scalars().all()
            
            for parent in parents:
                # Mark Parent as Expanded
                if sector == "CANONICAL":
                    parent.status = 'EXPANDED'
                else:
                    parent.transaction_status = 'EXPANDED'
                
                # Create Virtual Children
                for split in splits:
                    # Formula parsing (e.g. "{amount} * 0.70")
                    formula = split.get('formula', '{amount} * 1.0')
                    try:
                        ratio = float(formula.split('*')[1].strip())
                    except:
                        ratio = 1.0
                        
                    parent_amount = getattr(parent, amount_attr) or 0.0
                    child_amount = round(parent_amount * ratio, 2)
                    
                    # Clone fields from parent (Generic SQLAlchemy approach)
                    child_kwargs = {}
                    for column in parent.__table__.columns:
                        if column.key in ['id', 'trace_id', 'created_at', 'ingestion_timestamp']:
                            continue
                        child_kwargs[column.key] = getattr(parent, column.key)
                    
                    # Override required identity and value fields
                    child_kwargs.update({
                        'trace_id': str(uuid4()),
                        'is_derived': True,
                        'parent_trace_id': parent.trace_id,
                        amount_attr: child_amount,
                    })
                    
                    # Handle primary key for Non-Canonical models
                    if sector != "CANONICAL":
                        child_kwargs['id'] = str(uuid4())
                    
                    # Update status to Success for the child so it participates in Pass 1 match
                    if sector == "CANONICAL":
                         child_kwargs['status'] = 'SUCCESS'
                    else:
                         child_kwargs['transaction_status'] = 'SUCCESS'

                    # Adjust reference with label suffix to distinguish in UI/Audit
                    label = split.get('label', 'SPLIT')
                    if hasattr(TargetModel, 'external_reference'):
                        child_kwargs['external_reference'] = f"{parent.external_reference}_{label}"
                    elif hasattr(TargetModel, 'external_ref_id'):
                        child_kwargs['external_ref_id'] = f"{parent.external_ref_id}_{label}"
                    
                    # Populate description
                    child_kwargs['description'] = f"Virtual Split: {label} ({int(ratio*100)}%) from {getattr(parent, 'external_reference', parent.trace_id)}"

                    # === POWER UP 1: CROSS-SECTOR HYDRATION ===
                    # If this is a Gov transaction with a Fintech provider ref, hydrate it.
                    if sector == "GOVERNMENT" and parent.payment_gateway:
                        try:
                            # Attempt to find the matching Fintech record to enrich the child
                            stmt_ft = select(FintechTransaction).where(
                                FintechTransaction.provider_reference == (parent.rrr_number or parent.external_reference),
                                FintechTransaction.tenant_id == tenant_id
                            ).limit(1)
                            res_ft = await db.execute(stmt_ft)
                            ft_match = res_ft.scalar()
                            if ft_match:
                                child_kwargs['description'] += f" | Hydrated from {ft_match.gateway_name or 'PSP'}"
                                # Inject high-value fields from Fintech world into Gov world
                                if hasattr(TargetModel, 'raw_payload'):
                                    child_kwargs['raw_payload'] = {
                                        **(child_kwargs.get('raw_payload') or {}),
                                        "psp_metadata": {
                                            "gateway": ft_match.gateway_name,
                                            "risk_score": getattr(ft_match, 'risk_score', None),
                                            "channel": ft_match.payment_channel
                                        }
                                    }
                        except: pass

                    child = TargetModel(**child_kwargs)
                    db.add(child)
                    expansion_count += 1
                    
                    # === POWER UP 2: RECURSIVE CASCADING SPLITS ===
                    # If the target of this split is itself a complex account, 
                    # we could trigger another pass, but for now we mark it for the next job run.
                    # Or we could recursively call a sub-logic here.
                    
        return expansion_count
