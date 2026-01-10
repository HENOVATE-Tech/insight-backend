
from .models import CanonicalTransaction

class SettlementEngine:
    """
    The Single Source of Truth for Revenue Splits & Economic Logic.
    Adapts to Sector/Scenario Rules automatically.
    """
    
    @staticmethod
    def calculate_splits(amount: float, scenario: str, rules_version: str = "v1"):
        """
        Routes the transaction dict to the correct logic block.
        Returns: (commission, splits_list)
        """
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
        else:
            return SettlementEngine._default_logic(amount)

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
    def _default_logic(amount):
        return 0.0, []
