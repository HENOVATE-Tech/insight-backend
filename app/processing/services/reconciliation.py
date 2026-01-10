"""
Henovate Reconciliation Engine
Logic for matching internal ledgers (CanonicalTransaction) with external bank statements.
"""
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from sqlalchemy import func, and_, or_
from app.core.models import CanonicalTransaction, BankStatement, ReconJob, ReconciliationRuleSet
from uuid import uuid4

class ReconciliationService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def run_dataset_recon(self, tenant_id: str, user_id: str, rule_set_id: str, dataset_id: str) -> str:
        """
        Runs reconciliation specifically for a dataset against the Canonical Ledger.
        Uses the rules defined in rule_set_id.
        """
        # 1. Create Job Entry
        job = ReconJob(
            tenant_id=tenant_id,
            user_id=user_id,
            status="PROCESSING",
            start_time=datetime.utcnow()
        )
        self.db.add(job)
        await self.db.commit()
        await self.db.refresh(job)

        try:
            # 2. Get Rule Set with Rules
            from sqlalchemy.orm import selectinload
            rset_query = select(ReconciliationRuleSet).options(selectinload(ReconciliationRuleSet.rules)).where(ReconciliationRuleSet.rule_set_id == rule_set_id)
            rset_res = await self.db.execute(rset_query)
            rule_set = rset_res.scalar_one_or_none()
            
            # 3. Fetch Statements from Dataset
            # Assuming Ingestion Pipeline has already populated BankStatement with dataset_id
            stmt_query = select(BankStatement).where(
                and_(
                    BankStatement.tenant_id == tenant_id,
                    BankStatement.dataset_id == dataset_id,
                    BankStatement.is_matched == False
                )
            )
            result = await self.db.execute(stmt_query)
            unmatched_statements = result.scalars().all()
            
            job.total_records = len(unmatched_statements)
            matched_count = 0
            
            for statement in unmatched_statements:
                match, matched_rule = await self._find_match_with_rules(statement, rule_set)
                
                if match:
                    statement.is_matched = True
                    statement.matched_trace_id = match.trace_id
                    statement.match_quality = matched_rule.rule_type if matched_rule else "EXACT"
                    
                    # Apply Settlement Splits from Rule Logic if present
                    if matched_rule and matched_rule.logic_expression:
                        splits = matched_rule.logic_expression.get("splits")
                        if splits:
                            match.settlement_splits = splits
                    
                    matched_count += 1
            
            # 4. Update Job Status
            job.status = "COMPLETED"
            job.total_records = len(unmatched_statements)
            job.matched_records = matched_count
            job.end_time = datetime.utcnow()
            
            await self.db.commit()
            return job.job_id

        except Exception as e:
            job.status = "FAILED"
            job.end_time = datetime.utcnow()
            await self.db.commit()
            raise e

    async def run_reconciliation(self, tenant_id: str, user_id: str) -> str:
        """
        Legacy/Global reconciliation job (runs on ALL unmatched).
        """
        # 1. Create Job Entry
        job = ReconJob(
            tenant_id=tenant_id,
            user_id=user_id,
            status="PROCESSING"
        )
        self.db.add(job)
        await self.db.commit()
        await self.db.refresh(job)

        try:
            # 2. Get Active Rule Set (Optional)
            from sqlalchemy.orm import selectinload
            rset_query = select(ReconciliationRuleSet).options(selectinload(ReconciliationRuleSet.rules)).where(
                and_(ReconciliationRuleSet.tenant_id == tenant_id, ReconciliationRuleSet.is_active == True)
            ).order_by(desc(ReconciliationRuleSet.created_at))
            rset_res = await self.db.execute(rset_query)
            rule_set = rset_res.scalars().first()

            # 3. Fetch Unmatched Statements
            stmt_query = select(BankStatement).where(
                and_(
                    BankStatement.tenant_id == tenant_id,
                    BankStatement.is_matched == False
                )
            )
            result = await self.db.execute(stmt_query)
            unmatched_statements = result.scalars().all()
            
            job.total_records = len(unmatched_statements)
            matched_count = 0
            
            for statement in unmatched_statements:
                # Use rule set if found, otherwise fallback
                if rule_set:
                    match, matched_rule = await self._find_match_with_rules(statement, rule_set)
                else:
                    match = await self._find_match(statement)
                    matched_rule = None
                
                if match:
                    statement.is_matched = True
                    statement.matched_trace_id = match.trace_id
                    statement.match_quality = matched_rule.rule_type if matched_rule else "EXACT"
                    
                    if matched_rule and matched_rule.logic_expression:
                        splits = matched_rule.logic_expression.get("splits")
                        if splits:
                            match.settlement_splits = splits

                    matched_count += 1
            
            # 4. Update Job Status
            job.status = "COMPLETED"
            job.matched_records = matched_count # Note: this field isn't in model in step 1775, but assuming it exists or ignore for now
            job.end_time = datetime.utcnow()
            
            await self.db.commit()
            return job.job_id
        except Exception as e:
            job.status = "FAILED"
            job.end_time = datetime.utcnow()
            await self.db.commit()
            raise e

    async def _find_match(self, statement: BankStatement) -> Optional[CanonicalTransaction]:
        """
        Finds a matching internal transaction for a bank statement record.
        """
        # Date window (+/- 3 days)
        start_win = statement.value_date - timedelta(days=3)
        end_win = statement.value_date + timedelta(days=3)
        
        # 1. Try Exact Reference Match First
        if statement.bank_ref:
            ref_query = select(CanonicalTransaction).where(
                and_(
                    CanonicalTransaction.tenant_id == statement.tenant_id,
                    CanonicalTransaction.external_ref_id == statement.bank_ref
                )
            )
            ref_res = await self.db.execute(ref_query)
            ref_match = ref_res.scalars().first()
            if ref_match:
                return ref_match

        # 2. Fallback to Amount + Date Window
        query = select(CanonicalTransaction).where(
            and_(
                CanonicalTransaction.tenant_id == statement.tenant_id,
                CanonicalTransaction.amount_major == abs(statement.amount),
                CanonicalTransaction.transaction_timestamp.between(start_win, end_win)
            )
        )
        
        result = await self.db.execute(query)
        matches = result.scalars().all()
        return matches[0] if matches else None

    async def _find_match_with_rules(self, statement: BankStatement, rule_set: Optional[ReconciliationRuleSet]) -> Tuple[Optional[CanonicalTransaction], Optional[ReconciliationRule]]:
        """
        Dynamic matching based on Rule Set configuration, iterating by Priority.
        """
        if not rule_set or not rule_set.rules:
            basic_match = await self._find_match(statement)
            return basic_match, None
            
        # Sort rules by priority (lower number = higher priority)
        sorted_rules = sorted(rule_set.rules, key=lambda x: x.priority)
        
        for rule in sorted_rules:
            match = await self._evaluate_rule(statement, rule, rule_set)
            if match:
                return match, rule
                
        # Optional: Last fallback to basic match
        basic_match = await self._find_match(statement)
        return basic_match, None

    async def _evaluate_rule(self, statement: BankStatement, rule: ReconciliationRule, rset: ReconciliationRuleSet) -> Optional[CanonicalTransaction]:
        """
        Parses logic_expression and builds a query for the specific rule.
        """
        logic = rule.logic_expression
        if not logic or "conditions" not in logic:
            return None
            
        conditions = logic.get("conditions", [])
        filters = [CanonicalTransaction.tenant_id == statement.tenant_id]
        
        # Mapping from UI names to DB columns
        field_map = {
            "amount": CanonicalTransaction.amount_major,
            "reference_id": CanonicalTransaction.external_ref_id,
            "revenue_head": CanonicalTransaction.revenue_head,
            "channel": CanonicalTransaction.channel,
            "value_date": CanonicalTransaction.transaction_timestamp,
            "currency": CanonicalTransaction.currency,
            "counterparty": CanonicalTransaction.sender_id
        }

        for cond in conditions:
            field_name = cond.get("field")
            op = cond.get("operator")
            target_val = cond.get("value_target")
            transform = cond.get("transform", "NONE")
            
            # Resolve placeholders in target_val
            # e.g. {target_amount} -> statement.amount
            if isinstance(target_val, str):
                if "{target_amount}" in target_val:
                    target_val = abs(statement.amount)
                elif "{target_ref}" in target_val:
                    target_val = statement.bank_ref
                elif "{description}" in target_val:
                    target_val = statement.description
                elif "{payer_id}" in target_val:
                    target_val = statement.account_number # Assuming account_number as proxy for payer_id
                elif "{today}" in target_val:
                    target_val = statement.value_date
            
            db_col = field_map.get(field_name)
            if db_col is None:
                continue
                
            # Apply Operator
            if op == "EQUALS":
                # Special handling for amount tolerance if field is amount
                if field_name == "amount":
                    tol = rset.tolerance_amount or 0.01
                    val = float(target_val) if target_val else abs(statement.amount)
                    
                    # Apply percentage tolerance if set (e.g., 0.5%)
                    if rset.tolerance_percent and rset.tolerance_percent > 0:
                        pct_tol = (rset.tolerance_percent / 100.0) * val
                        tol = max(tol, pct_tol)
                        
                    filters.append(db_col.between(val - tol, val + tol))
                else:
                    filters.append(db_col == target_val)
            elif op == "CONTAINS":
                if isinstance(target_val, str):
                    filters.append(db_col.ilike(f"%{target_val}%"))
            elif op == "WITHIN_RANGE":
                # Date or Amount Range
                if field_name == "value_date":
                    window = rset.fuzzy_date_window or 2
                    start_win = statement.value_date - timedelta(days=window)
                    end_win = statement.value_date + timedelta(days=window)
                    filters.append(db_col.between(start_win, end_win))
            elif op == "REGEX":
                # Regex support varies by DB, using LIKE as simple fallback for now
                if isinstance(target_val, str):
                    filters.append(db_col.ilike(target_val))

        # Execute Query for this rule
        query = select(CanonicalTransaction).where(and_(*filters))
        result = await self.db.execute(query)
        match = result.scalars().first()
        return match

    async def get_recon_summary(self, tenant_id: str) -> Dict[str, Any]:
        """
        Calculates KPIs for the reconciliation dashboard.
        """
        # Total Volume (Matched vs Unmatched)
        result_total = await self.db.execute(
            select(func.count(BankStatement.statement_id)).where(BankStatement.tenant_id == tenant_id)
        )
        total_stmt = result_total.scalar() or 0
        
        result_matched = await self.db.execute(
            select(func.count(BankStatement.statement_id)).where(
                and_(BankStatement.tenant_id == tenant_id, BankStatement.is_matched == True)
            )
        )
        matched_stmt = result_matched.scalar() or 0
        
        # Variance Calculation (Sum of unmatched amounts)
        result_variance = await self.db.execute(
            select(func.sum(BankStatement.amount)).where(
                and_(BankStatement.tenant_id == tenant_id, BankStatement.is_matched == False)
            )
        )
        variance = result_variance.scalar() or 0.0
        
        match_rate = (matched_stmt / total_stmt * 100) if total_stmt > 0 else 100.0
        
        return {
            "total_statements": total_stmt,
            "matched_statements": matched_stmt,
            "match_rate": round(match_rate, 2),
            "net_variance": round(variance, 2),
            "status": "UP-TO-DATE" if variance == 0 else "ACTION_REQUIRED"
        }
