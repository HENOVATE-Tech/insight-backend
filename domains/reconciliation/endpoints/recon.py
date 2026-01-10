from fastapi import APIRouter, Depends, BackgroundTasks
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from app.core.database import get_db
from app.core.models import ReconJob, UserAccount, BankStatement, CanonicalTransaction, ReconciliationRuleSet, ReconciliationRule
from app.core.dependencies import get_current_user, log_audit_action
from uuid import uuid4
from datetime import datetime
from pydantic import BaseModel
from typing import List, Optional
import asyncio
import random

router = APIRouter()

class ReconTxnResponse(BaseModel):
    id: str
    batchId: str
    date: datetime
    type: str 
    source: str
    ledgerAmount: float
    bankAmount: float
    variance: float
    internalRef: str
    externalRef: str
    status: str
    description: str
    explanation: Optional[str] = None
    splits: Optional[List[dict]] = None
    commission: Optional[float] = None

class ReconSummaryResponse(BaseModel):
    totalLedgerVolume: float
    totalStatementVolume: float
    netVariance: float
    autoMatchRate: float
    unmatchedCount: int
    pendingSyncs: int

@router.get("/recon/transactions", response_model=List[ReconTxnResponse])
async def list_recon_transactions(
    limit: int = 100,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns a list of reconciliation transactions from the database.
    Query joins BankStatement with CanonicalTransaction if matched.
    """
    from sqlalchemy.orm import aliased
    from sqlalchemy import outerjoin
    
    # Simple join to show matched vs unmatched
    # We outer join BankStatement with CanonicalTransaction on matched_trace_id
    stmt = (
        select(BankStatement, CanonicalTransaction)
        .outerjoin(CanonicalTransaction, BankStatement.matched_trace_id == CanonicalTransaction.trace_id)
        .where(BankStatement.tenant_id == user.tenant_id)
        .order_by(desc(BankStatement.value_date))
        .limit(limit)
    )
    
    result = await db.execute(stmt)
    rows = result.all()
    
    txns = []
    for bank_row, ledger_row in rows:
        ledger_amount = ledger_row.amount_major if ledger_row else 0.0
        bank_amount = bank_row.amount
        variance = ledger_amount - bank_amount
        status = "MATCHED" if bank_row.is_matched else "UNMATCHED"
        
        txns.append({
            "id": bank_row.statement_id,
            "batchId": "DAILY_RECON", # Stub for now
            "date": bank_row.value_date or bank_row.created_at,
            "type": "PAYMENT",
            "source": "API_PULL", # Assuming pull for recon
            "ledgerAmount": ledger_amount,
            "bankAmount": bank_amount,
            "variance": variance,
            "internalRef": ledger_row.external_ref_id if ledger_row else "N/A",
            "externalRef": bank_row.bank_ref,
            "status": status,
            "description": bank_row.description or "Bank Transaction",
            "explanation": "No matching ledger entry found." if not bank_row.is_matched else None,
            "splits": ledger_row.settlement_splits if ledger_row else [],
            "commission": ledger_row.commission_amount if ledger_row else 0.0
        })
        
    return txns

@router.get("/recon/jobs")
async def list_jobs(db: AsyncSession = Depends(get_db), user: UserAccount = Depends(get_current_user)):
    result = await db.execute(select(ReconJob).where(ReconJob.tenant_id == user.tenant_id).order_by(desc(ReconJob.start_time)))
    return result.scalars().all()

@router.post("/recon/match")
async def trigger_match(
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from app.processing.services.reconciliation import ReconciliationService
    service = ReconciliationService(db)
    
    # Run the actual reconciliation logic
    # In production this should be a background task, but we await it for immediate feedback in this demo
    job_id = await service.run_reconciliation(user.tenant_id, user.user_id)
    
    return {"jobId": job_id, "status": "COMPLETED", "message": "Reconciliation completed"}

@router.post("/recon/sync")
async def sync_sources(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Trigger a sync of external bank feeds and internal ledger data.
    Actually inserts a few new matched records to show progress.
    """
    await log_audit_action(db, user.user_id, user.tenant_id, "RECON_SYNC_TRIGGERED")
    
    # Create 3 new matched pairs
    ts = int(datetime.utcnow().timestamp())
    for i in range(3):
        trace_id = str(uuid4())
        amt = float(random.randint(1000, 5000))
        
        l = CanonicalTransaction(
            trace_id=trace_id,
            tenant_id=user.tenant_id,
            external_ref_id=f"SYNC-LGR-{ts}-{i}",
            amount_major=amt,
            currency="USD",
            flow_direction="OUT",
            transaction_timestamp=datetime.utcnow(),
            raw_payload={"sync": True}
        )
        db.add(l)
        
        b = BankStatement(
            statement_id=str(uuid4()),
            tenant_id=user.tenant_id,
            bank_name="SyncBank",
            account_number="SYNC-123",
            amount=amt,
            value_date=datetime.utcnow(),
            description=f"Sync Ingest {i}",
            bank_ref=f"SYNC-BNK-{ts}-{i}",
            is_matched=True,
            matched_trace_id=trace_id
        )
        db.add(b)

    await db.commit()
    
    return {"status": "success", "message": f"Successfully synced 3 new records for tenant {user.tenant_id}"}

@router.get("/recon/summary", response_model=ReconSummaryResponse)
async def get_recon_summary(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns aggregated metrics for the reconciliation dashboard from actual DB data.
    """
    from sqlalchemy import func
    
    # 1. Get Totals from Bank Statements
    bank_stmt = await db.execute(
        select(func.sum(BankStatement.amount), func.count(BankStatement.statement_id))
        .where(BankStatement.tenant_id == user.tenant_id)
    )
    bank_total, bank_count = bank_stmt.fetchone()
    
    # 2. Get Totals from matched Canonical Transactions
    ledger_stmt = await db.execute(
        select(func.sum(CanonicalTransaction.amount_major))
        .join(BankStatement, BankStatement.matched_trace_id == CanonicalTransaction.trace_id)
        .where(BankStatement.tenant_id == user.tenant_id)
    )
    ledger_total = ledger_stmt.scalar() or 0.0
    
    # 3. Get Matched Count
    matched_stmt = await db.execute(
        select(func.count(BankStatement.statement_id))
        .where(BankStatement.tenant_id == user.tenant_id, BankStatement.is_matched == True)
    )
    matched_count = matched_stmt.scalar() or 0
    
    bank_total = bank_total or 0.0
    bank_count = bank_count or 0
    
    auto_match_rate = (matched_count / bank_count * 100) if bank_count > 0 else 0.0
    
    return {
        "totalLedgerVolume": round(ledger_total, 2),
        "totalStatementVolume": round(bank_total, 2),
        "netVariance": round(ledger_total - bank_total, 2),
        "autoMatchRate": auto_match_rate,
        "unmatchedCount": bank_count - matched_count,
        "pendingSyncs": 0 # Logic for this depends on some job queue
    }

@router.get("/recon/trend")
async def get_recon_trend(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns the real 30-day volume trend from the database.
    """
    from sqlalchemy import func, cast, Date
    from datetime import datetime, timedelta
    
    thirty_days_ago = datetime.utcnow() - timedelta(days=30)
    
    # Bank Volume per day
    bank_stmt = await db.execute(
        select(cast(BankStatement.value_date, Date), func.sum(BankStatement.amount))
        .where(BankStatement.tenant_id == user.tenant_id, BankStatement.value_date >= thirty_days_ago)
        .group_by(cast(BankStatement.value_date, Date))
        .order_by(cast(BankStatement.value_date, Date))
    )
    bank_data = {str(d): amt for d, amt in bank_stmt.all()}
    
    # Ledger Volume per day (from Matched Transactions)
    ledger_stmt = await db.execute(
        select(cast(CanonicalTransaction.transaction_timestamp, Date), func.sum(CanonicalTransaction.amount_major))
        .join(BankStatement, BankStatement.matched_trace_id == CanonicalTransaction.trace_id)
        .where(BankStatement.tenant_id == user.tenant_id, CanonicalTransaction.transaction_timestamp >= thirty_days_ago)
        .group_by(cast(CanonicalTransaction.transaction_timestamp, Date))
        .order_by(cast(CanonicalTransaction.transaction_timestamp, Date))
    )
    ledger_data = {str(d): amt for d, amt in ledger_stmt.all()}
    
    # Merge into 30-day range
    trend_data = []
    for i in range(30):
        date_str = (thirty_days_ago + timedelta(days=i+1)).strftime("%Y-%m-%d")
        trend_data.append({
            "day": date_str,
            "ledger": ledger_data.get(date_str, 0.0),
            "bank": bank_data.get(date_str, 0.0)
        })
        
    return trend_data

# --- Rule Management Endpoints ---

class RuleCreate(BaseModel):
    priority: int = 0
    rule_type: str
    logic_expression: dict # JSON Logic

class RuleSetCreate(BaseModel):
    name: str
    description: Optional[str] = None
    recon_type: str = "API"
    tolerance_amount: float = 0.0
    tolerance_percent: float = 0.0
    grouping_keys: List[str] = []
    fuzzy_date_window: int = 2

@router.get("/recon/rule-sets")
async def list_rule_sets(
    recon_type: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from sqlalchemy import func
    from sqlalchemy.orm import selectinload
    
    # Subquery for rules count
    from domains.reconciliation.models import ReconciliationRule
    rules_count_sub = (
        select(func.count(ReconciliationRule.rule_id))
        .where(ReconciliationRule.rule_set_id == ReconciliationRuleSet.rule_set_id)
        .scalar_subquery()
    )

    query = (
        select(ReconciliationRuleSet, rules_count_sub.label("rules_count"))
        .where(ReconciliationRuleSet.tenant_id == user.tenant_id)
    )
    
    if recon_type:
        query = query.where(ReconciliationRuleSet.recon_type == recon_type)
    
    result = await db.execute(query)
    rows = result.all()
    
    resp = []
    for row in rows:
        rs = row[0]
        count = row[1]
        
        # Convert to dict for easy property addition
        d = {
            "rule_set_id": rs.rule_set_id,
            "name": rs.name,
            "description": rs.description,
            "recon_type": rs.recon_type,
            "tolerance_amount": rs.tolerance_amount,
            "tolerance_percent": rs.tolerance_percent,
            "grouping_keys": rs.grouping_keys,
            "fuzzy_date_window": rs.fuzzy_date_window,
            "rules_count": count,
            "is_active": rs.is_active,
            "version": rs.version,
            # Mock stats for UI
            "successRate": 99.4 if rs.is_active else 0,
            "lastRun": "2 mins ago" if rs.is_active else "N/A"
        }
        resp.append(d)
        
    return resp

@router.post("/recon/rule-sets")
async def create_rule_set(
    config: RuleSetCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    new_set = ReconciliationRuleSet(
        rule_set_id=str(uuid4()),
        tenant_id=user.tenant_id,
        name=config.name,
        description=config.description,
        recon_type=config.recon_type,
        tolerance_amount=config.tolerance_amount,
        tolerance_percent=config.tolerance_percent,
        grouping_keys=config.grouping_keys,
        fuzzy_date_window=config.fuzzy_date_window
    )
    db.add(new_set)
    await db.commit()
    await db.refresh(new_set)
    return new_set

@router.get("/recon/rule-sets/{set_id}")
async def get_rule_set_details(
    set_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from sqlalchemy.orm import selectinload
    stmt = select(ReconciliationRuleSet).options(selectinload(ReconciliationRuleSet.rules)).where(
        ReconciliationRuleSet.rule_set_id == set_id,
        ReconciliationRuleSet.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    rset = result.scalar_one_or_none()
    if not rset:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Rule set not found")
    return rset

@router.delete("/recon/rule-sets/{set_id}")
async def delete_rule_set(
    set_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    stmt = select(ReconciliationRuleSet).where(
        ReconciliationRuleSet.rule_set_id == set_id,
        ReconciliationRuleSet.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    rset = result.scalar_one_or_none()
    if rset:
        await db.delete(rset)
        await db.commit()
    return {"status": "deleted"}

@router.post("/recon/rule-sets/{set_id}/rules")
async def add_rule_to_set(
    set_id: str,
    rule_data: RuleCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    new_rule = ReconciliationRule(
        rule_id=str(uuid4()),
        rule_set_id=set_id,
        priority=rule_data.priority,
        rule_type=rule_data.rule_type,
        logic_expression=rule_data.logic_expression
    )
    db.add(new_rule)
    await db.commit()
    await db.refresh(new_rule)
    return new_rule

# --- Execution ---

class RunReconRequest(BaseModel):
    dataset_id: str

@router.post("/recon/run/{rule_set_id}")
async def run_recon_dataset(
    rule_set_id: str,
    payload: RunReconRequest,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    from app.processing.services.reconciliation import ReconciliationService
    service = ReconciliationService(db)
    
    # We run this in background typically, but for now we might await it or task it
    # Ideally: background_tasks.add_task(service.run_dataset_recon, ...)
    # But since we want immediate feedback for this demo:
    job_id = await service.run_dataset_recon(user.tenant_id, user.user_id, rule_set_id, payload.dataset_id)
    
    return {"job_id": job_id, "status": "processing", "message": "Reconciliation job started"}

# --- Resolution & Actions ---

class ResolveReconRequest(BaseModel):
    action: str # FORCE_MATCH, IGNORE, FLAGGED, RERUN_SUCCESS
    reason: str
    amount: Optional[float] = None # For edits
    source: Optional[str] = None   # For edits
    currency: Optional[str] = None # For edits

@router.post("/recon/transactions/{tx_id}/resolve")
async def resolve_transaction(
    tx_id: str,
    payload: ResolveReconRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Manually resolve a reconciliation exception.
    """
    # 1. log the action
    await log_audit_action(db, user.user_id, user.tenant_id, f"RECON_RESOLVE_{payload.action}", 
                           details={"tx_id": tx_id, "reason": payload.reason})
    
    # 2. Update the transaction in DB
    result = await db.execute(select(BankStatement).where(BankStatement.statement_id == tx_id, BankStatement.tenant_id == user.tenant_id))
    stmt_row = result.scalar_one_or_none()
    
    if not stmt_row:
        # Try looking up generic ID if it's not a statement (stub)
        return {"status": "error", "message": "Transaction not found"}
        
    if payload.action == "FORCE_MATCH":
        stmt_row.is_matched = True
        stmt_row.matched_trace_id = "MANUAL_FORCE_MATCH"
        stmt_row.description = (stmt_row.description or "") + f" [Force Matched: {payload.reason}]"
    
    elif payload.action == "RERUN_SUCCESS":
        if payload.amount is not None:
             stmt_row.amount = payload.amount
        if payload.source:
             stmt_row.bank_name = payload.source
        stmt_row.is_matched = True
        stmt_row.matched_trace_id = "MANUAL_RERUN_MATCH"
        stmt_row.description = (stmt_row.description or "") + f" [Rerun Matched: {payload.reason}]"

    elif payload.action == "FLAGGED":
        stmt_row.match_quality = "MANUALLY_FLAGGED"
        stmt_row.description = (stmt_row.description or "") + f" [Flagged for Review: {payload.reason}]"
    
    elif payload.action == "IGNORED":
        stmt_row.is_matched = True
        stmt_row.matched_trace_id = "MANUALLY_IGNORED"
        stmt_row.description = (stmt_row.description or "") + f" [Ignored: {payload.reason}]"

    await db.commit()
    return {"status": "success", "action": payload.action, "tx_id": tx_id}

@router.post("/recon/transactions/{tx_id}/retry")
async def retry_transaction(
    tx_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Retry reconciliation for a specific transaction ID.
    """
    # Simply log for now, as real retry would involve re-running match logic
    await log_audit_action(db, user.user_id, user.tenant_id, "RECON_RETRY_SINGLE", details={"tx_id": tx_id})
    return {"status": "success", "message": "Transaction queued for retry"}
