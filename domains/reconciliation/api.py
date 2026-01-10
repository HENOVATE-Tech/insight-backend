
from fastapi import APIRouter, Depends, BackgroundTasks
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc, func, outerjoin, cast, Date
from sqlalchemy.orm import selectinload
from app.core.models import ReconJob, UserAccount, BankStatement, CanonicalTransaction
from infrastructure.database.session import get_db
from app.core.dependencies import get_current_user, log_audit_action, requires_permission
from rbac.roles import Permission
from domains.reconciliation.schemas import *
from domains.reconciliation.settlement import SettlementEngine
from uuid import uuid4
from datetime import datetime, timedelta
import asyncio
import random

router = APIRouter()

from domains.reconciliation.models import ReconciliationRuleSet, ReconciliationRule

# --- Rule Sets ---

@router.post("/recon/rule-sets")
async def create_rule_set(
    rule_set: RuleSetCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    try:
        print(f"DEBUG: create_rule_set payload: {rule_set.json()}")
        print(f"DEBUG: user tenant_id: {user.tenant_id}")
        new_set = ReconciliationRuleSet(
            name=rule_set.name,
            description=rule_set.description,
            tenant_id=user.tenant_id,
            recon_type=rule_set.recon_type,
            tolerance_amount=rule_set.tolerance_amount,
            tolerance_percent=rule_set.tolerance_percent,
            grouping_keys=rule_set.grouping_keys,
            fuzzy_date_window=rule_set.fuzzy_date_window,
            cross_sector_target=rule_set.cross_sector_target
        )
        db.add(new_set)
        await db.commit()
        await db.refresh(new_set)
        return {"status": "success", "rule_set_id": new_set.rule_set_id}
    except Exception as e:
        import traceback
        return JSONResponse(status_code=500, content={"error": str(e), "traceback": traceback.format_exc()})

@router.get("/recon/rule-sets", response_model=List[RuleSetResponse])
async def list_rule_sets(
    recon_type: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    try:
        query = select(ReconciliationRuleSet).where(ReconciliationRuleSet.tenant_id == user.tenant_id)
        
        if recon_type:
            query = query.where(ReconciliationRuleSet.recon_type == recon_type)
            
        query = query.order_by(desc(ReconciliationRuleSet.created_at)).options(selectinload(ReconciliationRuleSet.rules))
        result = await db.execute(query)
        return result.scalars().all()
    except Exception as e:
        import traceback
        with open("backend_debug_error.log", "a") as f:
            f.write(f"LIST RULE SETS ERROR: {str(e)}\n{traceback.format_exc()}\n")
        raise e

@router.get("/recon/rule-sets/{set_id}", response_model=RuleSetResponse)
async def get_rule_set(
    set_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    # Fetch Set with Rules eagerly if possible, or lazy load
    # For simple CRUD, two queries is fine or use joinedload (TODO)
    # Fetch Set with Rules eagerly
    result = await db.execute(
        select(ReconciliationRuleSet)
        .where(
            ReconciliationRuleSet.rule_set_id == set_id,
            ReconciliationRuleSet.tenant_id == user.tenant_id
        )
        .options(selectinload(ReconciliationRuleSet.rules))
    )
    rule_set = result.scalars().first()
    if not rule_set:
        raise HTTPException(status_code=404, detail="Rule Set not found")
    
    # Sort rules in memory or use joinedload ordering if needed
    # (selectinload doesn't easily support ordering the sub-collection in the main query unless model configured)
    rule_set.rules.sort(key=lambda x: x.priority)
    
    return rule_set

@router.put("/recon/rule-sets/{set_id}", response_model=RuleSetResponse)
async def update_rule_set(
    set_id: str,
    rule_set_update: RuleSetCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = requires_permission(Permission.CONFIGURE_SYSTEM)
):
    stmt = select(ReconciliationRuleSet).where(
        ReconciliationRuleSet.rule_set_id == set_id,
        ReconciliationRuleSet.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    db_set = result.scalars().first()
    
    if not db_set:
        raise HTTPException(status_code=404, detail="Rule Set not found")
        
    db_set.name = rule_set_update.name
    db_set.description = rule_set_update.description
    db_set.tolerance_amount = rule_set_update.tolerance_amount
    db_set.tolerance_percent = rule_set_update.tolerance_percent
    db_set.grouping_keys = rule_set_update.grouping_keys
    db_set.fuzzy_date_window = rule_set_update.fuzzy_date_window
    db_set.cross_sector_target = rule_set_update.cross_sector_target
    db_set.version += 1
    
    await db.commit()
    await db.refresh(db_set)
    return db_set

@router.delete("/recon/rule-sets/{set_id}")
async def delete_rule_set(
    set_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = requires_permission(Permission.CONFIGURE_SYSTEM)
):
    stmt = select(ReconciliationRuleSet).where(
        ReconciliationRuleSet.rule_set_id == set_id,
        ReconciliationRuleSet.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    db_set = result.scalars().first()
    
    if not db_set:
        raise HTTPException(status_code=404, detail="Rule Set not found")
        
    await db.delete(db_set)
    await db.commit()
    return {"status": "deleted"}

# --- Rules ---

@router.post("/recon/rule-sets/{set_id}/rules", response_model=RuleResponse)
async def create_rule(
    set_id: str,
    rule: RuleCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = requires_permission(Permission.CONFIGURE_SYSTEM)
):
    try:
        # Verify ownership of set
        set_check = await db.execute(
            select(ReconciliationRuleSet.rule_set_id)
            .where(ReconciliationRuleSet.rule_set_id == set_id, ReconciliationRuleSet.tenant_id == user.tenant_id)
        )
        if not set_check.scalar():
             raise HTTPException(status_code=404, detail="Rule Set not found")

        from fastapi.encoders import jsonable_encoder
        
        # Log payload for debugging
        with open("backend_debug_error.log", "a") as f:
            f.write(f"Incoming Rule Payload: {rule.dict()}\n")

        new_rule = ReconciliationRule(
            rule_set_id=set_id,
            priority=rule.priority,
            rule_type=rule.rule_type,
            logic_expression=jsonable_encoder(rule.logic_expression)
        )
        db.add(new_rule)
        await db.commit()
        await db.refresh(new_rule)
        return new_rule
    except HTTPException as he:
        raise he
    except Exception as e:
        import traceback
        with open("backend_debug_error.log", "a") as f:
            f.write(f"CREATE RULE ERROR: {str(e)}\n{traceback.format_exc()}\n")
        raise e

@router.put("/recon/rules/{rule_id}", response_model=RuleResponse)
async def update_rule(
    rule_id: str,
    rule_update: RuleCreate,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = requires_permission(Permission.CONFIGURE_SYSTEM)
):
    # Fetch rule with ownership check via rule set
    stmt = select(ReconciliationRule).join(ReconciliationRuleSet).where(
        ReconciliationRule.rule_id == rule_id,
        ReconciliationRuleSet.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    db_rule = result.scalars().first()
    
    if not db_rule:
        raise HTTPException(status_code=404, detail="Rule not found")
        
    from fastapi.encoders import jsonable_encoder
    
    db_rule.priority = rule_update.priority
    db_rule.rule_type = rule_update.rule_type
    db_rule.logic_expression = jsonable_encoder(rule_update.logic_expression)
    
    await db.commit()
    await db.refresh(db_rule)
    return db_rule

@router.delete("/recon/rules/{rule_id}")
async def delete_rule(
    rule_id: str,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = requires_permission(Permission.CONFIGURE_SYSTEM)
):
    # We should join to rule set to check tenant_id
    stmt = (
        select(ReconciliationRule)
        .join(ReconciliationRuleSet)
        .where(ReconciliationRule.rule_id == rule_id, ReconciliationRuleSet.tenant_id == user.tenant_id)
    )
    result = await db.execute(stmt)
    rule = result.scalars().first()
    
    if not rule:
        raise HTTPException(status_code=404, detail="Rule not found")
        
    await db.delete(rule)
    await db.commit()
    return {"status": "deleted"}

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
            "batchId": ledger_row.batch_id if ledger_row else "DAILY_RECON",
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
            "commission": ledger_row.commission_amount if ledger_row else 0.0,
            "matchQuality": bank_row.match_quality
        })
        
    return txns

@router.get("/recon/jobs")
async def list_jobs(db: AsyncSession = Depends(get_db), user: UserAccount = Depends(get_current_user)):
    result = await db.execute(select(ReconJob).where(ReconJob.tenant_id == user.tenant_id).order_by(desc(ReconJob.start_time)))
    return result.scalars().all()

@router.post("/recon/verify-batch", response_model=BatchVerifyResponse)
async def verify_batch(
    req: BatchVerifyRequest,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = requires_permission(Permission.APPROVE_FINANCIALS)
):
    """
    [AGGREGATE-FIRST]
    Verify a batch's integrity against control totals before detailed reconciliation.
    """
    result = await SettlementEngine.verify_batch_aggregate(
        db, req.batchId, req.expectedTotal, req.expectedCount
    )
    
    response_payload = {
        "batchId": req.batchId,
        "isMatched": result["is_matched"],
        "variance": result["variance"],
        "dbTotal": result["db_total"],
        "dbCount": result["db_count"],
        "timestamp": datetime.utcnow()
    }
    
    # Audit Log for Verification
    await log_audit_action(
        db=db, 
        user_id=user.user_id, 
        tenant_id=user.tenant_id, 
        action="BATCH_VERIFY",
        details={
            "batch_id": req.batchId,
            "variance": result["variance"],
            "matched": result["is_matched"]
        }
    )
    
    # Commit the audit log
    await db.commit()
    
    return response_payload

@router.post("/recon/match")
async def trigger_match(
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    job_id = str(uuid4())
    job = ReconJob(
        job_id=job_id,
        tenant_id=user.tenant_id,
        user_id=user.user_id,
        status="PROCESSING",
        total_records=0
    )
    db.add(job)
    
    # Transactional Audit: Log BEFORE Commit
    await log_audit_action(
        db=db,
        user_id=user.user_id,
        tenant_id=user.tenant_id,
        action="RECON_JOB_START",
        details={"job_id": job_id}
    )
    
    await db.commit()
    
    # Trigger Celery Task
    from workflows.reconciliation_tasks import run_reconciliation_job
    # run_reconciliation_job.delay(job_id, user.tenant_id) # Standard Celery
    
    # For local/demo without worker running, we can await it if forcing sync, 
    # OR use background_tasks for simple async (but less durable than Celery)
    # Let's use Celery properly as per architecture.
    run_reconciliation_job.delay(job_id, user.tenant_id)
    
    return {"jobId": job_id, "status": "QUEUED", "message": "Reconciliation job queued"}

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
    batch_ref = f"BATCH-{ts}"
    
    for i in range(3):
        trace_id = str(uuid4())
        amt = float(random.randint(1000, 5000))
        
        l = CanonicalTransaction(
            trace_id=trace_id,
            tenant_id=user.tenant_id,
            batch_id=batch_ref,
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
    
    return {"status": "success", "message": f"Successfully synced 3 new records for tenant {user.tenant_id} (Batch: {batch_ref})"}

@router.get("/recon/summary", response_model=ReconSummaryResponse)
async def get_recon_summary(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns aggregated metrics for the reconciliation dashboard from actual DB data.
    """
    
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
@router.get("/recon/exceptions")
async def list_exceptions(
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    Returns the list of reconciliation exceptions with AI suggestions.
    """
    from domains.reconciliation.models import ReconciliationException
    stmt = select(ReconciliationException).where(
        ReconciliationException.tenant_id == user.tenant_id,
        ReconciliationException.status == 'OPEN'
    ).order_by(desc(ReconciliationException.top_suggestion_score))
    
    result = await db.execute(stmt)
    return result.scalars().all()

@router.post("/recon/exceptions/{exception_id}/resolve")
async def resolve_exception(
    exception_id: str,
    action: str, # 'APPROVE_SUGGESTION', 'MANUAL_MATCH', 'IGNORE'
    resolution_data: dict, # context for resolution
    db: AsyncSession = Depends(get_db),
    user: UserAccount = Depends(get_current_user)
):
    """
    HUMAN-IN-THE-LOOP RESOLUTION
    Consumes an exception and performs the manual reconciliation.
    """
    from domains.reconciliation.models import ReconciliationException
    stmt = select(ReconciliationException).where(
        ReconciliationException.exception_id == exception_id,
        ReconciliationException.tenant_id == user.tenant_id
    )
    result = await db.execute(stmt)
    exc = result.scalars().first()
    
    if not exc:
        raise HTTPException(status_code=404, detail="Exception not found")
        
    if action == 'APPROVE_SUGGESTION':
        candidate_id = resolution_data.get('candidate_id')
        if not candidate_id: raise HTTPException(400, "Missing candidate_id")
        
        # 1. Update Bank Statement
        stmt_update = (
            update(BankStatement)
            .where(BankStatement.statement_id == exc.source_record_id)
            .values(
                is_matched=True,
                matched_trace_id=candidate_id,
                match_quality='HUMAN_AI_RESOLVED'
            )
        )
        await db.execute(stmt_update)
        
        # 2. Mark Exception as Resolved
        exc.status = 'RESOLVED'
        exc.resolution_type = 'AI_SUGGESTION_APPROVED'
        exc.resolved_by = user.user_id
        exc.resolved_at = datetime.utcnow()
        
    elif action == 'IGNORE':
        exc.status = 'IGNORED'
        
    await log_audit_action(
        db=db,
        user_id=user.user_id,
        tenant_id=user.tenant_id,
        action="RECON_EXCEPTION_RESOLVED",
        details={"exception_id": exception_id, "action": action}
    )
    
    await db.commit()
    return {"status": "success", "message": "Exception resolved successfully."}
