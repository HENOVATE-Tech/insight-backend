
from sqlalchemy.ext.asyncio import AsyncSession
from domains.investigation.models import InvestigationCase, CaseAudit, CaseComment
from datetime import datetime
from uuid import uuid4

class InvestigationService:
    @staticmethod
    async def log_audit(db: AsyncSession, case_id: str, user_id: str, action: str, old_val: str = None, new_val: str = None):
        audit = CaseAudit(
            case_id=case_id,
            user_id=user_id,
            action=action,
            old_value=old_val,
            new_value=new_val
        )
        db.add(audit)
        # We don't commit here, aiming to be part of the caller's transaction
        
    @staticmethod
    async def add_comment(db: AsyncSession, case_id: str, user_id: str, content: str):
        comment = CaseComment(
            case_id=case_id,
            user_id=user_id,
            content=content
        )
        db.add(comment)
        await db.commit()
        await db.refresh(comment)
        return comment

    @staticmethod
    async def escalate_case(db: AsyncSession, case_id: str, new_priority: str, user_id: str):
        case = await db.get(InvestigationCase, case_id)
        if case:
            old_priority = case.priority
            case.priority = new_priority
            await InvestigationService.log_audit(db, case_id, user_id, "PRIORITY_CHANGE", old_priority, new_priority)
            await db.commit()
            return case
        return None
