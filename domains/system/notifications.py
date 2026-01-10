
from datetime import datetime
from uuid import uuid4
from sqlalchemy.ext.asyncio import AsyncSession
from domains.system.models import NotificationLog
from domains.intelligence.models import AnomalyEvent

class NotificationService:
    """
    Handles robust alert delivery.
    """
    def __init__(self, db: AsyncSession):
        self.db = db

    async def dispatch(self, event: AnomalyEvent):
        # 1. Route based on Severity
        if event.severity not in ["CRITICAL", "HIGH"]:
            return

        # 2. Log Attempt
        log_id = str(uuid4())
        log = NotificationLog(
            log_id=log_id,
            event_id=event.event_id,
            channel="EMAIL",
            status="QUEUED",
            sent_at=datetime.utcnow()
        )
        self.db.add(log)
        
        # 3. Deliver (Simulated Async)
        await self.send_email(event)

        # 4. Update Status
        log.status = "SENT"

    async def send_email(self, event: AnomalyEvent):
        from domains.system.email import email_service
        
        subject = f"🚨 CRITICAL ALERT: {event.severity} - {event.anomaly_type}"
        body = f"""
        <html>
            <body>
                <h2 style="color: red;">Ref: {event.event_id}</h2>
                <p><strong>Severity:</strong> {event.severity}</p>
                <p><strong>Type:</strong> {event.anomaly_type}</p>
                <p><strong>Explanation:</strong> {event.human_explanation}</p>
                <p><strong>Confidence:</strong> {event.confidence_score*100:.1f}%</p>
                <br>
                <a href="http://localhost:5173/dashboard">View in Dashboard</a>
            </body>
        </html>
        """
        
        # In a real app, you'd look up the tenant admin's email
        admin_email = "admin@henovate.com" 
        email_service.send_email(admin_email, subject, body, html=True)
        print(f"📧 [EMAIL SENT] to {admin_email} | ALERT: {event.severity}")
