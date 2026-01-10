from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from datetime import datetime, timedelta
from typing import Optional, List
from uuid import uuid4

from app.core.database import get_db
from app.core.models import Subscription, Payment, TenantConfig
from app.core.dependencies import get_current_user
from app.core.models import UserAccount

router = APIRouter()

# --- Schemas ---

class PricingPlan(BaseModel):
    id: str
    name: str
    price: float
    period: str
    description: str
    features: List[str]
    popular: bool = False
    transaction_limit: int
    user_seats: int
    data_retention_days: int

class SubscriptionCreate(BaseModel):
    plan_id: str
    billing_cycle: str = "monthly"  # "monthly" or "annual"
    payment_method: Optional[str] = None

class SubscriptionResponse(BaseModel):
    subscription_id: str
    tenant_id: str
    plan_id: str
    plan_name: str
    status: str
    billing_cycle: str
    price_per_month: float
    currency: str
    trial_end: Optional[datetime]
    current_period_end: Optional[datetime]
    next_billing_date: Optional[datetime]
    created_at: datetime

class PaymentResponse(BaseModel):
    payment_id: str
    amount: float
    currency: str
    status: str
    payment_method: str
    description: Optional[str]
    created_at: datetime
    paid_at: Optional[datetime]

# --- Pricing Plans Configuration ---

PRICING_PLANS = [
    {
        "id": "starter",
        "name": "Starter",
        "price": 2500.0,
        "period": "month",
        "description": "Perfect for small teams",
        "features": [
            "Up to 100k transactions/month",
            "Real-time anomaly detection",
            "5 user seats included",
            "Email support",
            "30-day data retention",
            "Basic integrations"
        ],
        "popular": False,
        "transaction_limit": 100000,
        "user_seats": 5,
        "data_retention_days": 30
    },
    {
        "id": "professional",
        "name": "Professional",
        "price": 8500.0,
        "period": "month",
        "description": "For growing organizations",
        "features": [
            "Up to 1M transactions/month",
            "Advanced ML models",
            "20 user seats included",
            "Priority support",
            "90-day data retention",
            "Advanced integrations",
            "Custom dashboards",
            "API access"
        ],
        "popular": True,
        "transaction_limit": 1000000,
        "user_seats": 20,
        "data_retention_days": 90
    },
    {
        "id": "enterprise",
        "name": "Enterprise",
        "price": 0.0,  # Custom pricing
        "period": "month",
        "description": "For large-scale operations",
        "features": [
            "Unlimited transactions",
            "Dedicated ML infrastructure",
            "Unlimited user seats",
            "24/7 dedicated support",
            "Unlimited data retention",
            "White-label options",
            "Custom integrations",
            "SLA guarantees",
            "On-premise deployment option"
        ],
        "popular": False,
        "transaction_limit": -1,  # Unlimited
        "user_seats": -1,  # Unlimited
        "data_retention_days": -1  # Unlimited
    }
]

# --- Endpoints ---

@router.get("/pricing/plans", response_model=List[PricingPlan])
async def get_pricing_plans():
    """Get all available pricing plans"""
    return PRICING_PLANS

@router.get("/pricing/plans/{plan_id}", response_model=PricingPlan)
async def get_pricing_plan(plan_id: str):
    """Get a specific pricing plan by ID"""
    plan = next((p for p in PRICING_PLANS if p["id"] == plan_id), None)
    if not plan:
        raise HTTPException(status_code=404, detail="Pricing plan not found")
    return plan

@router.post("/subscription/create", response_model=SubscriptionResponse)
async def create_subscription(
    subscription_data: SubscriptionCreate,
    user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Create a new subscription for the user's tenant"""
    
    # Get the pricing plan
    plan = next((p for p in PRICING_PLANS if p["id"] == subscription_data.plan_id), None)
    if not plan:
        raise HTTPException(status_code=404, detail="Pricing plan not found")
    
    # Check if tenant already has a subscription
    existing = await db.execute(
        select(Subscription).where(Subscription.tenant_id == user.tenant_id)
    )
    existing_sub = existing.scalars().first()
    
    if existing_sub:
        raise HTTPException(
            status_code=400,
            detail="Tenant already has an active subscription. Please cancel or upgrade instead."
        )
    
    # Calculate trial period (14 days)
    trial_start = datetime.utcnow()
    trial_end = trial_start + timedelta(days=14)
    
    # Create subscription
    subscription = Subscription(
        subscription_id=str(uuid4()),
        tenant_id=user.tenant_id,
        plan_id=plan["id"],
        plan_name=plan["name"],
        status="trial",
        billing_cycle=subscription_data.billing_cycle,
        price_per_month=plan["price"],
        currency="USD",
        trial_start=trial_start,
        trial_end=trial_end,
        current_period_start=trial_start,
        current_period_end=trial_end,
        next_billing_date=trial_end,
        payment_method=subscription_data.payment_method
    )
    
    db.add(subscription)
    await db.commit()
    await db.refresh(subscription)
    
    return SubscriptionResponse(
        subscription_id=subscription.subscription_id,
        tenant_id=subscription.tenant_id,
        plan_id=subscription.plan_id,
        plan_name=subscription.plan_name,
        status=subscription.status,
        billing_cycle=subscription.billing_cycle,
        price_per_month=subscription.price_per_month,
        currency=subscription.currency,
        trial_end=subscription.trial_end,
        current_period_end=subscription.current_period_end,
        next_billing_date=subscription.next_billing_date,
        created_at=subscription.created_at
    )

@router.get("/subscription/status", response_model=Optional[SubscriptionResponse])
async def get_subscription_status(
    user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get the current subscription status for the user's tenant"""
    
    result = await db.execute(
        select(Subscription).where(Subscription.tenant_id == user.tenant_id)
    )
    subscription = result.scalars().first()
    
    if not subscription:
        return None
    
    return SubscriptionResponse(
        subscription_id=subscription.subscription_id,
        tenant_id=subscription.tenant_id,
        plan_id=subscription.plan_id,
        plan_name=subscription.plan_name,
        status=subscription.status,
        billing_cycle=subscription.billing_cycle,
        price_per_month=subscription.price_per_month,
        currency=subscription.currency,
        trial_end=subscription.trial_end,
        current_period_end=subscription.current_period_end,
        next_billing_date=subscription.next_billing_date,
        created_at=subscription.created_at
    )

@router.post("/subscription/cancel")
async def cancel_subscription(
    user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Cancel the current subscription"""
    
    result = await db.execute(
        select(Subscription).where(Subscription.tenant_id == user.tenant_id)
    )
    subscription = result.scalars().first()
    
    if not subscription:
        raise HTTPException(status_code=404, detail="No active subscription found")
    
    subscription.status = "cancelled"
    subscription.cancelled_at = datetime.utcnow()
    
    await db.commit()
    
    return {"message": "Subscription cancelled successfully", "cancelled_at": subscription.cancelled_at}

@router.get("/subscription/payments", response_model=List[PaymentResponse])
async def get_payment_history(
    user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get payment history for the user's tenant"""
    
    result = await db.execute(
        select(Payment)
        .where(Payment.tenant_id == user.tenant_id)
        .order_by(Payment.created_at.desc())
    )
    payments = result.scalars().all()
    
    return [
        PaymentResponse(
            payment_id=p.payment_id,
            amount=p.amount,
            currency=p.currency,
            status=p.status,
            payment_method=p.payment_method,
            description=p.description,
            created_at=p.created_at,
            paid_at=p.paid_at
        )
        for p in payments
    ]

# --- Payment Integration Endpoints ---

class PaymentInitRequest(BaseModel):
    provider: str  # "paystack" or "flutterwave"
    subscription_id: str
    callback_url: str

class PaymentInitResponse(BaseModel):
    status: str
    payment_url: str
    reference: str
    provider: str

class PaymentVerifyRequest(BaseModel):
    provider: str  # "paystack" or "flutterwave"
    reference: str

@router.post("/payment/initialize", response_model=PaymentInitResponse)
async def initialize_payment(
    payment_data: PaymentInitRequest,
    user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Initialize a payment with Paystack or Flutterwave
    """
    from app.services.payment_service import paystack, flutterwave
    
    # Get subscription
    result = await db.execute(
        select(Subscription).where(Subscription.subscription_id == payment_data.subscription_id)
    )
    subscription = result.scalars().first()
    
    if not subscription:
        raise HTTPException(status_code=404, detail="Subscription not found")
    
    if subscription.tenant_id != user.tenant_id:
        raise HTTPException(status_code=403, detail="Not authorized to pay for this subscription")
    
    # Generate unique reference
    payment_reference = f"PAY-{subscription.subscription_id[:8]}-{uuid4().hex[:8].upper()}"
    
    # Create pending payment record
    payment = Payment(
        payment_id=str(uuid4()),
        subscription_id=subscription.subscription_id,
        tenant_id=subscription.tenant_id,
        amount=subscription.price_per_month,
        currency="USD",
        status="pending",
        payment_method=payment_data.provider,
        external_payment_id=payment_reference,
        description=f"Payment for {subscription.plan_name} plan"
    )
    
    db.add(payment)
    await db.commit()
    
    # Initialize payment with provider
    try:
        if payment_data.provider == "paystack":
            result = paystack.initialize_payment(
                email=user.email,
                amount=subscription.price_per_month,
                reference=payment_reference,
                callback_url=payment_data.callback_url,
                metadata={
                    "subscription_id": subscription.subscription_id,
                    "tenant_id": subscription.tenant_id,
                    "plan_name": subscription.plan_name
                }
            )
            
            return PaymentInitResponse(
                status="success",
                payment_url=result["authorization_url"],
                reference=payment_reference,
                provider="paystack"
            )
            
        elif payment_data.provider == "flutterwave":
            # Get user's full name
            customer_name = f"{user.email.split('@')[0]}"  # Use email prefix as name
            
            result = flutterwave.initialize_payment(
                email=user.email,
                amount=subscription.price_per_month,
                tx_ref=payment_reference,
                redirect_url=payment_data.callback_url,
                customer_name=customer_name,
                metadata={
                    "subscription_id": subscription.subscription_id,
                    "tenant_id": subscription.tenant_id,
                    "plan_name": subscription.plan_name
                }
            )
            
            return PaymentInitResponse(
                status="success",
                payment_url=result["payment_link"],
                reference=payment_reference,
                provider="flutterwave"
            )
        else:
            raise HTTPException(status_code=400, detail="Invalid payment provider")
            
    except Exception as e:
        # Update payment status to failed
        payment.status = "failed"
        payment.failure_reason = str(e)
        await db.commit()
        raise HTTPException(status_code=500, detail=f"Payment initialization failed: {str(e)}")

@router.post("/payment/verify")
async def verify_payment(
    verify_data: PaymentVerifyRequest,
    user: UserAccount = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Verify a payment with Paystack or Flutterwave
    """
    from app.services.payment_service import paystack, flutterwave
    
    # Find payment record
    result = await db.execute(
        select(Payment).where(Payment.external_payment_id == verify_data.reference)
    )
    payment = result.scalars().first()
    
    if not payment:
        raise HTTPException(status_code=404, detail="Payment not found")
    
    if payment.tenant_id != user.tenant_id:
        raise HTTPException(status_code=403, detail="Not authorized to verify this payment")
    
    # Verify with provider
    try:
        if verify_data.provider == "paystack":
            verification = paystack.verify_payment(verify_data.reference)
            
            if verification["verified"]:
                # Update payment status
                payment.status = "completed"
                payment.paid_at = datetime.utcnow()
                
                # Update subscription status
                subscription_result = await db.execute(
                    select(Subscription).where(Subscription.subscription_id == payment.subscription_id)
                )
                subscription = subscription_result.scalars().first()
                
                if subscription:
                    subscription.status = "active"
                    subscription.last_payment_date = datetime.utcnow()
                    subscription.current_period_start = datetime.utcnow()
                    subscription.current_period_end = datetime.utcnow() + timedelta(days=30)
                    subscription.next_billing_date = subscription.current_period_end
                
                await db.commit()
                
                return {
                    "status": "success",
                    "message": "Payment verified successfully",
                    "amount": verification["amount"],
                    "reference": verification["reference"]
                }
            else:
                payment.status = "failed"
                payment.failure_reason = "Payment verification failed"
                await db.commit()
                raise HTTPException(status_code=400, detail="Payment verification failed")
                
        elif verify_data.provider == "flutterwave":
            # For Flutterwave, we need the transaction ID
            # This should be passed from the callback
            verification = flutterwave.verify_payment(verify_data.reference)
            
            if verification["verified"]:
                payment.status = "completed"
                payment.paid_at = datetime.utcnow()
                
                # Update subscription
                subscription_result = await db.execute(
                    select(Subscription).where(Subscription.subscription_id == payment.subscription_id)
                )
                subscription = subscription_result.scalars().first()
                
                if subscription:
                    subscription.status = "active"
                    subscription.last_payment_date = datetime.utcnow()
                    subscription.current_period_start = datetime.utcnow()
                    subscription.current_period_end = datetime.utcnow() + timedelta(days=30)
                    subscription.next_billing_date = subscription.current_period_end
                
                await db.commit()
                
                return {
                    "status": "success",
                    "message": "Payment verified successfully",
                    "amount": verification["amount"],
                    "tx_ref": verification["tx_ref"]
                }
            else:
                payment.status = "failed"
                payment.failure_reason = "Payment verification failed"
                await db.commit()
                raise HTTPException(status_code=400, detail="Payment verification failed")
        else:
            raise HTTPException(status_code=400, detail="Invalid payment provider")
            
    except Exception as e:
        payment.status = "failed"
        payment.failure_reason = str(e)
        await db.commit()
        raise HTTPException(status_code=500, detail=f"Payment verification failed: {str(e)}")

# --- Webhook Endpoints ---

from fastapi import Request

@router.post("/webhooks/paystack")
async def paystack_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Handle Paystack webhook events"""
    from app.services.payment_service import paystack
    
    # Get signature
    signature = request.headers.get("x-paystack-signature", "")
    body = await request.body()
    
    # Verify signature
    if not paystack.verify_webhook_signature(body, signature):
        raise HTTPException(status_code=400, detail="Invalid signature")
    
    # Process event
    import json
    event = json.loads(body)
    
    if event.get("event") == "charge.success":
        reference = event["data"]["reference"]
        
        # Find and update payment
        result = await db.execute(
            select(Payment).where(Payment.external_payment_id == reference)
        )
        payment = result.scalars().first()
        
        if payment and payment.status == "pending":
            payment.status = "completed"
            payment.paid_at = datetime.utcnow()
            
            # Update subscription
            subscription_result = await db.execute(
                select(Subscription).where(Subscription.subscription_id == payment.subscription_id)
            )
            subscription = subscription_result.scalars().first()
            
            if subscription:
                subscription.status = "active"
                subscription.last_payment_date = datetime.utcnow()
            
            await db.commit()
    
    return {"status": "success"}

@router.post("/webhooks/flutterwave")
async def flutterwave_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Handle Flutterwave webhook events"""
    from app.services.payment_service import flutterwave
    
    # Get signature
    signature = request.headers.get("verif-hash", "")
    
    # Verify signature
    if not flutterwave.verify_webhook_signature(signature):
        raise HTTPException(status_code=400, detail="Invalid signature")
    
    # Process event
    import json
    body = await request.body()
    event = json.loads(body)
    
    if event.get("event") == "charge.completed":
        tx_ref = event["data"]["tx_ref"]
        
        # Find and update payment
        result = await db.execute(
            select(Payment).where(Payment.external_payment_id == tx_ref)
        )
        payment = result.scalars().first()
        
        if payment and payment.status == "pending":
            payment.status = "completed"
            payment.paid_at = datetime.utcnow()
            
            # Update subscription
            subscription_result = await db.execute(
                select(Subscription).where(Subscription.subscription_id == payment.subscription_id)
            )
            subscription = subscription_result.scalars().first()
            
            if subscription:
                subscription.status = "active"
                subscription.last_payment_date = datetime.utcnow()
            
            await db.commit()
    
    return {"status": "success"}
