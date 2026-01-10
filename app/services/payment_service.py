"""
Payment Service for Paystack and Flutterwave Integration
Handles payment initialization, verification, and webhooks
"""

import os
import requests
import hmac
import hashlib
from typing import Dict, Optional
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

class PaystackService:
    """Paystack payment integration"""
    
    def __init__(self):
        self.secret_key = os.getenv("PAYSTACK_SECRET_KEY", "")
        self.public_key = os.getenv("PAYSTACK_PUBLIC_KEY", "")
        self.base_url = "https://api.paystack.co"
        
    def initialize_payment(
        self,
        email: str,
        amount: float,  # In USD
        reference: str,
        callback_url: str,
        metadata: Optional[Dict] = None
    ) -> Dict:
        """
        Initialize a payment transaction
        
        Args:
            email: Customer email
            amount: Amount in USD (will be converted to Naira)
            reference: Unique transaction reference
            callback_url: URL to redirect after payment
            metadata: Additional data to attach to transaction
            
        Returns:
            Dict with authorization_url and access_code
        """
        # Convert USD to Naira (approximate rate, should be dynamic in production)
        amount_in_kobo = int(amount * 1600 * 100)  # 1 USD ≈ 1600 NGN, in kobo
        
        url = f"{self.base_url}/transaction/initialize"
        headers = {
            "Authorization": f"Bearer {self.secret_key}",
            "Content-Type": "application/json"
        }
        
        payload = {
            "email": email,
            "amount": amount_in_kobo,
            "reference": reference,
            "callback_url": callback_url,
            "metadata": metadata or {},
            "currency": "NGN"
        }
        
        response = requests.post(url, json=payload, headers=headers)
        response.raise_for_status()
        
        data = response.json()
        if data.get("status"):
            return {
                "status": "success",
                "authorization_url": data["data"]["authorization_url"],
                "access_code": data["data"]["access_code"],
                "reference": data["data"]["reference"]
            }
        else:
            raise Exception(f"Paystack initialization failed: {data.get('message')}")
    
    def verify_payment(self, reference: str) -> Dict:
        """
        Verify a payment transaction
        
        Args:
            reference: Transaction reference
            
        Returns:
            Dict with payment status and details
        """
        url = f"{self.base_url}/transaction/verify/{reference}"
        headers = {
            "Authorization": f"Bearer {self.secret_key}"
        }
        
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        
        data = response.json()
        if data.get("status"):
            transaction = data["data"]
            return {
                "status": "success",
                "verified": transaction["status"] == "success",
                "amount": transaction["amount"] / 100,  # Convert from kobo
                "currency": transaction["currency"],
                "reference": transaction["reference"],
                "paid_at": transaction.get("paid_at"),
                "customer_email": transaction["customer"]["email"]
            }
        else:
            raise Exception(f"Paystack verification failed: {data.get('message')}")
    
    def verify_webhook_signature(self, payload: bytes, signature: str) -> bool:
        """
        Verify webhook signature from Paystack
        
        Args:
            payload: Raw request body
            signature: X-Paystack-Signature header value
            
        Returns:
            True if signature is valid
        """
        computed_signature = hmac.new(
            self.secret_key.encode('utf-8'),
            payload,
            hashlib.sha512
        ).hexdigest()
        
        return hmac.compare_digest(computed_signature, signature)


class FlutterwaveService:
    """Flutterwave payment integration"""
    
    def __init__(self):
        self.secret_key = os.getenv("FLUTTERWAVE_SECRET_KEY", "")
        self.public_key = os.getenv("FLUTTERWAVE_PUBLIC_KEY", "")
        self.encryption_key = os.getenv("FLUTTERWAVE_ENCRYPTION_KEY", "")
        self.base_url = "https://api.flutterwave.com/v3"
        
    def initialize_payment(
        self,
        email: str,
        amount: float,  # In USD
        tx_ref: str,
        redirect_url: str,
        customer_name: str,
        metadata: Optional[Dict] = None
    ) -> Dict:
        """
        Initialize a payment transaction
        
        Args:
            email: Customer email
            amount: Amount in USD
            tx_ref: Unique transaction reference
            redirect_url: URL to redirect after payment
            customer_name: Customer's name
            metadata: Additional data to attach to transaction
            
        Returns:
            Dict with payment link
        """
        url = f"{self.base_url}/payments"
        headers = {
            "Authorization": f"Bearer {self.secret_key}",
            "Content-Type": "application/json"
        }
        
        payload = {
            "tx_ref": tx_ref,
            "amount": amount,
            "currency": "USD",  # Flutterwave supports USD directly
            "redirect_url": redirect_url,
            "payment_options": "card,banktransfer,ussd",
            "customer": {
                "email": email,
                "name": customer_name
            },
            "customizations": {
                "title": "Henovate Insight Subscription",
                "description": "Payment for subscription plan",
                "logo": "https://your-logo-url.com/logo.png"
            },
            "meta": metadata or {}
        }
        
        response = requests.post(url, json=payload, headers=headers)
        response.raise_for_status()
        
        data = response.json()
        if data.get("status") == "success":
            return {
                "status": "success",
                "payment_link": data["data"]["link"],
                "tx_ref": tx_ref
            }
        else:
            raise Exception(f"Flutterwave initialization failed: {data.get('message')}")
    
    def verify_payment(self, transaction_id: str) -> Dict:
        """
        Verify a payment transaction
        
        Args:
            transaction_id: Transaction ID from Flutterwave
            
        Returns:
            Dict with payment status and details
        """
        url = f"{self.base_url}/transactions/{transaction_id}/verify"
        headers = {
            "Authorization": f"Bearer {self.secret_key}"
        }
        
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        
        data = response.json()
        if data.get("status") == "success":
            transaction = data["data"]
            return {
                "status": "success",
                "verified": transaction["status"] == "successful",
                "amount": transaction["amount"],
                "currency": transaction["currency"],
                "tx_ref": transaction["tx_ref"],
                "transaction_id": transaction["id"],
                "charged_amount": transaction["charged_amount"],
                "customer_email": transaction["customer"]["email"]
            }
        else:
            raise Exception(f"Flutterwave verification failed: {data.get('message')}")
    
    def verify_webhook_signature(self, signature: str) -> bool:
        """
        Verify webhook signature from Flutterwave
        
        Args:
            signature: verif-hash header value
            
        Returns:
            True if signature is valid
        """
        return signature == self.secret_key


# Singleton instances
paystack = PaystackService()
flutterwave = FlutterwaveService()
