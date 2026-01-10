from typing import List, Tuple
from app.ingestion.schemas.transaction import RawTransaction

class IngestionGatekeeper:
    """
    The Filter.
    Ensures 'the right data' enters the system by filtering out noise, 
    test data, and irrelevant entries.
    """

    BLACKLISTED_KEYWORDS = ['TEST', 'DUMMY', 'VOID', 'CANCELLED', 'INTERNAL_TRANSFER']
    
    @classmethod
    def should_allow(cls, txn: RawTransaction) -> Tuple[bool, str]:
        """
        Determines if a transaction is 'worthy' of being processed.
        Returns (Allowed, Reason)
        """
        
        try:
            with open("debug_ingest.txt", "a") as f:
                f.write(f"GK Check: Amount={txn.amount_major}, Mode={txn.ingestion_mode}, Qual={txn.quality_score}\n")
        except: pass

        # 1. Zero/Negative Value Filter
        if txn.amount_major <= 0:
            # Relaxed for API/Pull events (e.g. System Logs, Status Checks)
            if txn.ingestion_mode not in ["PULL", "API", "WEBHOOK"]:
                 try:
                    with open("debug_ingest.txt", "a") as f: f.write("GK Fail: Zero/Neg\n")
                 except: pass
                 return False, "ZERO_OR_NEGATIVE_VALUE"
            
        # 2. Test Data Detection
        # Relax for API modes (Users often connect Test Mode gateways)
        if txn.ingestion_mode not in ["API", "PULL", "WEBHOOK", "PAYSTACK", "FLUTTERWAVE"]:
            payload_str = str(txn.raw_payload or "").upper()
            for kw in cls.BLACKLISTED_KEYWORDS:
                if kw in payload_str:
                    return False, f"BLACKLISTED_KEYWORD_{kw}"
                
        # 3. Micro-transaction Noise (Optional threshold)
        if 0 < txn.amount_major < 0.1: # Strictly tiny positive amounts
            try:
                with open("debug_ingest.txt", "a") as f: f.write(f"GK Fail: Micro Noise ({txn.amount_major})\n")
            except: pass
            return False, "MICRO_TRANSACTION_NOISE"
            
        # 4. Entity Sanity
        if txn.sender_id == txn.receiver_id:
            # While valid in some banking cases, in many insight projects 
            # circular self-transfers are just noise or reconciliation errors
            
            # Relax for API/Logs where 'System -> System' is common
            if txn.ingestion_mode not in ["API", "PULL", "WEBHOOK", "REST"]:
                 return False, "CIRCULAR_SELF_TRANSFER"

        # 5. Integrity Check
        if txn.quality_score < 0.4:
            try:
                with open("debug_ingest.txt", "a") as f: f.write(f"GK Fail: Quality {txn.quality_score}\n")
            except: pass
            return False, "CRITICALLY_LOW_QUALITY"

        return True, "ALLOWED"
