
from typing import List, Tuple
from domains.ingestion_file.schemas import RawTransaction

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
        
        # 1. Zero/Negative Value Filter
        if txn.amount_major <= 0:
            return False, "ZERO_OR_NEGATIVE_VALUE"
            
        # 2. Test Data Detection
        payload_str = str(txn.raw_payload).upper()
        for kw in cls.BLACKLISTED_KEYWORDS:
            if kw in payload_str:
                return False, f"BLACKLISTED_KEYWORD_{kw}"
                
        # 3. Micro-transaction Noise (Optional threshold)
        if txn.amount_major < 0.1: # Less than 10 kobo
            return False, "MICRO_TRANSACTION_NOISE"
            
        # 4. Entity Sanity
        if txn.sender_id == txn.receiver_id:
            # While valid in some banking cases, in many insight projects 
            # circular self-transfers are just noise or reconciliation errors
            # return False, "CIRCULAR_SELF_TRANSFER"
             pass

        # 5. Integrity Check
        if txn.quality_score < 0.4:
            return False, "CRITICALLY_LOW_QUALITY"

        return True, "ALLOWED"
