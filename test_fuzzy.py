import re

DATE_HINTS = ['date', 'time', 'timestamp', 'val_date', 'value_date', 'created_at', 'tran_date', 'occurred_at', 'period', 'timestamp_utc']
keys = ['Transaction Reference', 'Payment Provider', 'Transaction Date', 'Payer Name']

def fuzzy_find(keys, hints):
    keys_lower = [k.lower() for k in keys]
    
    # 1. Exact Match
    for h in hints:
        if h in keys_lower:
            return keys[keys_lower.index(h)]
            
    # 2. Word Boundary Match
    for h in hints:
        if len(h) < 3: continue
        pattern = re.compile(rf'\b{re.escape(h)}\b|\b{re.escape(h)}_|_{re.escape(h)}\b', re.IGNORECASE)
        for k in keys:
            if pattern.search(k):
                return k
                
    # 3. Substring
    for h in hints:
        if len(h) < 4: continue
        for k in keys:
            if h in k.lower():
                return k
    return None

print(f"Result for Transaction Date: {fuzzy_find(keys, DATE_HINTS)}")

# Test with what seems to be in the User's file
keys_2 = ['Transaction Reference', 'Payment Provider', 'Transaction Date', 'Payer Name', 'Abia Tax ID', 'Revenue Head', 'Revenue Code', 'MDA', 'MDA Name', 'LGA', 'Amount (NGN)', 'Payment Channel', 'Bank', 'Status']
print(f"Result for keys_2: {fuzzy_find(keys_2, DATE_HINTS)}")
