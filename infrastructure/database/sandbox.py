import re

TENANT_ISOLATED_TABLES = [
    "system_data_logs", "canonical_transactions", "anomaly_events", 
    "recon_matches", "aml_screening_hits", "aml_risk_profiles"
]

def apply_tenancy_sandbox(query_raw: str) -> str:
    """
    Wraps a query with isolation CTEs to enforce multi-tenancy at the DB level.
    Expects :tid parameter to be passed at execution.
    """
    q_upper = query_raw.upper().strip()
    
    # Detect Database Dialect for Schema Qualification
    import os
    db_url = os.getenv("DATABASE_URL", "")
    is_sqlite = "sqlite" in db_url
    
    schema_prefix = "main." if is_sqlite else ""
    
    # Build isolation CTEs
    isolation_prefix = "WITH "
    ctes = []
    for table in TENANT_ISOLATED_TABLES:
        ctes.append(f"{table} AS (SELECT * FROM {schema_prefix}{table} WHERE tenant_id = :tid)")
    
    isolation_sql = isolation_prefix + ", ".join(ctes) + " "
    
    # Merge with user query
    final_query = query_raw.rstrip(';')
    
    if q_upper.startswith("WITH"):
        # If user has WITH, we append ours and comma-link them
        # User: WITH a AS (...) SELECT ...
        # Result: WITH sys_logs AS (...), a AS (...) SELECT ...
        final_query = isolation_sql + ", " + query_raw[5:].strip()
    else:
        final_query = isolation_sql + "\n" + final_query
        
    return final_query
