from enum import Enum
from typing import Set, Dict

class Role(str, Enum):
    # --- I. CLIENT ORGANIZATION ROLES (Data Plane) ---
    ORG_OWNER = "ORG_OWNER"

    EXECUTIVE_BOARD = "EXECUTIVE_BOARD"
    FINANCIAL_LEAD = "FINANCIAL_LEAD"
    OPERATIONS_MANAGER = "OPERATIONS_MANAGER"
    RECONCILIATION_ANALYST = "RECONCILIATION_ANALYST"
    INVESTIGATION_ANALYST = "INVESTIGATION_ANALYST"
    COMPLIANCE_AUDIT_OFFICER = "COMPLIANCE_AUDIT_OFFICER"
    DATA_ANALYST = "DATA_ANALYST"
    INTEGRATION_ENGINEER = "INTEGRATION_ENGINEER"


    # --- II. CLIENT LIMITED / EXTERNAL ROLES ---
    EXTERNAL_AUDITOR = "EXTERNAL_AUDITOR"
    REGULATOR_OVERSIGHT = "REGULATOR_OVERSIGHT"

    # --- III. INSIGHT INTERNAL ROLES (Control Plane / ICC) ---
    INSIGHT_ADMIN = "INSIGHT_ADMIN"
    INSIGHT_OPERATOR = "INSIGHT_OPERATOR"
    INSIGHT_SECURITY = "INSIGHT_SECURITY"
    INSIGHT_AI_GOVERNOR = "INSIGHT_AI_GOVERNOR"
    INSIGHT_POLICY_CONTROLLER = "INSIGHT_POLICY_CONTROLLER"
    INSIGHT_SUPPORT = "INSIGHT_SUPPORT"

    # --- IV. SYSTEM / AUTOMATED ROLES ---
    SERVICE_IDENTITY = "SERVICE_IDENTITY"
    INGESTION_WORKER = "INGESTION_WORKER"
    AI_INFERENCE_WORKER = "AI_INFERENCE_WORKER"

# ... Permissions Enum remains the same ...

class Permission(str, Enum):
    # --- TENANT MANAGEMENT ---
    MANAGE_SUBSCRIPTION = "MANAGE_SUBSCRIPTION"
    MANAGE_TEAM_ROLES = "MANAGE_TEAM_ROLES"
    VIEW_FINANCIAL_DASHBOARD = "VIEW_FINANCIAL_DASHBOARD"
    
    # --- FINANCIAL OPS ---
    APPROVE_FINANCIALS = "APPROVE_FINANCIALS"
    VIEW_RECON_RESULTS = "VIEW_RECON_RESULTS"
    RESOLVE_EXCEPTIONS = "RESOLVE_EXCEPTIONS"
    CONFIGURE_SYSTEM = "CONFIGURE_SYSTEM"
    
    # --- OPERATIONS & INGESTION ---
    MANAGE_INGESTION = "MANAGE_INGESTION"
    VIEW_INGESTION_STATUS = "VIEW_INGESTION_STATUS"
    MANAGE_INTEGRATIONS = "MANAGE_INTEGRATIONS"

    # --- INVESTIGATION ---
    CREATE_CASE = "CREATE_CASE"
    ASSIGN_CASE = "ASSIGN_CASE"
    CLOSE_CASE = "CLOSE_CASE"
    VIEW_EVIDENCE = "VIEW_EVIDENCE"
    ANNOTATE_CASE = "ANNOTATE_CASE"

    # --- COMPLIANCE & AUDIT ---
    VIEW_AUDIT_LOGS = "VIEW_AUDIT_LOGS"
    EXPORT_AUDIT_DATA = "EXPORT_AUDIT_DATA"

    # --- DATA & INTELLIGENCE ---
    VIEW_ANALYTICS = "VIEW_ANALYTICS"
    ACCESS_CANONICAL_DATA = "ACCESS_CANONICAL_DATA"
    
    # --- CONTROL PLANE (INSIGHT INTERNAL) ---
    MANAGE_INFRASTRUCTURE = "MANAGE_INFRASTRUCTURE"
    PROVISION_TENANT = "PROVISION_TENANT"
    MANAGE_GLOBAL_POLICIES = "MANAGE_GLOBAL_POLICIES"
    APPROVE_MODEL_PROMOTION = "APPROVE_MODEL_PROMOTION"
    VIEW_SYSTEM_HEALTH = "VIEW_SYSTEM_HEALTH"
    HANDLE_SECURITY_INCIDENTS = "HANDLE_SECURITY_INCIDENTS"
    VIEW_ALL_TENANT_LOGS = "VIEW_ALL_TENANT_LOGS" 

    # --- SYSTEM ---
    SYSTEM_WRITE_RAW = "SYSTEM_WRITE_RAW"
    SYSTEM_WRITE_CANONICAL = "SYSTEM_WRITE_CANONICAL"

# Permission Sets
ROLE_PERMISSIONS: Dict[Role, Set[Permission]] = {
    # 1. ORG OWNER / ADMIN
    Role.ORG_OWNER: {
        # Tenant Management
        Permission.MANAGE_SUBSCRIPTION, Permission.MANAGE_TEAM_ROLES, 
        # Financial
        Permission.VIEW_FINANCIAL_DASHBOARD, Permission.VIEW_RECON_RESULTS, 
        Permission.APPROVE_FINANCIALS, Permission.RESOLVE_EXCEPTIONS,
        Permission.CONFIGURE_SYSTEM,
        # Operations
        Permission.MANAGE_INGESTION, Permission.VIEW_INGESTION_STATUS, 
        Permission.MANAGE_INTEGRATIONS,
        # Investigation
        Permission.CREATE_CASE, Permission.ASSIGN_CASE, Permission.CLOSE_CASE, 
        Permission.VIEW_EVIDENCE, Permission.ANNOTATE_CASE,
        # Compliance & Audit
        Permission.VIEW_AUDIT_LOGS, Permission.EXPORT_AUDIT_DATA,
        # Data
        Permission.VIEW_ANALYTICS, Permission.ACCESS_CANONICAL_DATA
    },


    


    # 2. EXECUTIVE BOARD
    Role.EXECUTIVE_BOARD: {
        Permission.VIEW_FINANCIAL_DASHBOARD, Permission.VIEW_ANALYTICS
    },





    # 5. FINANCIAL_LEAD
    Role.FINANCIAL_LEAD: {
        Permission.VIEW_FINANCIAL_DASHBOARD, Permission.VIEW_RECON_RESULTS, 
        Permission.APPROVE_FINANCIALS, Permission.RESOLVE_EXCEPTIONS,
        Permission.CONFIGURE_SYSTEM
    },

    # 6. OPERATIONS_MANAGER
    Role.OPERATIONS_MANAGER: {
        Permission.MANAGE_INGESTION, Permission.VIEW_INGESTION_STATUS, 
        Permission.ASSIGN_CASE, Permission.VIEW_ANALYTICS,
        Permission.CONFIGURE_SYSTEM
    },

    # 7. RECONCILIATION_ANALYST
    Role.RECONCILIATION_ANALYST: {
        Permission.VIEW_RECON_RESULTS, Permission.RESOLVE_EXCEPTIONS, 
        Permission.ANNOTATE_CASE,
        Permission.CONFIGURE_SYSTEM
    },
    


    # 6. INVESTIGATION ANALYST
    Role.INVESTIGATION_ANALYST: {
        Permission.CREATE_CASE, Permission.ANNOTATE_CASE, Permission.VIEW_EVIDENCE
    },

    # 7. COMPLIANCE & AUDIT OFFICER
    Role.COMPLIANCE_AUDIT_OFFICER: {
        Permission.VIEW_AUDIT_LOGS, Permission.EXPORT_AUDIT_DATA, Permission.VIEW_EVIDENCE
    },

    # 8. DATA ANALYST
    Role.DATA_ANALYST: {
        Permission.VIEW_ANALYTICS, Permission.ACCESS_CANONICAL_DATA
    },

    # 9. INTEGRATION ENGINEER
    Role.INTEGRATION_ENGINEER: {
        Permission.MANAGE_INTEGRATIONS, Permission.VIEW_INGESTION_STATUS
    },

    # 10. EXTERNAL AUDITOR
    Role.EXTERNAL_AUDITOR: {
        Permission.VIEW_AUDIT_LOGS, Permission.VIEW_EVIDENCE
    },

    # 11. REGULATOR / OVERSIGHT
    Role.REGULATOR_OVERSIGHT: {
        Permission.VIEW_FINANCIAL_DASHBOARD, Permission.VIEW_AUDIT_LOGS
    },

    # --- CONTROL PLANE ---
    Role.INSIGHT_ADMIN: {
        Permission.MANAGE_INFRASTRUCTURE, Permission.PROVISION_TENANT, Permission.VIEW_SYSTEM_HEALTH,
        Permission.CONFIGURE_SYSTEM
    },

    Role.INSIGHT_OPERATOR: {
        Permission.VIEW_SYSTEM_HEALTH, Permission.MANAGE_INGESTION
    },

    Role.INSIGHT_SECURITY: {
        Permission.HANDLE_SECURITY_INCIDENTS, Permission.VIEW_ALL_TENANT_LOGS, Permission.MANAGE_TEAM_ROLES
    },

    Role.INSIGHT_AI_GOVERNOR: {
        Permission.APPROVE_MODEL_PROMOTION, Permission.VIEW_ANALYTICS
    },

    Role.INSIGHT_POLICY_CONTROLLER: {
        Permission.MANAGE_GLOBAL_POLICIES
    },

    Role.INSIGHT_SUPPORT: {
        Permission.VIEW_SYSTEM_HEALTH, Permission.VIEW_INGESTION_STATUS
    },

    # --- SYSTEM ---
    Role.SERVICE_IDENTITY: {
         Permission.SYSTEM_WRITE_RAW, Permission.SYSTEM_WRITE_CANONICAL
    }
}

def get_role_permissions(role: str) -> Set[Permission]:
    """
    Returns the set of permissions for a given role.
    Handles legacy string mapping safely and normalized.
    """
    if not role:
        return set()

    try:
        # Normalize: "Financial Lead" -> "FINANCIAL_LEAD"
        normalized_role = role.upper().replace(" ", "_")
        
        # Try to match string to Enum
        try:
            role_enum = Role(normalized_role)
        except ValueError:
            # If strictly not found in Enum, try looking up in dict keys by string
            for key in ROLE_PERMISSIONS.keys():
                if key.value == normalized_role:
                    return ROLE_PERMISSIONS[key]
            return set()
            
        return ROLE_PERMISSIONS.get(role_enum, set())
    except Exception:
        return set()
