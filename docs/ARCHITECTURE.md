# INSIGHT: Comprehensive Technical Architecture Specification

> **Version:** 1.0.2  
> **Status:** Production Ready  
> **Classification:** Technical Design Document  

---

## 1. Architectural Philosophy & Patterns

INSIGHT is engineered as an **Event-Driven Modular Monolith** using **Domain-Driven Design (DDD)** principles. This architecture was chosen to balance the distinct requirements of high-volume ingestion, deterministic financial reconciliation, and probabilistic anomaly detection.

### Core Design Principles
1.  **Strict Separation of Concerns (SoC):** The system is divided into "Domains" (Ingestion, Intelligence, Reconciliation). A domain cannot directly modify another domain's data; it must use defined Service Interfaces or emit Events.
2.  **Deterministic vs. Probabilistic Separation:** 
    *   **Financial Logic (Settlement)** is pure, rule-based code. **Zero AI hallucination risk.**
    *   **Advisory Logic (Fraud Detection)** is Machine Learning based.
3.  **Tenant Isolation:** Logic is multi-tenant by default. Every database query automatically applies a `tenant_id` filter via a global Dependency Injection interceptor to preventing data leaks.

---

## 2. System Topology: Layer-by-Layer Deep Dive

### Layer 1: The Gateway (Security & Traffic)
*   **Technologies:** Nginx (Reverse Proxy), WAF (Web Application Firewall).
*   **Responsibilities:**
    *   **SSL Termination:** Decrypts HTTPS traffic.
    *   **Rate Limiting:** Protects backend from DDoS (token bucket algorithm).
    *   **CORS Policies:** Restricts browser access to authorized frontend domains.

### Layer 2: The Application Core (FastAPI)
The API layer is "thin". It does not contain business logic.
*   **Request Lifecycle:**
    1.  **Middleware:** Prometheus (Metrics) -> Correlation ID (Tracing) -> Rate Limit Check.
    2.  **Auth Dependency:** Validates JWT, extracts `user_id` & `tenant_id`.
    3.  **Validation:** Pydantic V2 ensures incoming JSON matches strict schemas *before* usage.
    4.  **Router:** Delegates processing to the appropriate Domain Service.

### Layer 3: The Domain Modules (The "Brains")

#### A. Ingestion Domain (`domains/ingestion`)
*   **Goal:** Transform chaotic raw data into strict `CanonicalTransaction` rows.
*   **Architecture: ELT (Extract-Load-Transform)**
    1.  **Adapter Factory:** Detects input type (Rest API, PDF, Excel, SWIFT MT940).
    2.  **Raw Loading:** Dumps data immediately to a raw staging table (Audit trail of "what we received").
    3.  **Async Processing (Celery):**
        *   **Sanitizer:** Cleans whitespace, standardizes dates (ISO8601), normalizes currency codes.
        *   **Mapper:** transform proprietary fields (e.g., "Cust_Ref_1") into canonical fields ("reference_id").
    4.  **Schema Drift Detection:** Compares incoming structure vs. expected schema. If > 10% drift, halts and alerts human.

#### B. Reconciliation Domain (`domains/reconciliation`)
*   **Goal:** Prove that Ledger A == Ledger B.
*   **Type:** **Deterministic Engine (Regulator-Safe).**
*   **Components:**
    *   **Blocking Engine:** Optimization step. Groups transactions that are "candidates" (e.g., close in time, same currency) to avoid O(n^2) comparisons.
    *   **Rules Engine:** Executes Boolean logic chains:
        *   `Rule 1`: Match if `Amount` is exact AND `RefID` matches.
        *   `Rule 2` (Fuzzy): Match if `Amount` is exact AND `Date` is within ±24 hours.
    *   **Lock Manager:** Uses Redis Distributed Locks to ensure a transaction isn't matched twice simultaneously.

#### C. Intelligence Domain (`domains/intelligence`)
*   **Goal:** Detect financial crime and operational errors.
*   **Type:** **Probabilistic Mesh (ML).**
*   **Components:**
    *   **Profiling Service:** Maintains running statistics for every Entity (Account/Vendor).
        *   *Metrics:* Avg Transaction Size, Weekend Activity Ratio, Geo-velocity.
    *   **Anomaly Detection (Unsupervised):**
        *   Uses **Isolation Forests** to score new transactions against the entity's profile.
        *   If `AnomalyScore > Threshold` -> Raise `InvestigationCase`.

#### D. Governance Domain (`domains/governance`)
*   **Goal:** Identity, Access, and Audit.
*   **Key Feature: Immutable Audit Log.**
    *   Every write operation (POST/PUT/DELETE) triggers a side-effect that writes to the `audit_logs` table.
    *   Log includes: `Who`, `When`, `What Changed` (Old Value / New Value Delta), and `Why`.

---

## 3. Data Architecture & Persistence

### Primary Database: PostgreSQL
We utilize a **Shared Database, Shared Schema** multi-tenancy model for cost efficiency and ease of migration, reinforced by Row-Level Security (RLS) patterns in the application.

*   **Key Tables:**
    *   `tenants`: Root config.
    *   `users`: Auth credentials.
    *   `canonical_transactions`: The massive central ledger. Heavily indexed on `(tenant_id, transaction_date)`.
    *   `audit_logs`: Partitioned by Month.

### Caching & Messaging: Redis
*   **Session Store:** Stores short-lived User Sessions and Refresh Tokens.
*   **Message Broker (Celery):**
    *   `queue_high_priority`: Real-time API ingestion.
    *   `queue_background`: Weekly PDF report generation, Historical replay.
*   **Distributed Locking:** Prevents race conditions during financial settlement.

---

## 4. Scalability Strategy

1.  **Stateless Compute:** The FastAPI Core and Celery Workers are stateless. We can vertically scale (larger generic nodes) or horizontally scale (Kubernetes pods) based on CPU load.
2.  **Database Partitioning:**
    *   High-volume tables (`transactions`, `logs`) are partitioned by discrete time chunks (Monthly).
    *   This keeps index sizes manageable and allows efficient archiving of old data.
3.  **Read Replicas:** Reporting and Dashboard queries can be routed to a Read-Only Postgres Replica to avoid locking the Writer for transactional processing.

---

## 5. Failure Modes & Reliability

*   **Ingestion Failure:** If a row fails parsing, it is not discarded. It is moved to a `QuarantineTable` with an error code. Users can fix it in the UI and "Replay".
*   **Service Crash:** Celery uses `acks_late`. If a worker crashes mid-task, the broker redelivers the message to another worker.
*   **External API Outage:** Circuit Breaker pattern prevents the system from hanging if a Bank API goes down.

---

## 6. Development Stack Summary

| Component | Technology | Reasoning |
| :--- | :--- | :--- |
| **Language** | Python 3.10+ | Dominant in Data/AI, extensive financial libraries. |
| **Web Framework** | FastAPI | High perf (Starlette), auto-documentation (Swagger). |
| **ORM** | SQLAlchemy (Async) | Mature, robust SQL generation, prevents injection. |
| **Task Queue** | Celery | Industry standard for Python background distributed processing. |
| **DB** | PostgreSQL 15+ | JSONB support, Partitioning, Reliability. |
| **AI/ML** | Scikit-Learn | Efficient, explainable algorithms (Isolation Forest). |
