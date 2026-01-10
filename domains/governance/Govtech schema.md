
## 1. Core Transaction Identity (Non-Negotiable)

These fields uniquely define *what happened*.

| Column                | Purpose                                          |
| --------------------- | ------------------------------------------------ |
| `transaction_id`      | System-generated immutable UUID                  |
| `external_reference`  | Bank / POS / PSP reference                       |
| `transaction_type`    | Payment, reversal, adjustment, refund            |
| `transaction_status`  | Initiated, Pending, Successful, Failed, Reversed |
| `transaction_channel` | POS, Web, USSD, Mobile App, Bank Branch          |
| `initiating_system`   | IRMS, HIMS, Transport, Licensing                 |
| `transaction_version` | Schema or workflow version                       |

---

## 2. Financial & Monetary Fields (Audit-Critical)

This is where leakages are proven or disproven.

| Column              | Purpose                           |
| ------------------- | --------------------------------- |
| `gross_amount`      | Amount paid by citizen            |
| `net_amount`        | Amount credited after fees        |
| `currency_code`     | ISO-4217 (NGN)                    |
| `fee_amount`        | PSP / platform charges            |
| `tax_amount`        | VAT or statutory tax              |
| `discount_amount`   | Approved waivers                  |
| `settlement_amount` | Amount settled to TSA / MDA       |
| `settlement_status` | Pending, Settled, Failed          |
| `settlement_date`   | When funds hit government account |

---

## 3. Payer / Citizen / Business Identity

Enables traceability and fraud control.

| Column            | Purpose                                  |
| ----------------- | ---------------------------------------- |
| `payer_type`      | Individual / Business                    |
| `payer_id`        | Internal citizen/business ID             |
| `nin`             | National Identity Number (if individual) |
| `bvn`             | Bank Verification Number                 |
| `business_reg_no` | CAC number                               |
| `phone_number`    | Registered contact                       |
| `email_address`   | Optional                                 |

---

## 4. MDA & Revenue Mapping (Governance Backbone)

This is where **government value** lives.

| Column                | Purpose                       |
| --------------------- | ----------------------------- |
| `mda_id`              | Ministry/Department/Agency ID |
| `mda_name`            | Human-readable MDA            |
| `revenue_head_code`   | Official revenue code         |
| `revenue_head_name`   | Description                   |
| `sub_revenue_code`    | Granular classification       |
| `collection_point_id` | Market, hospital, office      |
| `collector_id`        | Staff / device / agent ID     |

---

## 5. Channel, Device & Location Intelligence

Used for anomaly detection and field audits.

| Column              | Purpose                |
| ------------------- | ---------------------- |
| `payment_provider`  | Bank / PSP / Switch    |
| `pos_terminal_id`   | POS identifier         |
| `device_id`         | Mobile or terminal ID  |
| `ip_address`        | Source IP              |
| `geo_latitude`      | Location coordinate    |
| `geo_longitude`     | Location coordinate    |
| `location_accuracy` | GPS accuracy in meters |

---

## 6. Time, Lifecycle & Control Fields

Without this, **no audit passes**.

| Column          | Purpose                |
| --------------- | ---------------------- |
| `initiated_at`  | Transaction start time |
| `authorized_at` | Approval time          |
| `completed_at`  | Completion time        |
| `reversed_at`   | Reversal time          |
| `business_date` | Accounting date        |
| `created_at`    | DB insert time         |
| `updated_at`    | Last modification time |

---

## 7. Compliance, Risk & Exception Tracking

This separates **GovTech** from ordinary fintech.

| Column                 | Purpose                      |
| ---------------------- | ---------------------------- |
| `risk_score`           | System-generated risk index  |
| `fraud_flag`           | Yes / No                     |
| `exception_code`       | Error classification         |
| `exception_reason`     | Human-readable explanation   |
| `manual_override_flag` | Indicates human intervention |
| `override_by`          | Authorized officer ID        |
| `override_reason`      | Justification                |

---

## 8. Audit Trail & Legal Evidence

Mandatory for EFCC, ICPC, Auditor-General.

| Column                    | Purpose                      |
| ------------------------- | ---------------------------- |
| `audit_hash`              | Cryptographic integrity hash |
| `previous_audit_hash`     | Chain-of-custody             |
| `audit_action`            | Create, Update, Reverse      |
| `audit_actor`             | System/User                  |
| `audit_timestamp`         | When action occurred         |
| `supporting_document_url` | Receipt, permit, invoice     |

---

## 9. Analytics & Reporting Enhancers (Optional but Strategic)

Used by governors and commissioners.

| Column                   | Purpose                      |
| ------------------------ | ---------------------------- |
| `revenue_category`       | Tax, Fee, Fine               |
| `sector`                 | Health, Transport, Education |
| `collection_shift`       | Morning/Afternoon/Night      |
| `collection_pattern_tag` | Normal / Anomalous           |
| `policy_program_id`      | Program linkage              |

---

## Executive Correction (Important)

If a “GovTech system” **does not log at least 70% of these fields**, it is:

* Not audit-ready
* Not fraud-resilient
* Not suitable for state-level deployment

Such systems fail under forensic scrutiny.
