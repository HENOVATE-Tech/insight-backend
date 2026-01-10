

## 1. Commercial Bank Core Banking Transaction Log

This is the **system of record** inside a bank.

### A. Transaction Identity & Classification

| Column                                           |
| ------------------------------------------------ |
| `transaction_id` (UUID)                          |
| `bank_reference`                                 |
| `transaction_code` (ISO / internal code)         |
| `transaction_type` (debit, credit, transfer)     |
| `transaction_status` (posted, reversed, pending) |
| `posting_type` (online, batch, backdated)        |

---

### B. Account & Ledger Mapping (Double-Entry)

| Column                    |
| ------------------------- |
| `debit_account_no`        |
| `credit_account_no`       |
| `debit_gl_account`        |
| `credit_gl_account`       |
| `opening_balance`         |
| `closing_balance`         |
| `ledger_balance_after`    |
| `available_balance_after` |

> **Non-negotiable:** Every transaction **must hit at least two GLs**.

---

### C. Financial Values

| Column               |
| -------------------- |
| `transaction_amount` |
| `currency_code`      |
| `exchange_rate`      |
| `fee_amount`         |
| `vat_amount`         |
| `net_amount`         |

---

### D. Party & Instrument Data

| Column                                      |
| ------------------------------------------- |
| `customer_id`                               |
| `payer_name`                                |
| `beneficiary_name`                          |
| `instrument_type` (cash, cheque, EFT, RTGS) |
| `instrument_reference`                      |

---

### E. Time & Control

| Column                |
| --------------------- |
| `transaction_date`    |
| `value_date`          |
| `posting_date`        |
| `created_at`          |
| `authorized_by`       |
| `authorization_level` |

---

## 2. Inter-Bank Transaction Schema (NIBSS / Switch Layer)

This is where **banks talk to banks**.

### A. Network & Routing

| Column                           |
| -------------------------------- |
| `network_transaction_id`         |
| `sending_bank_code`              |
| `receiving_bank_code`            |
| `switch_id`                      |
| `channel` (NIP, RTGS, ACH, Card) |

---

### B. Settlement & Clearing

| Column                |
| --------------------- |
| `clearing_cycle`      |
| `settlement_batch_id` |
| `settlement_status`   |
| `settlement_date`     |
| `settlement_amount`   |

---

### C. Message Integrity (ISO-8583 / ISO-20022)

| Column                       |
| ---------------------------- |
| `message_type_indicator`     |
| `processing_code`            |
| `response_code`              |
| `retrieval_reference_number` |
| `trace_audit_number`         |

---

### D. Exception Handling

| Column              |
| ------------------- |
| `reversal_flag`     |
| `timeout_flag`      |
| `duplicate_flag`    |
| `dispute_reference` |

---

## 3. Central Bank (Regulatory & Settlement Ledger)

Used by the Central Bank of Nigeria for **systemic oversight**.

### A. Bank-Level Positions

| Column               |
| -------------------- |
| `bank_code`          |
| `tcu_account_no`     |
| `opening_position`   |
| `closing_position`   |
| `intraday_liquidity` |

---

### B. Settlement Finality (RTGS / T24-Style)

| Column              |
| ------------------- |
| `rtgs_reference`    |
| `settlement_window` |
| `finality_flag`     |
| `irrevocable_at`    |

---

### C. Regulatory Monitoring

| Column                  |
| ----------------------- |
| `exposure_limit`        |
| `breach_flag`           |
| `liquidity_ratio_after` |
| `capital_impact_flag`   |

---

## 4. Compliance, Risk & AML (Cross-Layer)

Shared across **banks, switches, and CBN**.

| Column                        |
| ----------------------------- |
| `aml_score`                   |
| `sanction_screening_result`   |
| `pep_flag`                    |
| `suspicious_transaction_flag` |
| `regulatory_report_id`        |

---

## 5. Audit & Legal Evidence (Immutable)

This is what survives **court cases and regulatory probes**.

| Column            |
| ----------------- |
| `audit_hash`      |
| `previous_hash`   |
| `audit_action`    |
| `audit_actor`     |
| `audit_timestamp` |

---

## Key Structural Truth (Correction)

If a system:

* Does **not** implement **double-entry ledgering**
* Does **not** separate **clearing vs settlement**
* Does **not** track **value date vs posting date**
* Does **not** maintain **immutable audit hashes**

👉 It **cannot legally function as a bank or inter-bank system**, regardless of UI sophistication.

---

## How the Layers Relate (Very Important)

* **Bank Core** → customer truth & balances
* **Inter-Bank (NIBSS)** → routing & clearing
* **CBN** → settlement finality & systemic risk


