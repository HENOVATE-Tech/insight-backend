
## 1. Core Transaction Identity (Immutable)

Defines *one transaction, one truth*.

| Column                                                               |
| -------------------------------------------------------------------- |
| `transaction_id` (UUID)                                              |
| `reference` (external ref shown to customer)                         |
| `provider_reference` (bank/PSP ref)                                  |
| `transaction_type` (debit, credit, transfer, reversal, refund)       |
| `transaction_status` (initiated, pending, success, failed, reversed) |
| `transaction_purpose` (billpay, p2p, merchant, wallet_topup)         |

---

## 2. Financial Amounts (Ledger-Critical)

Used for **balance correctness**.

| Column                  |
| ----------------------- |
| `amount`                |
| `currency` (ISO-4217)   |
| `fee`                   |
| `vat`                   |
| `net_amount`            |
| `exchange_rate` (if FX) |
| `settlement_amount`     |

---

## 3. Wallet / Account Mapping

This is the **heart of fintech accounting**.

| Column                                     |
| ------------------------------------------ |
| `source_account_id`                        |
| `destination_account_id`                   |
| `source_account_type` (wallet, bank, card) |
| `destination_account_type`                 |
| `opening_balance`                          |
| `closing_balance`                          |
| `available_balance_after`                  |

---

## 4. User & KYC Context

Required for **AML, disputes, and audits**.

| Column                                 |
| -------------------------------------- |
| `user_id`                              |
| `customer_type` (individual, merchant) |
| `kyc_level`                            |
| `nin` / `bvn` (if applicable)          |
| `phone_number`                         |
| `email`                                |

---

## 5. Channel & Device Intelligence

Used for **fraud detection**.

| Column                             |
| ---------------------------------- |
| `channel` (mobile, web, ussd, api) |
| `device_id`                        |
| `ip_address`                       |
| `user_agent`                       |
| `geo_latitude`                     |
| `geo_longitude`                    |

---

## 6. Time & Lifecycle Tracking

Essential for **SLAs and investigations**.

| Column          |
| --------------- |
| `initiated_at`  |
| `authorized_at` |
| `completed_at`  |
| `reversed_at`   |
| `created_at`    |
| `updated_at`    |

---

## 7. Risk, Fraud & Compliance

Where regulators focus.

| Column                  |
| ----------------------- |
| `risk_score`            |
| `fraud_flag`            |
| `velocity_flag`         |
| `aml_flag`              |
| `sanction_check_status` |
| `compliance_status`     |

---

## 8. Settlement & Reconciliation

This separates **real fintechs from wallet apps**.

| Column                  |
| ----------------------- |
| `settlement_batch_id`   |
| `settlement_status`     |
| `settlement_date`       |
| `settlement_account`    |
| `reconciliation_status` |

---

## 9. Error, Exception & Dispute Handling

Critical for customer trust.

| Column              |
| ------------------- |
| `error_code`        |
| `error_message`     |
| `dispute_id`        |
| `chargeback_status` |
| `support_ticket_id` |

---

## 10. Audit & Integrity (Non-Optional at Scale)

Used in court, regulators, and acquisitions.

| Column            |
| ----------------- |
| `audit_action`    |
| `audit_actor`     |
| `audit_timestamp` |
| `data_hash`       |
| `previous_hash`   |

---

## Hard Truth (Correction)

If a **fintech system lacks**:

* opening & closing balances
* immutable transaction IDs
* reconciliation status
* audit hashes

Then **it is not a fintech** — it is a **payment UI sitting on someone else’s ledger**.

---

## Key Difference: Fintech vs GovTech Logs

* **Fintech** → balance accuracy, customer disputes, AML
* **GovTech** → revenue attribution, audit defense, public finance

GovTech **extends** fintech logs; it does not replace them.
