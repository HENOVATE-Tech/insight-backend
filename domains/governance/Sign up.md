# POST-SIGNUP → DASHBOARD FLOW (ENTERPRISE-GRADE)

## 0️⃣ Signup (Entry Point)

**Purpose:** Account creation.

**User Actions**

* Enter email / phone
* Set password
* Submit signup form

**System Actions**

* Create user record (unverified)
* Generate verification token

➡️ **Redirect to Verification**

---

## 1️⃣ Account Verification & Security Gate

**Purpose:** Trust, security, and compliance.

**Screens**

* OTP / email verification
* Password strength confirmation
* Device fingerprint (silent)

**System Actions**

* Mark user as verified
* Initialize security profile
* Enable session

➡️ **Redirect to Welcome**

---

## 2️⃣ Welcome & Value Positioning

**Purpose:** Align user expectations.

**Screens**

* Welcome screen (personalized)
* 2–3 slide value explanation:

  * What the platform does
  * Problems it solves
  * What success looks like

**System Actions**

* Log onboarding start
* Track engagement

➡️ **Redirect to Use-Case Selection**

---

## 3️⃣ Account Type & Use-Case Selection

**Purpose:** Contextualize experience.

**Screens**

* Account type:

  * Individual
  * Business
  * Government / Enterprise
* Primary use-case:

  * Revenue intelligence
  * Data analytics
  * Payments
  * Compliance
  * AI insight

**System Actions**

* Assign onboarding path
* Tag tenant intent
* Pre-configure default modules

➡️ **Redirect to Pricing**

---

## 4️⃣ Pricing & Plan Selection  **(DECISION GATE)**

**Purpose:** Monetization + qualification.

**Screens**

* Contextual pricing page
* 3 plan tiers:

  * Starter (Free)
  * Professional
  * Enterprise
* Feature outcomes per plan
* CTA per plan

**User Actions**

* Select plan

**System Actions**

* Apply plan metadata
* Initialize billing logic

### Branch Logic

* **Starter** → Skip payment
* **Paid** → Go to payment setup
* **Enterprise** → Lead / sales flow

➡️ **Redirect to Profile Setup**

---

## 5️⃣ Profile & Organization Setup

**Purpose:** Operational identity.

**Screens**

* Personal profile:

  * Name
  * Role
* Organization / tenant setup:

  * Organization name
  * Industry
  * Team size
  * Logo (optional)

**System Actions**

* Create tenant
* Assign roles & permissions
* Bind plan to tenant

➡️ **Redirect to Compliance**

---

## 6️⃣ Compliance & Consent

**Purpose:** Legal and data governance.

**Screens**

* Terms & Conditions
* Privacy Policy
* Data usage consent
* Optional: KYC/KYB (deferred allowed)

**System Actions**

* Store consent records
* Flag compliance status

➡️ **Redirect to Feature Configuration**

---

## 8️⃣ First Data Connection / Action

**Purpose:** Time-to-value.

**Screens**

* Connect first data source:

  * Upload file
  * Connect API
  * Manual entry
  * Load sample data (optional)

**System Actions**

* Validate data
* Start ingestion
* Trigger initial processing

➡️ **Redirect to Walkthrough**

---

## 9️⃣ Guided Walkthrough (Contextual)

**Purpose:** Adoption acceleration.

**Screens**

* In-app overlays:

  * Navigation
  * Key metrics
  * Primary CTAs
* Skip option available

**System Actions**

* Track completion
* Log friction points

➡️ **Redirect to Activation Screen**

---

## 🔟 Activation Confirmation

**Purpose:** Psychological closure.

**Screen**

* “You’re all set” summary:

  * Setup completed (100%)
  * Next best actions (3 max)
  * Help / support links

**System Actions**

* Mark onboarding complete
* Enable full dashboard access

➡️ **Redirect to Main Dashboard**

---

## 1️⃣1️⃣ Main Dashboard (Operational State)

**Purpose:** Execution.

**User Sees**

* Contextual widgets
* Live or sample data
* Usage indicators
* Upgrade prompts (if free)

**System State**

* Tenant active
* Billing active
* Usage metering running
* AI models engaged

---



