# 05. Data model

Planned model. No tables exist yet.

## 1. Operational model (PostgreSQL `oltp`)

Normalised, so each fact is stored once.

```mermaid
erDiagram
    FACILITY ||--o{ CLAIM : submits
    PATIENT ||--o{ CLAIM : has
    PAYER ||--o{ CLAIM : adjudicates
    PROVIDER ||--o{ CLAIM : bills
    CLAIM ||--|{ CLAIM_LINE : contains
    CLAIM ||--o{ CLAIM_DIAGNOSIS : records
    CLAIM ||--o{ CLAIM_STATUS_HISTORY : moves_through

    CLAIM {
        string facility_code PK
        string claim_number PK
        int claim_version PK
        string patient_id FK
        string payer_id FK
        string provider_id FK
        date service_date
        date submitted_date
        decimal total_charge
        string status
        timestamp updated_at
    }
    CLAIM_LINE {
        string facility_code PK
        string claim_number PK
        int claim_version PK
        int line_number PK
        string procedure_code
        int units
        decimal charge_amount
    }
```

## 2. Document model (MongoDB `payer_responses`)

```json
{
  "_id": "SYN-RESP-000001",
  "payer_id": "SYN-PAY-03",
  "claim_key": {"facility_code": "HSP02", "claim_number": "SYN-CLM-000042", "claim_version": 1},
  "received_at": "2027-01-15T10:22:00Z",
  "outcome": "denied",
  "details": {"reason_code": "SYN-DR-07", "note": "shape varies by payer"}
}
```

Fixed fields are indexed; `details` is flexible.

## 3. Silver entities

`claim`, `claim_line`, `claim_diagnosis`, `patient`, `provider`, `payer`, `facility`, `claim_event`, `payer_response`.

Each has a common schema across facilities, correct types (money is `DECIMAL(12,2)`, never float), UTC timestamps, and lineage columns `_batch_id` and `_source`.

## 4. Gold star schema

A **star schema** puts measurable events in *fact* tables and descriptive context in *dimension* tables. The **grain** (what one row means) is decided first.

| Table | Grain | Type |
|---|---|---|
| `fact_claim` | One claim (latest version) | Accumulating snapshot: milestone dates fill in over time |
| `fact_claim_line` | One line of the latest claim version | Transaction |
| `fact_claim_event` | One status change | Transaction; keeps history |

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_CLAIM : "service, submitted, paid"
    DIM_PATIENT ||--o{ FACT_CLAIM : ""
    DIM_PROVIDER ||--o{ FACT_CLAIM : ""
    DIM_FACILITY ||--o{ FACT_CLAIM : ""
    DIM_PAYER ||--o{ FACT_CLAIM : ""
    DIM_CLAIM_STATUS ||--o{ FACT_CLAIM : ""
    DIM_DENIAL_REASON ||--o{ FACT_CLAIM : ""
    DIM_PROCEDURE ||--o{ FACT_CLAIM_LINE : ""
    DIM_DATE ||--o{ FACT_CLAIM_LINE : ""
    DIM_FACILITY ||--o{ FACT_CLAIM_LINE : ""
    DIM_PAYER ||--o{ FACT_CLAIM_LINE : ""
    DIM_PATIENT ||--o{ FACT_CLAIM_LINE : ""
    DIM_PROVIDER ||--o{ FACT_CLAIM_LINE : ""
    DIM_DATE ||--o{ FACT_CLAIM_EVENT : ""
    DIM_CLAIM_STATUS ||--o{ FACT_CLAIM_EVENT : ""
    DIM_FACILITY ||--o{ FACT_CLAIM_EVENT : ""
    FACT_CLAIM ||--o{ BRIDGE_CLAIM_DIAGNOSIS : ""
    DIM_DIAGNOSIS ||--o{ BRIDGE_CLAIM_DIAGNOSIS : ""

    FACT_CLAIM {
        string claim_sk PK
        string claim_number
        int claim_version
        int service_date_sk FK
        int submitted_date_sk FK
        int paid_date_sk FK
        string patient_sk FK
        string provider_sk FK
        string facility_sk FK
        string payer_sk FK
        string status_sk FK
        string denial_reason_sk FK
        decimal charge_amount
        decimal allowed_amount
        decimal paid_amount
        decimal adjustment_amount
        boolean is_first_pass_denial
        boolean is_clean_claim
    }
    FACT_CLAIM_LINE {
        string claim_sk
        int line_number
        string procedure_sk FK
        int units
        decimal line_charge_amount
        decimal line_paid_amount
    }
    FACT_CLAIM_EVENT {
        string event_id PK
        string claim_sk
        string status_sk FK
        timestamp event_time
    }
```

### Modelling decisions

| Topic | Decision |
|---|---|
| Surrogate keys | Deterministic hash of business key (plus valid-from for history), so rebuilds give the same keys |
| Slowly changing dimensions | Type 2 (keep history) for patient and provider; Type 1 (overwrite) for reference tables |
| Missing dimension | `UNKNOWN` member; corrected when the record arrives |
| Multiple diagnoses | Bridge table with `diagnosis_position`; do not sum money through it, or totals multiply |
| Header versus line money | Never join `fact_claim` to `fact_claim_line` and then sum header amounts |
| Adjustments and voids | Highest version wins; voided claims carry zero money and a void status |

### Aggregates

`agg_denials_daily` (date, facility, payer, reason) and `agg_revenue_cycle_monthly` (month, facility, payer). Rates are stored as numerator and denominator so they can be re-aggregated correctly.

## 5. Data quality

| ID | Dimension | Rule | Action |
|---|---|---|---|
| DQ-01 | Completeness | Claim key, patient, payer and service date present | Quarantine |
| DQ-02 | Uniqueness | One row per claim key and version | Deduplicate identical; quarantine conflicting |
| DQ-03 | Validity | Charge is zero or more; units above zero | Quarantine |
| DQ-04 | Validity | Procedure and diagnosis codes exist in reference data | Flag, map to `UNKNOWN` |
| DQ-05 | Consistency | Sum of line charges equals claim total (within 0.01) | Quarantine claim and its lines |
| DQ-06 | Consistency | Service date <= submitted date <= paid date | Quarantine |
| DQ-07 | Integrity | Facility and payer exist | Quarantine |
| DQ-08 | Timeliness | Record arrives within 14 days of extract date | Flag as late |
| DQ-09 | Accuracy | Paid amount does not exceed allowed amount | Flag for review |
| DQ-10 | Reconciliation | Bronze rows = Silver + quarantined + duplicates; amounts balance | Block publish |

The pipeline adds DQ-00 (unreadable), DQ-11 (invalid value) and DQ-12 (orphan line); see [Milestone 2](10-milestone-2.md#reason-codes).

Quarantine rows keep the original record, rule ID, batch ID and time. They are never silently fixed.

Rules start as plain PySpark functions with tests. Great Expectations, Soda and dbt tests are alternatives worth knowing.

## 6. Code sets and identifiers

- Procedure and denial codes are invented (`SYN-PR-…`, `SYN-DR-…`). CPT is licensed, so it is not used.
- A small subset of ICD-10-CM codes may be used, or invented diagnosis codes.
- All identifiers start with `SYN-`.
