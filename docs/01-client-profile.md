# 01. Client profile

> Fictional client. All figures are invented assumptions used to size the design.

## MedNova Health

| Attribute | Assumption |
|---|---|
| Hospitals | 5 (codes `HSP01` to `HSP05`) |
| Claims | 500,000 per month |
| Claim lines | about 5 per claim (assumed), so about 2.5 million per month |
| Payers | 12 invented payers (commercial and government-like) |
| Providers | about 2,000 |
| Patients | about 600,000 |
| History to model | 24 months in design; a much smaller sample locally |

## Sizing arithmetic

These are calculations from the assumptions above, not measurements.

| Quantity | Calculation | Result |
|---|---|---|
| Claims per day | 500,000 / 30 | about 16,700 |
| Average claim rate | 16,700 / 86,400 s | about 0.2 per second |
| Peak claim rate (assume 10x average) | | about 2 per second |
| Raw data per month (assume 3 KB per claim with lines) | 500,000 x 3 KB | about 1.5 GB |
| Claim lines over 24 months | 2.5 M x 24 | about 60 million |

**What this means, and why a senior architect says it out loud:** this is a moderate workload. A well-indexed PostgreSQL server or Snowflake alone could handle it. PySpark, Kinesis and a lakehouse layout are **not forced by volume**. They are justified here by (a) keeping raw history that can be reprocessed, (b) combining structured and semi-structured sources, (c) room to grow, and (d) the learning goals of this project. In a real engagement you would propose the simpler option first.

## Organisation and stakeholders

| Stakeholder | Cares about |
|---|---|
| CFO | Cash flow, denial losses, days in accounts receivable |
| Revenue cycle director | Denial reasons, resubmissions, work queues |
| Hospital administrators | Their facility compared with the others |
| CIO / data platform lead | Maintainability, cost, skills |
| Privacy and security officer | Least privilege, auditing, masking |
| Analysts | Trustworthy, documented, queryable data |

## Fictional current state

```mermaid
flowchart LR
    H1[5 hospital billing systems] -->|nightly CSV exports| F[Shared file server]
    PY[Payer responses] -->|JSON and spreadsheets| F
    F --> X[Manual Excel consolidation]
    X --> R[Monthly reports]
    ADT[Admission and discharge events] --> N[Not used for analytics]
```

## Pain points

| ID | Pain point | Business effect |
|---|---|---|
| P1 | Each hospital uses different column names and codes | Facility comparisons are unreliable |
| P2 | Consolidation is manual and monthly | Denial trends are seen weeks late |
| P3 | Duplicates and bad records are fixed by hand, with no trail | Finance does not trust totals |
| P4 | Source files are overwritten | History cannot be rebuilt or audited |
| P5 | Broad shared-drive access | Privacy risk |
| P6 | No monitoring | Missing files are noticed by report users |

## Desired outcomes

1. One governed source of claim data across all five hospitals.
2. Daily refresh, plus near-real-time visibility of claim status events.
3. Measurable data quality with quarantine instead of silent fixes.
4. Raw history that can be replayed.
5. Role-based access with masking.
