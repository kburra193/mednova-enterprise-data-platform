# 15. Milestone 3: Gold layer and SQL analytics

## What it does

```mermaid
flowchart LR
    S[(Silver)] -->|Spark SQL| D[Dimensions]
    S --> F[Facts]
    D --> F
    F --> A[Monthly aggregate]
    A --> C{Integrity and<br/>money checks}
    C -->|pass| G[(Gold)]
    C -->|fail| K[Previous Gold stays]
    G --> J[Dashboard JSON]
    B[Benchmark results] --> J
```

The model is plain Spark SQL in [sql/gold/model.sql](../sql/gold/model.sql). Analytics are in [sql/gold_analytics.sql](../sql/gold_analytics.sql).

```bash
python -m mednova.pipeline                 # Silver
python -m mednova.pipeline.gold --queries  # Gold, checks and analytics
python -m mednova.pipeline.export          # business and data quality JSON
python -m mednova.dashboard                # engineering JSON (no Spark needed)
python -m mednova.dashboard --check        # validate the committed files
```

## Star schema

```mermaid
erDiagram
    DIM_FACILITY ||--o{ FACT_CLAIM : ""
    DIM_PAYER ||--o{ FACT_CLAIM : ""
    DIM_PROVIDER ||--o{ FACT_CLAIM : ""
    DIM_PATIENT ||--o{ FACT_CLAIM : ""
    DIM_DIAGNOSIS ||--o{ FACT_CLAIM : ""
    DIM_DENIAL_REASON ||--o{ FACT_CLAIM : ""
    DIM_CLAIM_STATUS ||--o{ FACT_CLAIM : ""
    DIM_DATE ||--o{ FACT_CLAIM : "service, submitted, paid"
    FACT_CLAIM ||--o{ FACT_CLAIM_LINE : ""
    DIM_PROCEDURE ||--o{ FACT_CLAIM_LINE : ""
    FACT_CLAIM ||--o{ FACT_CLAIM_EVENT : ""
    DIM_CLAIM_STATUS ||--o{ FACT_CLAIM_EVENT : ""
```

| Table | Grain |
|---|---|
| `fact_claim` | One claim, latest valid version |
| `fact_claim_line` | One line of that version |
| `fact_claim_event` | One status change of any version |
| `agg_revenue_cycle_monthly` | Month, facility, payer |

## Claim version selection

`fact_claim` takes the highest **valid** version, so money is never counted twice. First-pass measures come from version 1: a later correction must not erase an original denial. If a newer version was quarantined, the row carries `has_newer_quarantined_version`.

## Business KPIs

| KPI | Definition used |
|---|---|
| First-pass denial rate | Version 1 denied / version 1 with a decision |
| Paid without correction rate | Paid at version 1 and never corrected / version 1 with a decision |
| Net collection ratio | Paid / (billed - contractual - denied - pending) |
| Days to payment | Adjudication date - submission date, paid claims |
| Days in A/R (simplified) | Pending billed / average daily billed over the data's service dates |

"Paid without correction" replaces the planned "clean claim rate": the data has no front-end edit information, so calling it clean claim rate would overstate it. Finance would have to confirm every definition in a real engagement.

## Checks that block publishing

- Every fact key exists in its dimension (unknown values use key `-1`; not applicable, such as the reason for a claim that was not denied, uses `-2`).
- One row per declared grain.
- Billed: Silver = claim fact = line fact = monthly aggregate.
- Billed = paid + patient share + contractual adjustment + denied + pending, to the cent.
- Claim header equals the sum of its lines.

## Verified results (CI, 1x dataset)

[CI run 53071736524](https://github.com/kburra193/mednova-enterprise-data-platform/actions/runs/53071736524): Ubuntu runner, Java 17, Spark 4.3.0.

| Measure | Result |
|---|---|
| Spark tests | 21 passed, 0 failed |
| Fact rows | 16,626 claims; 83,456 lines; 47,286 status events |
| Relationships checked | 16, with no orphan keys or grain violations |
| Billed (Silver, facts and aggregate) | 79,098,632.00 |
| Paid (Silver and claim fact) | 31,624,527.43 |
| Claims whose header differs from their lines | 0 |

## Business metrics versus engineering metrics

| File in `dashboard/public/data/` | `kind` | What it describes |
|---|---|---|
| `business_metrics.json` | `business` | Invented claims of the fictional hospitals (1x data) |
| `data_quality.json` | `data_quality` | What the pipeline rejected and whether totals balance |
| `engineering_benchmarks.json` | `engineering` | How the pipeline performed, with a CI run link per measurement |

The dashboard must show them in separate, labelled sections. Business figures come from the 1x dataset; engineering figures include runs up to 100x. They are not the same dataset.

The business and data quality files are regenerated in CI on every push and the build fails if the committed copies differ.

## Differences from the Phase 0 model

| Planned | Built | Why |
|---|---|---|
| SCD Type 2 for patient and provider | Type 1 | The data has no attribute history to keep |
| Diagnosis bridge table | Key on `fact_claim` | One diagnosis per claim |
| Line paid amount | Not present | No line payments in the source |
| Daily denial aggregate | Monthly revenue cycle aggregate | Enough for the dashboard |
| PostgreSQL mart | JSON files | Static demo needs no database |

## Limitations

- Gold is a full rebuild from the Parquet Silver tables. It is not incremental and does not read the Delta tables.
- Gold has only been built at 1x. Its performance at larger scales is unmeasured.
- Synthetic rates are uniform inventions; differences between payers are noise.
- Days in A/R covers about three months of service dates and is illustrative.
