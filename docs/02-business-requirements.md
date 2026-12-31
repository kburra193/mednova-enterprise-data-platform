# 02. Business requirements

Priority uses MoSCoW: **M**ust, **S**hould, **C**ould. "Phase" refers to [the roadmap](06-implementation-roadmap.md).

## Business goals and KPIs

| KPI | Definition |
|---|---|
| Denial rate | Claims denied on first adjudication / claims adjudicated |
| Clean claim rate | Claims accepted on first submission with no edits / claims submitted |
| Net collection ratio | Payments / (charges - contractual adjustments) |
| Days to payment | Payment date - submission date |
| Days in A/R | Open receivables / average daily charges over the last 90 days |
| Resubmission success | Resubmitted claims later paid / claims resubmitted |

KPI definitions are a discovery item: each must be confirmed with finance before it is trusted.

## Functional requirements

| ID | Requirement | Pri | Phase | Addresses |
|---|---|---|---|---|
| FR-01 | Generate seeded synthetic claims, lines, patients, providers, payers, facilities and events, with a configurable rate of injected defects | M | 1 | all |
| FR-02 | Ingest batch files (CSV, JSON) from five facilities with different layouts | M | 3 | P1, P2 |
| FR-03 | Extract incrementally from PostgreSQL using a watermark | M | 3 | P2 |
| FR-04 | Ingest semi-structured payer responses stored in MongoDB | S | 3 | P1 |
| FR-05 | Keep an immutable Bronze copy with source, batch and load time | M | 3 | P4 |
| FR-06 | Standardise, type, validate and deduplicate into Silver | M | 3 | P1, P3 |
| FR-07 | Quarantine failed records with the rule that failed | M | 4 | P3 |
| FR-08 | Publish a Gold star schema and KPI aggregates | M | 4 | P1 |
| FR-09 | Handle claim adjustments, voids and late-arriving records | M | 4 | P3 |
| FR-10 | Reconcile row counts and amounts between layers for every run | M | 4 | P3 |
| FR-11 | Serve KPIs, claim search and pipeline status through a REST API | M | 2, 5 | P2 |
| FR-12 | Web UI: KPI dashboard, claim lookup, data quality and run status pages | M | 5 | P2, P6 |
| FR-13 | Ingest claim status events as a stream, tolerating duplicates and out-of-order delivery | S | 6 | P2 |
| FR-14 | Load Gold data to Snowflake idempotently | S | 7 | P1 |
| FR-15 | Deploy an event-driven AWS ingestion path | S | 8 | P2, P6 |
| FR-16 | Reprocess any batch from Bronze on request | M | 3 | P4 |
| FR-17 | Role-based access with patient field masking | M | 5 | P5 |
| FR-18 | Public, read-only demo using synthetic data | S | 10 | demonstration |

## Nonfunctional requirements

Every number is a **design target**. None has been measured.

| ID | Category | Target | How it will be checked |
|---|---|---|---|
| NFR-01 | Batch freshness | Gold available by 06:00 for the previous day | Run log timestamps (simulated schedule) |
| NFR-02 | Batch duration | One day's volume (about 17,000 claims) processed locally in under 15 minutes | Timed run, machine recorded |
| NFR-03 | Stream latency | Event visible to the API within 2 minutes, locally | Producer and serving timestamps |
| NFR-04 | API latency | p95 under 500 ms for KPI endpoints with 10 concurrent users, locally | Load test script |
| NFR-05 | Idempotency | Rerunning a batch changes no Gold totals | Automated test |
| NFR-06 | Completeness | Input rows = accepted + quarantined + duplicates | Reconciliation check |
| NFR-07 | Recoverability | RPO 24 h for batch; RTO 4 h to rebuild Gold from Bronze | Timed recovery drill |
| NFR-08 | Security | No secrets in Git; least-privilege roles; masked by default | Secret scan, access tests |
| NFR-09 | Observability | Every run records status, counts, duration and error | Inspect run table |
| NFR-10 | Maintainability | Tests for every transformation rule; CI on each push | CI results |
| NFR-11 | Cost | Under 25 USD total cloud spend, excluding free credits | Billing console and budget alert |
| NFR-12 | Portability | Core platform runs with no cloud account | Fresh-machine setup test |
| NFR-13 | Availability | Demo is best-effort; no uptime commitment | n/a |

## Acceptance criteria (platform level)

| ID | Given / When / Then |
|---|---|
| AC-01 | Given the same seed and settings, when the generator runs twice, then the business content is identical |
| AC-02 | Given a file already loaded, when it is delivered again, then no new Silver or Gold rows appear |
| AC-03 | Given injected defects, when the pipeline runs, then each defect type is quarantined or flagged with its rule ID |
| AC-04 | Given a completed run, when reconciliation runs, then counts balance and amount totals match to the cent |
| AC-05 | Given an adjusted claim, when Gold is built, then only the latest version counts and history remains queryable |
| AC-06 | Given an analyst role, when patient data is requested, then direct identifiers are masked |
| AC-07 | Given a failed run, when it is restarted, then it completes without manual data cleanup |
| AC-08 | Given no cloud credentials, when the local platform is started, then UI, API and pipelines work |

Phase exit criteria are in [the roadmap](06-implementation-roadmap.md).

## Out of scope

Real PHI, certified HL7/FHIR/X12 837/835 interfaces, clinical decision support, payment processing, machine learning models and production operations.
