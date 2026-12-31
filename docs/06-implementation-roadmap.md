# 06. Implementation roadmap

## Timeline assumption

About **10 to 12 hours per week**, learning as you go, starting 4 January 2027. These are estimates. Re-plan after Phase 1, when your real pace is known.

```mermaid
gantt
    title Planned schedule (estimate)
    dateFormat YYYY-MM-DD
    axisFormat %d %b
    section Core
    P1 Foundation and data     :p1, 2027-01-04, 2w
    P2 Databases and API       :p2, after p1, 2w
    P3 Bronze and Silver       :p3, after p2, 3w
    P4 Gold and quality        :p4, after p3, 2w
    P5 Web UI                  :p5, after p4, 2w
    section Extensions
    P6 Streaming               :p6, after p5, 2w
    P7 Snowflake               :p7, after p6, 2w
    P8 AWS                     :p8, after p7, 2w
    P9 Optional labs           :p9, after p8, 2w
    P10 Deploy and interview   :p10, after p9, 1w
```

| Milestone | Weeks | Target date | Value |
|---|---|---|---|
| **Core demo** (Phases 1–5) | 11 | 21 March 2027 | Interview-ready end-to-end local platform |
| Full without labs | 18 | 9 May 2027 | Adds streaming, cloud and public demo |
| Full with labs | 20 | 23 May 2027 | Adds HDFS and Databricks |

If an interview comes early: finish Phases 1–4, then make a small static demo.

## Phases

Each phase ends with a summary and waits for approval.

| Phase | Deliverables | Exit criteria | You will learn |
|---|---|---|---|
| **0 Design** | These documents | Owner approves | Discovery, requirements, trade-offs |
| **1 Foundation** (LOCAL) | WSL2 setup, repo layout, seeded generator, tests, CI | AC-01 passes; fresh-clone setup documented; defects are configurable | Git, Python packaging, test design |
| **2 Databases and API** (LOCAL) | PostgreSQL schemas, MongoDB collection, FastAPI endpoints | Migrations run from empty; API tests pass; OpenAPI docs load | SQL modelling, indexes, REST |
| **3 Bronze and Silver** (LOCAL) | Batch and watermark ingestion, run log, replay | AC-02 and AC-07 pass | Spark execution, partitioning, idempotency |
| **4 Gold and quality** (LOCAL) | Star schema, rules, quarantine, reconciliation, mart load | AC-03, AC-04, AC-05 pass | Dimensional modelling, SCD2, data quality |
| **5 Web UI** (LOCAL) | Dashboard, claim search, run and quality pages, roles | AC-06 and AC-08 pass; UI tests pass | React, TypeScript, authorisation |
| **6 Streaming** (LOCAL) | Producer, Structured Streaming, dead letters | Restart from checkpoint with no duplicate results; latency measured | Event time, watermarks, delivery guarantees |
| **7 Snowflake** (CLOUD) | DDL, roles, stage, `COPY INTO`, `MERGE`, one ELT exercise with Streams/Tasks or Dynamic Tables | Totals reconcile with local Gold; rerun is idempotent; warehouse auto-suspends | Warehousing, RBAC, ELT, cost control |
| **8 AWS** (CLOUD) | Terraform for S3, Lambda, Kinesis, IAM, CloudWatch | End-to-end run evidenced; a forced failure raises an alarm; `terraform destroy` verified | Serverless, IAM, IaC, observability |
| **9 Labs** (OPTIONAL LAB) | HDFS and/or Databricks notes and code | Evidence recorded | HDFS internals, Delta Lake |
| **10 Deploy and interview** | Public demo, walkthrough, STAR stories | Demo link works signed out; no secrets in history; every claim traces to evidence | Storytelling |

Recovery drill (NFR-07) happens in Phase 4; performance measurements (NFR-02 to NFR-04) in Phases 3, 5 and 6.

## Cost and account plan

Terms below were checked on 31 December 2026 using mostly third-party sources. **Verify on the vendor's own page before signing up.**

| Service | Expected terms | Plan |
|---|---|---|
| Snowflake trial | 30 days, 400 USD credits | Sign up only when Phase 7 starts; prepare SQL first |
| AWS | New accounts get credits and a time-limited free plan; Kinesis has no free allowance | Open the account at Phase 8; budget alerts first; destroy after each session |
| Databricks Free Edition | No cost, quotas, non-commercial | Phase 9 only |
| Hosting and database | Free tiers with limits | Phase 10 |

Snowflake's trial ends before some interviews will happen, so capture evidence (SQL, query history, screenshots) during Phase 7.

## Risks

| Risk | Mitigation |
|---|---|
| Scope is large for one learner | Core demo first; labs optional; cut Phase 9 before anything else |
| Spark setup on Windows | Use WSL2 |
| Unexpected cloud bill | Budgets, Terraform destroy, checklist |
| Trial expires mid-phase | Do not start until prerequisites are ready |
| Code copied without understanding | Explain-it-back checkpoint at each phase end |
