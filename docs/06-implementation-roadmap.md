# 06. Implementation roadmap

**Revision 2, approved 31 December 2026.** A short MVP comes first; the full plan follows it. No paid cloud service is authorised.

## MVP goal

A working, shareable demo by **Sunday 3 January 2027, 21:00 CST**. Progress is recorded in the [README status table](../README.md#current-status).

> One public link and one repository that show synthetic claims flowing through Bronze, Silver and Gold, with bad records quarantined, totals reconciled and results on a dashboard.

```mermaid
flowchart LR
    G[Python generator] -->|PySpark| B[(Bronze)]
    B -->|PySpark| S[(Silver)]
    B -->|failed rules| Q[(Quarantine)]
    S -->|PySpark| D[(Gold)]
    D --> J[JSON snapshot]
    J --> U[React + TypeScript<br/>on GitHub Pages]
    D -.->|stretch| W[(Snowflake)]
```

## Scope

| Priority | Item | Label | Done when |
|---|---|---|---|
| **Must** | Seeded generator: claims and lines, 5 facilities, CSV and JSON layouts, injected defects | LOCAL | AC-01 passes |
| **Must** | PySpark Bronze, Silver, quarantine | LOCAL (CI and Codespaces) | AC-02 and AC-03 pass |
| **Must** | Gold: `fact_claim`, `fact_claim_line`, core dimensions, denial aggregate; rules DQ-01, 02, 03, 05, 06, 07, 10 | LOCAL | AC-04 and AC-05 pass |
| **Must** | GitHub Actions: tests and pipeline run | CLOUD (CI) | Green run on `main` |
| **Must** | React + TypeScript dashboard: KPIs, facility comparison, denial reasons, data quality | CLOUD (hosting) | Public link works signed out |
| **Must** | README with demo link, run steps and what is not built; demo script | n/a | A reader can follow it |
| **Must** | SQL analytical queries over Gold (Spark SQL or DuckDB), with tests | LOCAL | Results match reconciled totals |
| Should | Minimal read-only FastAPI endpoint over Gold, with tests (not publicly hosted), if the schedule allows | LOCAL | Tests pass |
| Stretch | Load Gold into a no-cost Snowflake trial and reconcile totals | CLOUD | Totals match, evidence saved |
| **Not in MVP** | PostgreSQL, MongoDB, streaming, AWS, HDFS, Databricks, login and masking | Design only | Explain from the docs |

Data volume: about 17,000 claims, which is one day of the assumed monthly volume. It is a demo sample, not a performance test.

## Schedule (CST)

Assumes about 4 hours of your time on each of Friday, Saturday and Sunday, mostly reviewing and learning while the assistant writes code.

| When | Checkpoint | Result | Your part |
|---|---|---|---|
| Thu 31 Dec | **M1** Foundation | Layout, generator, tests, CI green with a Spark smoke test | Review; explain seeds and defects |
| Fri 1 Jan, 21:00 | **M2** Bronze and Silver | Pipeline runs, quarantine works | Explain idempotency |
| Sat 2 Jan, 14:00 | **M3** Gold and quality | Star schema, reconciliation, SQL queries | Explain grain and reconciliation |
| Sat 2 Jan, 21:00 | **M4** Dashboard | Public link live. **Go or no-go for extra work** | Test on your phone |
| Sun 3 Jan, 15:00 | Extras, then **feature freeze** | FastAPI endpoint, then Snowflake | Snowflake sign-up if pursued |
| Sun 3 Jan, 21:00 | **Release** | Docs match the code, demo recorded | Walk through the demo |

Each checkpoint ends with a short summary and waits for your approval.

**Added 31 December 2026:** Milestone 2B (scale, incremental processing, benchmarks) was inserted before M3. Later checkpoints keep their order; see the [2B report](11-milestone-2b.md).

## If things slip

| Trigger | Action |
|---|---|
| Spark does not run in CI by Friday 15:00 | Debug in Codespaces |
| Still failing Friday at 21:00 | Decide together: more Spark time, or a pandas version clearly labelled as not Spark |
| Behind on Saturday at 21:00 | Drop FastAPI and Snowflake |
| Pages deployment fails | Show the dashboard locally, plus the recording |

## Environment prerequisites

Checked on the development machine on 31 December 2026.

| Item | Found | Needed for MVP |
|---|---|---|
| Git 2.56, Node 26, Python 3.12 and 3.14 | Yes | Yes: use Python 3.12; CI uses Node LTS |
| GitHub CLI (`gh`) | No | Recommended, so CI logs can be read while debugging |
| GitHub Pages | Not checked | Set the source to "GitHub Actions" in repository settings |
| GitHub Codespaces | Not checked | Linux, Java 17 and Spark in the browser for hands-on work |
| WSL2, Java, Docker | Not installed | **No.** Deferred until after the MVP |
| PostgreSQL, MongoDB | Not found | No |
| RAM and free disk | 7.7 GB and 12.5 GB | Enough for this route; tight for WSL2 with Spark |

Codespaces on a free personal account includes [120 core-hours a month](https://docs.github.com/billing/managing-billing-for-github-codespaces/about-billing-for-github-codespaces), about 60 hours on a 2-core machine. Stop the codespace after use.

## Full phase plan (after the MVP)

Dates will be re-planned after the MVP release. The MVP delivers only part of Phases 1, 3, 4 and 5, so none of those is complete until its full exit criteria pass. Each phase ends with a summary and waits for approval.

| Phase | Deliverables | Exit criteria | You will learn |
|---|---|---|---|
| **0 Design** | These documents | Owner approves | Discovery, requirements, trade-offs |
| **1 Foundation** (LOCAL) | WSL2 setup, repo layout, seeded generator, tests, CI | AC-01 passes; fresh-clone setup documented; defects are configurable | Git, Python packaging, test design |
| **2 Databases and API** (LOCAL) | PostgreSQL schemas, MongoDB collection, FastAPI endpoints | Migrations run from empty; API tests pass; OpenAPI docs load | SQL modelling, indexes, REST |
| **3 Bronze and Silver** (LOCAL) | Batch and watermark ingestion, run log, replay | AC-02 and AC-07 pass | Spark execution, partitioning, idempotency |
| **4 Gold and quality** (LOCAL) | Star schema, rules, quarantine, reconciliation, mart load, recovery drill | AC-03, AC-04, AC-05 pass | Dimensional modelling, SCD2, data quality |
| **5 Web UI** (LOCAL) | Dashboard, claim search, run and quality pages, roles | AC-06 and AC-08 pass; UI tests pass | React, TypeScript, authorisation |
| **6 Streaming** (LOCAL) | Producer, Structured Streaming, dead letters | Restart from checkpoint with no duplicate results; latency measured | Event time, watermarks, delivery guarantees |
| **7 Snowflake** (CLOUD) | DDL, roles, stage, `COPY INTO`, `MERGE`, one ELT exercise with Streams/Tasks or Dynamic Tables | Totals reconcile with local Gold; rerun is idempotent; warehouse auto-suspends | Warehousing, RBAC, ELT, cost control |
| **8 AWS** (CLOUD) | Terraform for S3, Lambda, Kinesis, IAM, CloudWatch | End-to-end run evidenced; a forced failure raises an alarm; `terraform destroy` verified | Serverless, IAM, IaC, observability |
| **9 Labs** (OPTIONAL LAB) | HDFS and/or Databricks notes and code | Evidence recorded | HDFS internals, Delta Lake |
| **10 Deploy and present** | Public demo and walkthrough | Demo link works signed out; no secrets in history; every claim traces to evidence | Communicating design decisions |

## Cost and account plan

Terms were checked on 31 December 2026, partly from third-party sources. **Verify on the vendor's own page before signing up.** The Must items need no paid service.

| Service | Expected terms | Plan |
|---|---|---|
| GitHub Actions, Pages, Codespaces | Free allowances for this use | MVP |
| Snowflake trial | 30 days, 400 USD credits | Sunday stretch at the earliest; save evidence while it is active |
| AWS | Time-limited free plan with credits; Kinesis has no free allowance | Phase 8; budget alerts first; destroy after each session |
| Databricks Free Edition | No cost, quotas, non-commercial | Phase 9 |

## Risks

| Risk | Mitigation |
|---|---|
| Very short timeline | Fixed Must list, feature freeze, cut order above |
| Spark cannot run on the laptop yet | Run it in CI and Codespaces; do not claim it ran on the laptop |
| Code the owner cannot explain | An explain-it-back step at every checkpoint |
| Overclaiming | Present only what has a green run or saved evidence; call the rest design |
| Unexpected cloud bill (later phases) | Budgets, Terraform destroy, checklist |
