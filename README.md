# MedNova Enterprise Data Platform

A demonstration and learning project: a data platform design for a **fictional** five-hospital health system that receives 500,000 claims per month.

> **Synthetic data only.** MedNova is invented. No real patients, providers, payers or claims are used, and any resemblance to a real organisation is coincidental. It is **not** a HIPAA-compliant system.

## Current status

**Milestone 3 is complete: a Gold star schema with KPIs, checks and dashboard data. Bronze and Silver have been tested up to 15.4 million records on one machine.** No Gold layer, API, UI or cloud data service exists yet. [![CI](https://github.com/kburra193/mednova-enterprise-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/kburra193/mednova-enterprise-data-platform/actions/workflows/ci.yml)

| Capability | Delivery label | Status | Phase |
|---|---|---|---|
| Synthetic data generator (Python) | LOCAL | **Built and tested** | 1 |
| Continuous integration (GitHub Actions) running tests and the full pipeline | CLOUD | **Running** | 1 |
| PostgreSQL, MongoDB, FastAPI | LOCAL | Planned | 2 |
| PySpark Bronze/Silver on Parquet | LOCAL (run in CI) | **Built and tested** | 3 |
| Scale benchmarks up to 100x ([results](docs/11-milestone-2b.md)) | LOCAL mode on CI runners | **Measured** | 2B |
| Incremental Silver on Delta Lake | LOCAL (run in CI) | **Built and tested** | 2B |
| Multi-node cluster, S3, orchestrator | CONCEPT | Proposed only | none |
| Gold star schema, KPIs and SQL analytics | LOCAL (run in CI) | **Built and tested** | 4 |
| Dashboard data (validated JSON) | LOCAL | **Built** | 4 |
| React + TypeScript UI | LOCAL | Planned | 5 |
| Streaming (file-based micro-batch) | LOCAL | Planned | 6 |
| Snowflake warehouse | CLOUD | Planned | 7 |
| AWS S3, Lambda, Kinesis, IAM, CloudWatch | CLOUD | Planned | 8 |
| Hadoop HDFS lab | OPTIONAL LAB (local) | Planned | 9 |
| Databricks lab | OPTIONAL LAB (cloud) | Planned | 9 |
| Public demo | CLOUD (hosting only) | Planned | 10 |
| Multi-region DR, private networking, enterprise SSO, real HL7/X12 feeds | CONCEPT | Design only | never built |

### What the labels mean

| Label | Meaning | Evidence required before it may be called "done" |
|---|---|---|
| **LOCAL** | Runs on your own machine | Code, tests and a run command |
| **CLOUD** | Actually executed in a real cloud account | Code or IaC, plus run logs or screenshots, plus teardown notes |
| **CONCEPT** | Design and explanation only | None; it must never be described as built |
| **OPTIONAL LAB** | Side exercise; the platform works without it | Same as LOCAL or CLOUD, depending on where it ran |

## Architecture at a glance

```mermaid
flowchart LR
    G[Synthetic generator] --> B[(Bronze Parquet)]
    G --> P[(PostgreSQL)]
    G --> M[(MongoDB)]
    P --> B
    M --> B
    B -->|PySpark| S[(Silver Parquet)]
    S -->|PySpark| D[(Gold Parquet)]
    D --> L[(PostgreSQL mart<br/>LOCAL serving)]
    D -.-> W[(Snowflake<br/>CLOUD serving)]
    L --> A[FastAPI]
    W -.-> A
    A --> U[React + TypeScript]
```

Solid lines are the local platform. Dotted lines are cloud integrations.

## Documentation

| # | Document | Read it to learn |
|---|---|---|
| 1 | [Client profile](docs/01-client-profile.md) | Who the fictional client is and what hurts |
| 2 | [Business requirements](docs/02-business-requirements.md) | Functional and nonfunctional requirements, KPIs, acceptance criteria |
| 3 | [Discovery questions](docs/03-discovery-questions.md) | How a consultant runs discovery; working assumptions |
| 4 | [System architecture](docs/04-system-architecture.md) | Components, data flows, AWS design, security, monitoring, recovery, deployment |
| 5 | [Data model](docs/05-data-model.md) | Operational model, medallion layers, star schema, data quality |
| 6 | [Implementation roadmap](docs/06-implementation-roadmap.md) | Phases, timeline, exit criteria, costs |
| 7 | [Setup guide](docs/07-setup-guide.md) | How to reproduce the results |
| 8 | [Technology coverage](docs/08-technology-coverage.md) | Why each technology and its alternatives |
| 9 | [Milestone 1](docs/09-milestone-1.md) | What was built, why, evidence and limitations |
| 10 | [Milestone 2](docs/10-milestone-2.md) | Bronze and Silver, counting rules, Spark walkthrough |
| 11 | [Milestone 2B](docs/11-milestone-2b.md) | Benchmarks, tuning, incremental processing |
| 12 | [Production architecture](docs/12-production-architecture.md) | Proposed cluster, S3 and orchestration |
| 13 | [Table formats](docs/13-table-formats.md) | Parquet, Delta Lake and Iceberg |
| 14 | [Qlik comparison](docs/14-qlik-comparison.md) | The same ideas for Qlik developers |
| 15 | [Milestone 3](docs/15-milestone-3.md) | Gold model, KPIs, checks and dashboard data |

Contributors and AI agents: read [AGENTS.md](AGENTS.md) first.

## Quick start

Needs Python 3.12. Commands are for PowerShell.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python -m pip install -e ".[dev]" -c constraints.txt
.\.venv\Scripts\python -m mednova.generator
.\.venv\Scripts\python -m mednova.validation
.\.venv\Scripts\python -m pytest
```

Full instructions, including Linux and Spark, are in the [setup guide](docs/07-setup-guide.md).
