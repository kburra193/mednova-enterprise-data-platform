# MedNova Enterprise Data Platform

A portfolio and learning project: a data platform design for a **fictional** five-hospital health system that receives 500,000 claims per month.

> **Synthetic data only.** MedNova is invented. No real patients, providers, payers or claims are used, and any resemblance to a real organisation is coincidental. This project is not affiliated with or endorsed by AHEAD, and it is **not** a HIPAA-compliant system.

## Current status

**Phase 0 (discovery and design) is complete and awaiting review. No application code, pipeline or cloud resource exists yet.** Everything described in [docs/](docs/) is a plan.

| Capability | Delivery label | Status | Phase |
|---|---|---|---|
| Synthetic data generator (Python) | LOCAL | Planned | 1 |
| PostgreSQL, MongoDB, FastAPI | LOCAL | Planned | 2 |
| PySpark Bronze/Silver on Parquet | LOCAL | Planned | 3 |
| Gold star schema and data quality | LOCAL | Planned | 4 |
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
| 7 | [Interview preparation](docs/07-interview-preparation.md) | STAR method, likely questions, honest talking points |
| 8 | [Technology coverage](docs/08-technology-coverage.md) | Why each technology, its alternatives, role-requirement mapping |

Contributors and AI agents: read [AGENTS.md](AGENTS.md) first.

## Before Phase 1

The planned toolchain is **WSL2 (Ubuntu), Python 3.12, Java 17 and Node LTS**. Setup steps will be written and tested in Phase 1. Reasons are in [docs/08](docs/08-technology-coverage.md#environment).
