# Instructions for AI agents and contributors

## Project
MedNova is a synthetic healthcare data platform used as a demonstration and learning project. The owner is learning while building.

## Phase gate
- Work on **one phase at a time**, as defined in `docs/06-implementation-roadmap.md`.
- At the end of a phase, stop, summarise what changed, and wait for the owner's approval.
- Current position: **MVP Milestone 2B complete, awaiting approval** (see `docs/11-milestone-2b.md`). Milestone 3 is paused.

## Honesty rules (non-negotiable)
1. Label every component **LOCAL**, **CLOUD**, **CONCEPT** or **OPTIONAL LAB** (definitions in `README.md`).
2. Never call something built, integrated or tested unless it was run and the evidence is in the repo.
3. Never invent performance, cost or quality results. Targets are written as targets; measurements record the date, machine, data volume and command.
4. Never claim HIPAA or any other compliance.
5. Keep public files vendor- and employer-neutral. Personal material goes in `private/` (ignored by Git).

## Data rules
- Synthetic data only, generated from a recorded random seed.
- Identifiers must be visibly fake (for example `SYN-PAT-000001`).
- Do not use real NPIs, SSNs, or CPT codes and descriptions (CPT is licensed by the AMA). Use invented procedure codes.
- Do not commit generated data beyond small fixtures (under 1 MB).

## Security rules
- No secrets in Git. Use `.env` (ignored) and commit `.env.example` with placeholders.
- IAM policies name specific actions and resources; no `*:*`.
- Before creating any billable cloud resource, state the expected cost and the teardown step, and get approval.

## Teaching style
- For each new technology or pattern: what it is, why here, one or two alternatives, and the main trade-off.
- Prefer small, readable steps over clever abstractions.

## Engineering conventions (apply from Phase 1)
- Python 3.12, type hints, `ruff` for lint and format, `pytest` for tests.
- TypeScript in strict mode; `eslint` and `vitest`.
- SQL: lowercase `snake_case`; tables prefixed `dim_`, `fact_`, `bridge_` in Gold.
- Pipelines must be idempotent: rerunning a batch must not change the result.
- Significant decisions go in `docs/adr/NNN-title.md` (context, decision, alternatives, consequences).
- Commit or push only when the owner asks.
