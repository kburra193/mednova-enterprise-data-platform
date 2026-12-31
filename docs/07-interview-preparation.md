# 07. Interview preparation

## STAR method

| Letter | Meaning | Tip |
|---|---|---|
| **S** Situation | Context | Two sentences |
| **T** Task | Your responsibility | Say "I", and be specific |
| **A** Action | What you did and why | Most of the time goes here; include a rejected alternative |
| **R** Result | What happened | Only real, measured outcomes; add what you learned |

Always say early: *"This is a personal project with synthetic data."* A portfolio project shows how you think and build. It is not client experience or years of production work, and should not be presented as either.

## Story drafts

Situation and Task describe the plan. **Action and Result stay empty until the work is done.**

| Story | Situation | Task | Action / Result | Fill after |
|---|---|---|---|---|
| Idempotent ingestion | Fictional facilities may resend files | Make reruns safe | *pending* | Phase 3 |
| Trust in numbers | Disputed totals in the scenario | Reconcile and quarantine | *pending* | Phase 4 |
| Late and duplicate events | At-least-once delivery | Correct status despite disorder | *pending* | Phase 6 |
| Cost control | Limited budget and trial credits | Deliver cloud path under target | *pending* | Phase 8 |
| Failure and recovery | A broken run | Restore without manual cleanup | *pending* | Phase 4 or 8 |
| A mistake I made | *record a real one when it happens* | | *pending* | any |

Keep a short build journal (problem, options, decision, evidence). Real stories come from it.

## What you can honestly say today

> "I have designed, but not yet built, a claims data platform for a fictional five-hospital system. I sized the workload, and I can explain why its volume alone would not require Spark, and why I am using it anyway."

## Questions to practise

**Architecture**
1. *500,000 claims a month: do you need Spark?* No, not for volume. Explain the arithmetic, the reasons for including it and the simpler option.
2. *Why both PostgreSQL and Snowflake?* Transactions versus analytics.
3. *Why MongoDB when PostgreSQL has `jsonb`?* Say `jsonb` would work; explain the choice.
4. *What would you change for production?* Orchestrator, table format, private networking, SSO, DR, environments.

**Data engineering**
5. How do you make a pipeline idempotent?
6. ETL versus ELT: which did you use where, and why?
7. What is data skew, and how would you detect and fix it in Spark?
8. Watermark extraction versus CDC: what does a watermark miss?
9. How do you handle late-arriving dimensions?

**Modelling**
10. What is the grain of `fact_claim`, and what breaks if you join it to lines and sum?
11. SCD Type 1 versus Type 2.

**Cloud and operations**
12. Kinesis versus SQS versus Kafka.
13. When is Lambda the wrong tool?
14. How do you design least-privilege IAM for one Lambda?
15. A dashboard total is wrong on Monday morning. Walk through your investigation.

**Consulting**
16. A client wants real-time everything. How do you respond?
17. Two departments define denial rate differently. What do you do?
18. How would you mentor a junior engineer through their first pipeline?

## Answer frame for design questions

Clarify the goal, state assumptions, estimate volume, propose the simplest design, name trade-offs, then cover security, quality, failure and cost.

## Demo script (after Phase 5, about 5 minutes)

1. Business problem (30 s)
2. Architecture diagram (60 s)
3. Run a batch containing injected defects (90 s)
4. Quarantine and reconciliation (60 s)
5. Dashboard (30 s)
6. Trade-offs and what is not built (30 s)
