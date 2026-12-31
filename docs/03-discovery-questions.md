# 03. Discovery questions

In consulting, discovery comes before design. Each question has a **why it matters** and a **working assumption**, so the project can proceed without a real client. Assumptions are invented and should be revisited if changed.

## Business

| # | Question | Why it matters | Working assumption |
|---|---|---|---|
| B1 | Which decision is too slow today? | Sets the first thing to build | Denial follow-up |
| B2 | Who defines "denial rate" and "clean claim"? | Conflicting definitions destroy trust | Revenue cycle director |
| B3 | How fresh must data be, and what happens if it is late? | Batch versus streaming cost | Daily; status events within minutes |
| B4 | What does success look like in six months? | Acceptance criteria | One trusted dashboard for all hospitals |
| B5 | What is the budget and who operates the result? | Limits the tool choices | Small team of two engineers |

## Sources and data

| # | Question | Why it matters | Working assumption |
|---|---|---|---|
| D1 | What systems produce claims, and in what formats? | Connector design | CSV from 3 hospitals, JSON from 2 |
| D2 | What uniquely identifies a claim? | Deduplication and merges | `facility_code` + `claim_number` + `claim_version` |
| D3 | How are corrections, voids and resubmissions sent? | History logic | New version with a higher number |
| D4 | How late can records arrive? | Watermarks and reprocessing window | Up to 14 days for batch |
| D5 | Is there a master patient index? | Matching the same person across hospitals | No; matching across hospitals is out of scope |
| D6 | Can source databases support change data capture? | CDC versus watermark | No; use `updated_at` watermarks |
| D7 | Are hard deletes possible at source? | Watermarks miss deletes | No; voids are status changes |
| D8 | What are known quality problems? | Rule design | Duplicates, missing IDs, bad dates, unknown codes |

## Security, privacy and governance

| # | Question | Why it matters | Working assumption |
|---|---|---|---|
| S1 | Which fields are sensitive? | Masking and access | Name, birth date, address, member ID, diagnosis |
| S2 | Who may see identified data? | Role design | Billing operations for their own facility only |
| S3 | Retention and deletion obligations? | Lifecycle rules | 7 years in design; not implemented |
| S4 | Are business associate agreements in place with cloud vendors? | Required for real PHI | Not applicable: synthetic data |
| S5 | Is audit logging of access required? | Logging design | Yes |

## Technical and delivery

| # | Question | Why it matters | Working assumption |
|---|---|---|---|
| T1 | Existing cloud and warehouse? | Avoid a second platform | AWS and Snowflake |
| T2 | Skills of the team that will maintain it? | Choose tools they can run | SQL strong, Python moderate |
| T3 | Existing orchestrator, CI and monitoring? | Reuse | None |
| T4 | Network restrictions? | Private connectivity design | Public endpoints acceptable for the demo |
| T5 | Recovery expectations? | DR design and cost | RPO 24 h, RTO 4 h |
| T6 | What volume growth is expected? | Scaling design | 20% per year |

## Running a discovery session

1. Start with the business decision, not the technology.
2. Ask for a sample file and a report people dispute.
3. Repeat back what you heard, and record assumptions with an owner.
4. Close with risks, unknowns and the next step.
