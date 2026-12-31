# 09. Milestone 1: synthetic data foundation

## What it does

```mermaid
flowchart LR
    C[generator.toml<br/>seed and rates] --> R[Reference data]
    R --> T[Clean claims and events]
    T --> D[Defect injector]
    D --> F[CSV and JSON files]
    D --> M[Defect manifest]
    F --> V[Validator]
    V --> X{Matches<br/>manifest?}
    M --> X
```

## Results with default settings (seed 42)

| Measure | Value |
|---|---|
| Unique claims | 17,000 |
| Claim versions (includes 374 adjustments) | 17,374 |
| Delivered claim records (includes duplicates) | 17,561 |
| Status events | 48,318 |
| Injected defects / detected | 663 / 663, no extras |

## Components

| Component | In plain words | Why it is needed | Alternatives | Trade-off |
|---|---|---|---|---|
| `src/` package and `pyproject.toml` | A standard Python project layout | Tests run against the installed package, as users would get it | Loose scripts; Poetry or uv | More setup than a script |
| Virtual environment and `constraints.txt` | A private set of packages at known versions | Same tools on every machine | Lock files with uv or Poetry; Docker | Only direct tools are pinned, not every sub-dependency |
| Seeded generator | Random-looking data that repeats exactly | Bugs can be reproduced and totals compared | Faker, Synthea, sampled real data (not acceptable) | Full control, but less realistic than Synthea |
| Separate random streams | Reference, claims, events and defects each have their own dice | Changing a defect rate does not reshuffle everything | One shared generator | Slightly more code |
| Standard library only | No runtime dependencies | Library upgrades cannot silently change the data | pandas, Faker | More code by hand |
| Money as integer cents | 12.34 is stored as 1234 | Floating point cannot hold many decimals exactly | `Decimal` everywhere | Must format at the edges |
| CSV and nested JSON sources | Two hospital layouts with different names | Real integration work is mapping differences | One format | Mapping needed in Silver |
| Defect injector and manifest | Deliberate errors plus an answer key | Proves quality rules catch what they should | Hand-written fixtures; property-based tests | Only finds problems we thought of |
| Validator | Reads the files and applies the rules | Tests the data contract before Spark exists | Great Expectations, Soda | Rules will be written again in Spark |
| Unit and data tests | Automatic checks of code and of output | Safe to change things later | Manual inspection | Tests need upkeep |
| GitHub Actions | A fresh machine runs the checks on each push | "Works on my laptop" is not evidence | GitLab CI, Jenkins | Slower feedback than local |
| Windows and Linux test jobs | The same fingerprint test on both | Proves the output is portable | Linux only | Extra CI time |
| PySpark smoke test | Spark reads both layouts, writes Parquet, queries with Spark SQL | Finds Java or Spark problems before Milestone 2 | DuckDB, pandas | Not yet a pipeline |
| Secret scan | Looks for keys and passwords | The repository is public | gitleaks, GitHub secret scanning | Pattern based, can miss things |

## Simplifications

- A claim is paid on the day it is adjudicated, so there is no separate paid date.
- Version 2 means a corrected claim; its line units increase by one on the first line.
- One diagnosis per claim, so the bridge table in the data model is deferred.
- Amounts, rates and codes are uniform inventions with no clinical realism.
- Patients have no names or addresses.

## Limitations

- There is no Bronze, Silver, Gold, API or UI yet.
- Spark has run only in CI, not on the development laptop.
- The injector and validator share an author, so their agreement shows consistency, not coverage of real-world errors.
- DQ-08 (late arrival) and DQ-10 (reconciliation) are not implemented.
- Events are a file, not a stream.

## Evidence

[CI run history](https://github.com/kburra193/mednova-enterprise-data-platform/actions/workflows/ci.yml). Each Spark job posts notices with the Spark and Java versions, dataset counts and the manifest fingerprint. The default dataset's fingerprint (`42d6ae9325fcc390`) was the same on Windows and on Linux CI.
