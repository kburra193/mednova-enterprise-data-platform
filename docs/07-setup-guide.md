# 07. Setup guide

## What you need

| Task | Python 3.12 | Git | Java 17+ |
|---|---|---|---|
| Generate, validate, test | Yes | Yes | No |
| Spark tests | Yes | Yes | Yes |

## Windows (PowerShell)

```powershell
git clone https://github.com/kburra193/mednova-enterprise-data-platform.git
cd mednova-enterprise-data-platform
py -3.12 -m venv .venv
.\.venv\Scripts\python -m pip install -e ".[dev]" -c constraints.txt
.\.venv\Scripts\python -m mednova.generator
.\.venv\Scripts\python -m mednova.validation
.\.venv\Scripts\python -m pytest
```

Calling `.venv\Scripts\python` directly avoids having to activate the environment, which PowerShell may block.

Without Java or PySpark, the Spark tests are reported as **skipped**. That is expected.

## Linux or Codespaces

In GitHub: **Code → Codespaces → Create codespace on main**. The dev container has not yet been tested; if Java or the packages are missing, run the install line yourself. Stop the codespace when you finish.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,spark]" -c constraints.txt
REQUIRE_SPARK=1 pytest -s
python -m mednova.generator
python -m mednova.pipeline
python -m mednova.pipeline.query
```

## Generator options

Defaults are in [config/generator.toml](../config/generator.toml).

```powershell
.\.venv\Scripts\python -m mednova.generator --claims 1000 --seed 7 --out data/small
.\.venv\Scripts\python -m mednova.generator --no-defects --out data/clean
.\.venv\Scripts\python -m mednova.generator --defect-rate date_order=0.05
.\.venv\Scripts\python -m mednova.validation data/small
```

## Checks that CI runs

```powershell
.\.venv\Scripts\python -m ruff check .
.\.venv\Scripts\python -m ruff format --check .
.\.venv\Scripts\python -m pytest -m "not spark"
git ls-files -z | xargs -0 .venv/Scripts/detect-secrets-hook   # Git Bash
```

## Output layout

```text
data/raw/
  reference/   facilities, payers, providers, patients, code lists (CSV)
  claims/      HSP01-HSP03: claims.csv + claim_lines.csv
               HSP04-HSP05: claims.ndjson (nested, different field names)
  events/      claim_status_events.ndjson
  manifest/    defects.csv (ground truth), manifest.json (row counts and SHA-256)
```

The pipeline writes to `lake/` ([layout](10-milestone-2.md#run-it)). `data/` and `lake/` are ignored by Git: anyone can regenerate it from the seed.
