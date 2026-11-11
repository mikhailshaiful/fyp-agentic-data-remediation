# FYP Context Handoff — Agentic AI Data Remediation System

> **Purpose:** Paste this file's contents into a new Claude session (Claude.ai, Claude Code, or any LLM) to bring it fully up to speed on this project. All code is at `/Users/mikhailshaiful/Desktop/FYP`.

---

## Student & Deadlines

- **Student:** Mikhail Shaiful (ID: 22006311)
- **Dissertation & Technical Paper Due:** Friday, 14 November 2026
- **Viva Voce:** Monday, 24 November 2026

---

## Project Summary

An **autonomous, AI-powered data quality remediation pipeline** that:
1. Ingests batch data (UCI Online Retail II, ~45MB Excel) via Apache Airflow
2. Validates quality using **Great Expectations** (3 rules: Customer ID NOT NULL, Quantity > 0, Price >= 0)
3. Routes clean data → PostgreSQL warehouse, corrupted data → quarantine zone
4. Uses an **LLM agent (GPT-4o-mini via LangChain)** to diagnose data quality issues from error traces
5. Executes remediation transformations inside a **sandboxed Docker container** (no network, 128MB memory limit, 10s timeout, constrained function library only)
6. Re-validates via GX, retries up to 3 times with a feedback loop (diagnose → fix → re-validate)
7. Logs all interventions to an audit trail, viewable in a **Streamlit dashboard**

---

## Architecture Flow

```
Raw Data (online_retail_II.xlsx, 45MB)
    │
    ▼ Airflow DAG: extract_batch() — reads 1000-row batch
data/raw/current_batch.csv
    │
    ▼ validate_and_route() — Great Expectations validation
    │  Creates RuntimeBatchRequest → Validator → validate(result_format="COMPLETE")
    │  Generates HTML Data Docs at gx/uncommitted/data_docs/local_site/
    │
    ├── CLEAN (952 rows) → PostgreSQL `clean_data` table (fallback: data/clean/)
    │
    └── QUARANTINE (48 rows) → data/quarantine/quarantined_batch.csv
                                (each row has JSON `error_trace` column)
             │
             ▼ remediation_loop.py — per-row AI remediation
             │   For each quarantined row (max 3 attempts):
             │     1. AI Diagnoser (GPT-4o-mini) → structured Pydantic output
             │        → selects function_name, target_column, parameters
             │     2. Docker Sandbox (fyp-sandbox:latest) executes transformation
             │        → constrained to 5 pre-built functions
             │     3. GX Re-validation (validate_row_with_gx)
             │     4. If pass → insert to clean_data (is_auto_resolved=True)
             │        If fail → feed new error to agent, retry
             │     5. Audit log written to PostgreSQL `audit_log` table
             │
             ▼
Streamlit Dashboard (dashboard/app.py)
    - 4 KPI metrics: Clean Records, AI Interventions, Auto-Resolved, Resolution Rate
    - Tab 1: AI Repair Audit Trail (color-coded pass/fail)
    - Tab 2: Clean Data Warehouse view
    - Dark slate theme with 5s cache TTL
```

---

## File Map

| File | Purpose | Status |
|------|---------|--------|
| `dags/ingest_validate_route.py` | Airflow DAG — batch extraction + GX validation + routing | ✅ Complete |
| `agent/diagnoser.py` | LLM agent — GPT-4o-mini with Pydantic structured output | ✅ Complete |
| `agent/remediation_loop.py` | Retry loop — diagnose → sandbox → GX re-validate → audit | ✅ Complete |
| `sandbox/executor.py` | Docker container entry point — receives JSON via stdin | ✅ Complete |
| `sandbox/transformation_library.py` | 5 functions: strip_and_cast, regex_replace, type_coerce, null_impute, deduplicate | ✅ Complete |
| `sandbox/Dockerfile` | Python 3.11-slim, installs pandas, copies executor + library | ✅ Complete |
| `dashboard/app.py` | Streamlit dashboard — KPIs, audit trail, clean data view | ✅ Complete |
| `db/init.sql` | PostgreSQL schema — `clean_data` (9 cols + auto-resolve flag) + `audit_log` (7 cols) | ✅ Complete |
| `docker-compose.yml` | PostgreSQL 13, Airflow webserver + scheduler, LocalExecutor, init.sql mount | ✅ Complete |
| `gx/great_expectations.yml` | GX config — PandasExecutionEngine + RuntimeDataConnector datasource | ✅ Complete |
| `gx/expectations/retail_quality_suite.json` | 3 expectations: not_null(Customer ID), between(Quantity>0), between(Price>=0) | ✅ Complete |
| `verify.py` | End-to-end test — mocks Airflow, runs extract → GX validate → single-row tests | ✅ Complete |
| `README.md` | Project overview, architecture, setup, security model | ✅ Complete |
| `requirements.txt` | All dependencies (airflow, great-expectations, langchain-openai, streamlit, etc.) | ✅ Complete |
| `.gitignore` | Excludes .env, venv/, __pycache__/, large datasets, logs | ✅ Complete |
| `.env` | OpenAI API key (OPENAI_API_KEY=sk-...) | ✅ Present |

---

## Technology Stack

| Category | Technology |
|----------|-----------|
| Orchestration | Apache Airflow 2.9.1 (LocalExecutor) |
| Database | PostgreSQL 13 (Docker) |
| AI/LLM | OpenAI GPT-4o-mini via LangChain (langchain-openai) |
| Structured Output | Pydantic (TransformationFunction schema) |
| Data Validation | Great Expectations 0.18.12 (RuntimeDataConnector + PandasExecutionEngine) |
| Sandbox | Docker (Python 3.11-slim, network_mode=none, mem_limit=128m, timeout=10s) |
| Dashboard | Streamlit (dark theme) |
| Data Processing | pandas, openpyxl |
| ORM | SQLAlchemy + psycopg2 |
| Containerization | Docker Compose |
| Dataset | UCI Online Retail II (~500k transactions, 2009–2011) |

---

## What Was Done (Change Log)

### Session 1 (10 Nov 2026 evening)
1. **Full project audit** — read every source file, analyzed architecture, identified gaps
2. **5 hygiene fixes applied:**
   - Created `agent/__init__.py` and `sandbox/__init__.py`
   - Fixed `requirements.txt` (added streamlit, docker, python-dotenv, pydantic; removed unused langgraph)
   - Created `.gitignore`
   - Mounted `db/init.sql` in docker-compose.yml as `/docker-entrypoint-initdb.d/init.sql`
   - Created `README.md`
3. **Full Great Expectations integration (Option A):**
   - Configured `pandas_datasource` with `RuntimeDataConnector` in `gx/great_expectations.yml`
   - Created `gx/expectations/retail_quality_suite.json` with 3 formal expectations
   - Rewrote `validate_and_route()` in the Airflow DAG to use native GX validation with `result_format="COMPLETE"`, per-row error trace extraction, and Data Docs generation
   - Added `validate_row_with_gx()` in `remediation_loop.py` for single-row GX re-validation in the retry loop (with `mock_validate` fallback)
   - Updated `verify.py` to test end-to-end GX validation including single-row re-validation
   - Fixed import paths with try/except fallback for running from root or agent/ directory
4. **Verified end-to-end:** `verify.py` confirmed 952 clean / 48 quarantined, GX Data Docs generated, single-row validation works for both valid and corrupted records
5. **Updated status report:** Project raised from ~75-80% to ~95% completion

### Remaining Items (Not Yet Done)
- **Dissertation writing** — user will upload guidelines/format template
- **Technical paper writing** — user will upload format template
- **Viva presentation** — not started
- **Docker end-to-end test** — `docker compose up` not tested in this session (Postgres was down locally; DAG falls back to CSV)
- **OpenAI API key** — agent diagnose step fails with "Connection error" in sandboxed test (expected — no network in sandbox; works in Docker with proper network)
- **No unit tests** — only `verify.py` for integration testing
- **No git repo initialized** — `.gitignore` created but `git init` not run

---

## Key Design Decisions

1. **Why GPT-4o-mini?** — Cost-efficient for high-volume per-row remediation; structured output via Pydantic ensures reliable parsing
2. **Why constrained transformation library?** — Security: the LLM cannot execute arbitrary code; it must select from 5 pre-built functions (strip_and_cast, regex_replace, type_coerce, null_impute, deduplicate)
3. **Why Docker sandbox?** — Defense-in-depth: even with constrained functions, execution happens in an isolated container with no network, 128MB memory limit, and 10-second timeout
4. **Why RuntimeDataConnector?** — Allows passing in-memory DataFrames to GX instead of requiring files on disk; essential for the remediation loop's single-row re-validation
5. **Why CSV fallback?** — PostgreSQL may not be running during development; clean data falls back to CSV files

---

## Suggested Dissertation Structure

1. Introduction (background, problem statement, objectives, scope)
2. Literature Review (data quality, automated remediation, LLM agents, sandboxed execution, Airflow)
3. Methodology (architecture, tech stack, dataset, validation rules, AI agent design, sandbox security, feedback loop)
4. Implementation (DAG, GX validation, AI diagnoser, sandbox executor, transformation library, dashboard)
5. Results & Discussion (pipeline results, remediation rates, agent decisions, performance, security analysis)
6. Conclusion & Future Work (GX checkpoints, multi-dataset, agent memory, production deployment)

## Suggested Technical Paper Title

> "An Agentic LLM Approach to Autonomous Data Quality Remediation in ETL Pipelines"

---

### Session 2 (11 Nov 2026 morning): run-through + small fixes
Ran every component live. Found and fixed:
1. **Airflow DAG had never worked inside Docker**: the container installed Great Expectations 1.22 (unpinned), which can't read the 0.18 config. Fixed: `docker-compose.yml` now uses `apache/airflow:2.9.1-python3.11` and pins `great-expectations==0.18.12`; obsolete `version:` line removed.
2. **Duplicate rows in clean_data** (952 x 3 = 2,856): every run appended. Fixed: stable `record_key` per source row (`retail_ii:<row>`), unique index, idempotent delete-then-insert load. Migration: `db/migrate_001_record_key.sql`; backup of old rows in `db/backups/`.
3. **Sandbox had never worked**: payload sent over stdin never reached EOF, so every call hung until timeout and leaked the container. Fixed: payload passed via the `SANDBOX_PAYLOAD` env var; the container is always force-removed (`finally`), timeout returns a clear error.
4. **audit_log record_id was the Invoice number** (not unique per row): now uses record_key; agent can't see or modify the key.
5. **Dashboard auto-resolution rate** divided by attempts. Now distinct resolved records / distinct attempted records (matches interim report Table 4.1).
6. Retry-loop logging bug: a failed attempt could log the previous attempt's function. Fixed.
7. GX re-validation feedback said "Invalid value: N/A" for wrong-type values; now reports value and type (e.g. `'12' (type str)`).
8. `resolved_at` is now set on auto-resolved rows.

Verified: DAG runs twice in Airflow → 952 rows both times; sandbox runs a real fix in ~1s; hanging regex killed at 10s with 0 leftover containers; dashboard shows the new KPIs.
Then cleared audit_log (288 old Sep API_ERROR rows backed up to `db/backups/audit_log_before_clear_2026-11-11.csv`).
Still open: OpenAI credits exhausted; fault injection, baseline and metrics (Objective 3) not built.

### Session 3 (11 Nov 2026): Git + GitHub
- Private repo: https://github.com/mikhailshaiful/fyp-agentic-data-remediation (branch `main`)
- Commits use the GitHub noreply email (not personal Gmail).
- `.gitignore` excludes `.env`, `FYP docs/` (signed forms), `db/backups/`, generated `data/` CSVs, the dataset, Excel `~$` lock files.
- Workflow from now on: commit after each piece of work (fault injection, baseline, evaluation) so the history shows real progress. Never backdate commits.

### Session 4 (11 Nov 2026): fault injection + rule-based baseline (Objective 3)
- `quality/validation.py`: shared validation (DAG, agent loop, evaluation). Fixes a GX 0.18 flaw: range rules crash on text values and silently pass rows; numeric columns are now validated as text (`<col>__raw`, regex) and as numbers (range).
- GX suite extended: Quantity/Price format + presence rules, Description mojibake rule. Batch duplicate check (pandas). Native first-1000 batch now 924 clean / 76 quarantined (28 real exact duplicates found).
- Stage 0: 1,067,371 raw -> 776,577 clean (72.8%), rules R1-R7 in `results/stage0_report.csv`; 2,000-row seeded sample.
- Injection: 200 faults (40/category), 29 novel variants. Baseline results (`results/baseline_summary.csv`): detection 100%, 0 false positives; auto-resolution 92.0%, repair accuracy 71.2%, end-to-end 65.5%, 53 silent corruptions (40 null->UNKNOWN, 13 novel currency); anticipated 100% correct, novel 0% correct; ~0.5 ms/record.
- Agent loop: deduplicate now returns "dropped"; a drop is accepted only for records flagged as duplicates. Prompt explains the `_record` key.
- Next: `evaluation/run_agent.py` (same batch + scoring) once OpenAI credits are topped up.
