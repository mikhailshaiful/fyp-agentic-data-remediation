# Agentic AI Data Remediation System

**Final Year Project — Mikhail Shaiful (22006311)**

Repository: https://github.com/mikhailshaiful/fyp-agentic-data-remediation (private)

Documentation: [Change log](docs/CHANGELOG.md) (every change, why, before/after) · [Viva study guide](docs/VIVA_STUDY_GUIDE.md) (all theory + likely questions)

An autonomous, AI-powered data quality remediation pipeline that uses LLM agents to diagnose and fix corrupted data records within a secure sandboxed environment.

## Architecture

```
Raw Data (Online Retail II)
    → Apache Airflow DAG (batch ingestion)
    → Great Expectations validation (8 rules + batch duplicate check)
    ├── Clean → PostgreSQL data warehouse
    └── Corrupted → Quarantine Zone
                    → AI Agent (GPT-4o-mini via LangChain)
                    → Sandboxed Docker Execution
                    → Re-validation (up to 3 retries)
                    → Audit Trail + Streamlit Dashboard
```

## Key Components

| Component | Description |
|-----------|-------------|
| `dags/ingest_validate_route.py` | Airflow DAG — extracts batches, validates, routes clean/corrupted records |
| `agent/diagnoser.py` | LLM agent using GPT-4o-mini with structured Pydantic output |
| `agent/remediation_loop.py` | Retry loop — diagnose → sandbox fix → re-validate → audit log |
| `sandbox/executor.py` | Receives the transformation request via the `SANDBOX_PAYLOAD` env var, executes it inside the container |
| `sandbox/transformation_library.py` | 5 constrained functions: strip-and-cast, regex-replace, type-coerce, null-impute, deduplicate |
| `dashboard/app.py` | Streamlit dashboard with KPIs and audit trail |
| `db/init.sql` | PostgreSQL schema for `clean_data` and `audit_log` tables |
| `gx/` | Great Expectations configuration |

## Technology Stack

- **Orchestration:** Apache Airflow 2.9.1
- **Database:** PostgreSQL 13
- **AI/LLM:** OpenAI GPT-4o-mini via LangChain
- **Data Validation:** Great Expectations 0.18.12
- **Sandbox:** Docker (Python 3.11-slim, no network, 128MB memory limit, 10s timeout)
- **Dashboard:** Streamlit
- **Data Processing:** pandas, openpyxl
- **Schema Validation:** Pydantic

## Setup

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- OpenAI API key

### Quick Start

1. **Clone and configure:**
   ```bash
   git clone https://github.com/mikhailshaiful/fyp-agentic-data-remediation.git
   cd fyp-agentic-data-remediation
   cp .env.example .env
   # Add your OpenAI API key to .env
   ```
   Then download the dataset (not stored in the repo, see **Dataset** below) and place
   `online_retail_II.xlsx` in `data/raw/`.

2. **Start all services:**
   ```bash
   docker compose up -d
   ```

3. **Access Airflow UI:**
   Open `http://localhost:8080` (default credentials: airflow/airflow)

4. **Run the remediation loop:**
   ```bash
   cd agent
   python remediation_loop.py
   ```

5. **View the dashboard:**
   ```bash
   streamlit run dashboard/app.py
   ```

## Dataset

UCI Online Retail II dataset — ~1.07 million transaction line items from a UK-based online retailer (Dec 2009 – Dec 2011), in two yearly sheets.

The dataset is not committed to this repository (45 MB). Download it from the UCI Machine Learning Repository:
https://archive.ics.uci.edu/dataset/502/online+retail+ii, unzip it, and place `online_retail_II.xlsx` in `data/raw/`.

## Security Model

- Transformations execute inside isolated Docker containers
- No network access (`network_mode: none`)
- Memory capped at 128MB
- Execution timeout of 10 seconds
- Constrained function library — no arbitrary code execution

## Evaluation (Objective 3)

Reproducible benchmark of autonomous remediation against a static rule-based baseline
(seed and sizes in `evaluation/config.py`):

| Step | Script | Output |
|------|--------|--------|
| Stage 0 ground truth | `evaluation/stage0_ground_truth.py` | `results/stage0_report.csv`, `data/eval/ground_truth.csv` |
| Fault injection (5 categories, anticipated / novel variants) | `evaluation/inject_faults.py` | `data/eval/injected_batch.csv`, `data/eval/fault_manifest.csv` |
| Rule-based baseline + scoring | `evaluation/run_baseline.py` | `results/baseline_*.csv/json` |
| Agent (GPT-4o-mini + sandbox) + same scoring | `evaluation/run_agent.py` | `results/agent_*.csv/json` |
| Baseline vs agent tables, figures, McNemar test | `evaluation/compare.py` | `results/comparison/` |

```bash
venv/bin/python -m evaluation.run_baseline
venv/bin/python -m evaluation.run_agent --agent mock   # free harness test (no API calls)
venv/bin/python -m evaluation.run_agent                # real agent run (OpenAI credits + Docker)
venv/bin/python -m evaluation.compare                  # dissertation tables + figures
```

The agent run stops without scoring if the API is unavailable, saves progress after every
record, and resumes when re-run.

All components share one validation module, `quality/validation.py` (Great Expectations
suite `retail_quality_suite` + batch duplicate check), so the pipeline, the agent and
the evaluation judge records by identical rules.
