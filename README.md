# Agentic AI Data Remediation System

**Final Year Project — Mikhail Shaiful (22006311)**

An autonomous, AI-powered data quality remediation pipeline that uses LLM agents to diagnose and fix corrupted data records within a secure sandboxed environment.

## Architecture

```
Raw Data (Online Retail II)
    → Apache Airflow DAG (batch ingestion)
    → Rule-Based Validation (quality checks)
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
| `sandbox/executor.py` | Receives transformation commands via stdin, executes safely |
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
   cp .env.example .env
   # Add your OpenAI API key to .env
   ```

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

UCI Online Retail II dataset — ~500k transactional records from a UK-based online retailer (2009–2011).

## Security Model

- Transformations execute inside isolated Docker containers
- No network access (`network_mode: none`)
- Memory capped at 128MB
- Execution timeout of 10 seconds
- Constrained function library — no arbitrary code execution
