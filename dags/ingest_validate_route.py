import os
import sys
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Make the project root importable (for the shared `quality` package), both
# locally (<project>/dags/..) and in Docker (/opt/airflow/dags/.. = /opt/airflow)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'ingest_validate_route',
    default_args=default_args,
    description='Batch ingestion, validation, and routing of corrupted data',
    schedule_interval=timedelta(days=1),
    catchup=False
)

SOURCE_NAME = 'retail_ii'  # prefix for record_key values


def load_clean_rows(engine, df, batch_keys):
    """
    Idempotently load rows into clean_data, keyed by record_key.

    Every row of the batch (batch_keys: clean AND quarantined) is first
    deleted, then the clean rows are inserted, in a single transaction.
    Re-running a batch therefore REPLAYS it: no duplicates, and a row that
    is quarantined under the current rules cannot linger from an earlier
    run (its quarantined copy goes through remediation again). The unique
    index on clean_data.record_key enforces no-duplicates in the database too.
    """
    from sqlalchemy import text
    keys = list(batch_keys)
    with engine.begin() as conn:
        conn.execute(
            text("DELETE FROM clean_data WHERE record_key = ANY(:keys)"),
            {"keys": keys},
        )
        df.to_sql('clean_data', conn, if_exists='append', index=False)


def extract_batch(**kwargs):
    """
    TASK 1: Extract a batch of raw data from the source Excel file.
    
    In the MVP, we read the first 1000 rows. In a production setting,
    this would read chunks based on the Airflow execution date for
    incremental processing.
    """
    raw_file = './data/raw/online_retail_II.xlsx'
    
    # In a real scenario we'd read chunk by chunk based on execution date
    # For MVP, we'll just read a small sample (e.g., 1000 rows)
    df = pd.read_excel(raw_file, nrows=1000)

    # Give every row a stable, unique identity based on its position in the
    # source file (e.g. "retail_ii:17"). This key travels with the record
    # through quarantine, remediation and the audit log, and lets the
    # warehouse load be idempotent (re-running a batch replaces it instead
    # of appending duplicate copies). Note: Invoice is NOT unique per row,
    # since one invoice contains many line items.
    df.insert(0, 'record_key', [f"{SOURCE_NAME}:{i}" for i in range(len(df))])

    # Save the batch to an intermediate CSV for the next task
    batch_file = './data/raw/current_batch.csv'
    df.to_csv(batch_file, index=False)
    print(f"Extracted {len(df)} rows to {batch_file}")
    
def validate_and_route(**kwargs):
    """
    TASK 2: Validate the batch, then route records.

      1. Load the extracted batch
      2. Validate it with the shared quality module (quality/validation.py):
         the Great Expectations suite 'retail_quality_suite' (format, presence,
         encoding and range rules) plus a batch-level duplicate check.
         The same module is used by the agent loop and the evaluation, so all
         three apply identical rules.
      3. Split into clean (every rule passed) and quarantine (any rule failed)
      4. Generate GX Data Docs (HTML validation reports)
      5. Route clean records -> PostgreSQL `clean_data` (idempotent load)
      6. Route quarantined records -> CSV with an `error_trace` column that
         tells the AI agent exactly what is wrong with each row
    """
    import json
    from quality.validation import validate_frame, get_context

    batch_file = './data/raw/current_batch.csv'
    df = pd.read_csv(batch_file)

    # ─── STEP 2: Validate (GX suite + duplicate check) ────────────────
    summary, failing_rows = validate_frame(df, batch_id=kwargs.get('ds', 'manual_run'))
    context = get_context()

    print(f"\n{'='*60}")
    print(f"  VALIDATION RESULT: {'✅ ALL PASSED' if summary['success'] else '❌ FAILURES DETECTED'}")
    print(f"  Evaluated expectations: {summary['evaluated_expectations']}")
    print(f"  Successful: {summary['successful_expectations']}")
    print(f"  Failed: {summary['unsuccessful_expectations']}")
    print(f"{'='*60}\n")
    for rule, n in summary['rule_violations'].items():
        if n:
            print(f"  Rule '{rule}': {n} violations found")

    # ─── STEP 3: Split into Clean and Quarantine ──────────────────────
    bad_indices = set(failing_rows.keys())
    df_clean = df[~df.index.isin(bad_indices)]
    df_quarantine = df[df.index.isin(bad_indices)].copy()

    # Attach error traces to quarantined records
    # The AI agent (diagnoser.py) reads this column to understand what's wrong
    if not df_quarantine.empty:
        df_quarantine['error_trace'] = df_quarantine.index.map(
            lambda idx: json.dumps(failing_rows.get(idx, {}))
        )

    print(f"\n  Clean records:      {len(df_clean)}")
    print(f"  Quarantined records: {len(df_quarantine)}")

    # ─── STEP 4: Generate Data Docs (HTML validation reports) ─────────
    # GX auto-generates beautiful HTML reports showing:
    #   - Which expectations passed/failed
    #   - Statistics (counts, percentages)
    #   - Sample unexpected values
    # These are saved to gx/uncommitted/data_docs/local_site/
    # You can include screenshots of these in your dissertation!
    try:
        context.build_data_docs()
        print("\n  📊 Data Docs generated at: gx/uncommitted/data_docs/local_site/")
    except Exception as e:
        print(f"\n  Data Docs generation skipped: {e}")
    
    # ─── STEP 5: Route clean data to PostgreSQL ───────────────────────
    from sqlalchemy import create_engine
    try:
        # Use the Airflow database connection (resolves to 'postgres' hostname
        # inside Docker, falls back to localhost for local development)
        db_conn = os.environ.get(
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN',
            'postgresql+psycopg2://airflow:airflow@localhost:5432/airflow'
        )
        engine = create_engine(db_conn)
        
        # Prepare dataframe for SQL (match column names to db/init.sql schema)
        sql_df = df_clean.copy()
        sql_df.columns = [c.lower().replace(' ', '_') for c in sql_df.columns]
        sql_df['is_auto_resolved'] = False

        load_clean_rows(engine, sql_df, df['record_key'])
        print(f"Routed {len(df_clean)} clean records to PostgreSQL (idempotent load).")
    except Exception as e:
        print(f"Failed to write to Postgres: {e}")
        # Fallback to CSV for safety
        clean_dir = './data/clean'
        os.makedirs(clean_dir, exist_ok=True)
        df_clean.to_csv(f'{clean_dir}/clean_batch.csv', index=False)
    print(f"Routed {len(df_clean)} clean records.")
    
    # ─── STEP 6: Route corrupted data to Quarantine ───────────────────
    quarantine_dir = './data/quarantine'
    os.makedirs(quarantine_dir, exist_ok=True)
    if not df_quarantine.empty:
        df_quarantine.to_csv(f'{quarantine_dir}/quarantined_batch.csv', index=False)
        print(f"Quarantined {len(df_quarantine)} corrupted records.")
    else:
        print("No corrupted records found.")

t1 = PythonOperator(
    task_id='extract_batch',
    python_callable=extract_batch,
    dag=dag,
)

t2 = PythonOperator(
    task_id='validate_and_route',
    python_callable=validate_and_route,
    dag=dag,
)

t1 >> t2
