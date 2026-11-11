import os
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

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


def load_clean_rows(engine, df):
    """
    Idempotently load rows into clean_data, keyed by record_key.

    Rows whose record_key already exists are deleted and re-inserted in a
    single transaction, so re-running the same batch never creates
    duplicates. The unique index on clean_data.record_key enforces this at
    the database level as well.
    """
    from sqlalchemy import text
    keys = df['record_key'].tolist()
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
    TASK 2: Validate the batch using Great Expectations, then route records.
    
    This function implements the core validation pipeline:
    
      1. Load the extracted batch into a pandas DataFrame
      2. Initialize the GX DataContext (reads gx/great_expectations.yml)
      3. Create a RuntimeBatchRequest to pass our DataFrame into GX
      4. Obtain a Validator that connects our data to the expectation suite
      5. Run validation with COMPLETE result format (to get per-row failures)
      6. Parse results: identify which rows failed, which rules they broke
      7. Split into clean (all rules passed) and quarantine (any rule failed)
      8. Route clean records → PostgreSQL data warehouse
      9. Route quarantine records → CSV with error traces for the AI agent
     10. Generate GX Data Docs (HTML validation reports)
    
    CLEAN records go to the PostgreSQL `clean_data` table.
    CORRUPTED records go to data/quarantine/ with an error_trace column
    that tells the AI agent exactly what went wrong with each row.
    """
    import json
    import great_expectations as gx
    from great_expectations.core.batch import RuntimeBatchRequest
    
    batch_file = './data/raw/current_batch.csv'
    df = pd.read_csv(batch_file)
    
    # ─── STEP 1: Initialize the Great Expectations DataContext ────────
    # The DataContext is the central entry point for GX. It reads the
    # configuration from gx/great_expectations.yml, which defines:
    #   - datasources (where data lives — our RuntimeDataConnector)
    #   - stores (where to save expectations, validation results)
    #   - data_docs_sites (where to generate HTML reports)
    context = gx.get_context(context_root_dir='./gx')
    print("Great Expectations DataContext initialized.")
    
    # ─── STEP 2: Create a RuntimeBatchRequest ─────────────────────────
    # A RuntimeBatchRequest tells GX: "Here is a pandas DataFrame I want
    # you to validate." Instead of pointing to a file path, we pass the
    # DataFrame directly via runtime_parameters.
    #
    # Key parameters:
    #   - datasource_name: matches the datasource in great_expectations.yml
    #   - data_connector_name: the RuntimeDataConnector we configured
    #   - data_asset_name: a logical name for this data (for tracking)
    #   - runtime_parameters: the actual DataFrame to validate
    #   - batch_identifiers: tags for this specific batch run
    batch_request = RuntimeBatchRequest(
        datasource_name="pandas_datasource",
        data_connector_name="runtime_data_connector",
        data_asset_name="retail_batch",
        runtime_parameters={"batch_data": df},
        batch_identifiers={"batch_id": kwargs.get('ds', 'manual_run')},
    )
    
    # ─── STEP 3: Get a Validator ──────────────────────────────────────
    # The Validator connects our data (the batch) to an expectation suite
    # (retail_quality_suite). Think of it as: Validator = Data + Rules.
    # It's the object that actually executes the validation checks.
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name="retail_quality_suite",
    )
    print("Validator created — linked to 'retail_quality_suite'.")
    
    # ─── STEP 4: Run Validation ───────────────────────────────────────
    # result_format="COMPLETE" is critical — it tells GX to return:
    #   - unexpected_index_list: row indices that FAILED each expectation
    #   - unexpected_list: the actual invalid values in those rows
    # Without COMPLETE, GX would only return aggregate stats (counts/%).
    # We need per-row data to build the error traces for the AI agent.
    results = validator.validate(result_format="COMPLETE")
    
    print(f"\n{'='*60}")
    print(f"  GX VALIDATION RESULT: {'✅ ALL PASSED' if results.success else '❌ FAILURES DETECTED'}")
    print(f"  Evaluated expectations: {results.statistics['evaluated_expectations']}")
    print(f"  Successful: {results.statistics['successful_expectations']}")
    print(f"  Failed: {results.statistics['unsuccessful_expectations']}")
    print(f"{'='*60}\n")
    
    # ─── STEP 5: Parse Results — Build Per-Row Error Traces ───────────
    # GX results are organized per-EXPECTATION (per-column), not per-row.
    # For example, GX tells us: "Rows [5, 12, 99] have null Customer ID"
    #                     and: "Rows [3, 5, 200] have Quantity <= 0"
    #
    # But our AI agent needs per-ROW error traces:
    #   Row 5 → {"Customer ID": "Null value detected", "Quantity": "Invalid..."}
    #
    # So we aggregate across all expectations to build the per-row map:
    failing_rows = {}  # {row_index: {column_name: error_message}}
    
    for exp_result in results.results:
        if not exp_result.success:
            config = exp_result.expectation_config
            column = config.kwargs.get("column", "unknown")
            exp_type = config.expectation_type
            
            # unexpected_index_list: indices of rows that VIOLATED this rule
            unexpected_indices = exp_result.result.get("unexpected_index_list", [])
            # unexpected_list: the actual bad values at those indices
            unexpected_values = exp_result.result.get("unexpected_list", [])
            
            print(f"  Rule '{exp_type}' on '{column}': "
                  f"{len(unexpected_indices)} violations found")
            
            for i, idx in enumerate(unexpected_indices):
                if idx not in failing_rows:
                    failing_rows[idx] = {}
                
                # Build human-readable error messages matching the format
                # the AI agent expects (same structure as before)
                if exp_type == "expect_column_values_to_not_be_null":
                    failing_rows[idx][column] = "Null value detected"
                elif exp_type == "expect_column_values_to_be_between":
                    val = unexpected_values[i] if i < len(unexpected_values) else "N/A"
                    min_val = config.kwargs.get("min_value")
                    strict = config.kwargs.get("strict_min", False)
                    op = ">" if strict else ">="
                    failing_rows[idx][column] = (
                        f"Invalid value: {val} (Must be {op} {min_val})"
                    )
    
    # ─── STEP 6: Split into Clean and Quarantine ──────────────────────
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
    
    # ─── STEP 7: Generate Data Docs (HTML validation reports) ─────────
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
    
    # ─── STEP 8: Route clean data to PostgreSQL ───────────────────────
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

        load_clean_rows(engine, sql_df)
        print(f"Routed {len(df_clean)} clean records to PostgreSQL (idempotent load).")
    except Exception as e:
        print(f"Failed to write to Postgres: {e}")
        # Fallback to CSV for safety
        clean_dir = './data/clean'
        os.makedirs(clean_dir, exist_ok=True)
        df_clean.to_csv(f'{clean_dir}/clean_batch.csv', index=False)
    print(f"Routed {len(df_clean)} clean records.")
    
    # ─── STEP 9: Route corrupted data to Quarantine ───────────────────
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
