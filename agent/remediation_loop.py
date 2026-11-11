import os
import json
import time
import pandas as pd
import docker
from pydantic import BaseModel
from dotenv import load_dotenv
try:
    from agent.diagnoser import setup_agent
except ImportError:
    from diagnoser import setup_agent
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest

load_dotenv()

MAX_RETRIES = 3
SANDBOX_TIMEOUT_S = 10


def load_resolved_row(engine, cleaned_row, record_key):
    """
    Idempotently insert an auto-resolved row into clean_data.
    Any existing row with the same record_key is replaced, so re-running
    the remediation loop never creates duplicates.
    """
    from sqlalchemy import text
    clean_df = pd.DataFrame([cleaned_row])
    clean_df.columns = [c.lower().replace(' ', '_') for c in clean_df.columns]
    clean_df['record_key'] = record_key
    clean_df['is_auto_resolved'] = True
    clean_df['resolved_at'] = pd.Timestamp.now()
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM clean_data WHERE record_key = :k"),
                     {"k": record_key})
        clean_df.to_sql('clean_data', conn, if_exists='append', index=False)

def build_sandbox_image(client):
    """Builds the sandbox docker image if it doesn't exist."""
    print("Building sandbox Docker image...")
    # Sandbox directory is one level up from agent/
    sandbox_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '../sandbox'))
    try:
        image, logs = client.images.build(path=sandbox_dir, tag="fyp-sandbox:latest", rm=True)
        print("Sandbox image built successfully.")
        return image
    except Exception as e:
        print(f"Failed to build sandbox image: {e}")
        raise

def run_in_sandbox(client, row_data, function_name, target_column, parameters):
    """Executes the transformation inside the Docker sandbox."""
    payload = {
        "row_data": row_data,
        "function_name": function_name,
        "target_column": target_column,
        "parameters": parameters
    }
    
    # The payload is passed as an environment variable (entrypoint: executor.py).
    # The previous stdin-over-socket approach never delivered EOF, so every
    # sandbox call hung until the timeout.
    container = None
    try:
        # Run container without network access, with strict memory limits
        container = client.containers.run(
            "fyp-sandbox:latest",
            environment={"SANDBOX_PAYLOAD": json.dumps(payload, default=str)},
            network_mode="none",
            mem_limit="128m",
            detach=True
        )

        # Wait for completion (max 10 seconds)
        try:
            result = container.wait(timeout=SANDBOX_TIMEOUT_S)
        except Exception:
            return {"status": "error",
                    "message": f"Sandbox timed out after {SANDBOX_TIMEOUT_S}s"}
        logs = container.logs().decode('utf-8')

        if result['StatusCode'] != 0:
            return {"status": "error", "message": f"Container failed: {logs}"}

        return json.loads(logs)

    except Exception as e:
        return {"status": "error", "message": f"Sandbox execution error: {e}"}
    finally:
        # Always remove the container, including after a timeout or crash,
        # so runaway sandboxes are killed and never pile up.
        if container is not None:
            try:
                container.remove(force=True)
            except Exception:
                pass

_gx_context = None

def get_gx_context():
    global _gx_context
    if _gx_context is None:
        gx_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '../gx'))
        _gx_context = gx.get_context(context_root_dir=gx_dir)
    return _gx_context

def validate_row_with_gx(row):
    """
    Validates a remediated candidate record using Great Expectations 
    against the locked 'retail_quality_suite'.
    """
    try:
        context = get_gx_context()
        df = pd.DataFrame([row])
        batch_request = RuntimeBatchRequest(
            datasource_name="pandas_datasource",
            data_connector_name="runtime_data_connector",
            data_asset_name="remediation_candidate",
            runtime_parameters={"batch_data": df},
            batch_identifiers={"batch_id": f"remediation_record_{time.time()}"},
        )
        validator = context.get_validator(
            batch_request=batch_request,
            expectation_suite_name="retail_quality_suite",
        )
        results = validator.validate(result_format="COMPLETE")
        
        errors = {}
        for exp_result in results.results:
            if not exp_result.success:
                config = exp_result.expectation_config
                column = config.kwargs.get("column", "unknown")
                exp_type = config.expectation_type
                unexpected_values = exp_result.result.get("unexpected_list", [])
                # GX leaves unexpected_list empty when the value has the wrong
                # TYPE (e.g. the string "12"); report the actual value and type
                # so the agent's next attempt knows to coerce it.
                if unexpected_values:
                    val = unexpected_values[0]
                else:
                    raw = row.get(column)
                    val = f"{raw!r} (type {type(raw).__name__})"
                
                if exp_type == "expect_column_values_to_not_be_null":
                    errors[column] = "Null value detected"
                elif exp_type == "expect_column_values_to_be_between":
                    min_val = config.kwargs.get("min_value")
                    strict = config.kwargs.get("strict_min", False)
                    op = ">" if strict else ">="
                    errors[column] = f"Invalid value: {val} (Must be {op} {min_val})"
                else:
                    errors[column] = f"Failed expectation: {exp_type}"
                    
        if errors:
            return False, json.dumps(errors)
        return True, None
    except Exception as e:
        # Fallback to local rule evaluation if GX encounters an environment issue
        return mock_validate(row)

def mock_validate(row):
    """Fallback validation if GX context cannot be loaded."""
    errors = {}
    if pd.isnull(row.get('Customer ID')): 
        errors['Customer ID'] = 'Null value detected'
    
    qty = row.get('Quantity')
    if qty is not None:
        try:
            if float(qty) <= 0: errors['Quantity'] = f"Invalid value: {qty} (Must be > 0)"
        except:
            errors['Quantity'] = f"Not a number: {qty}"
            
    price = row.get('Price')
    if price is not None:
        try:
            if float(price) < 0: errors['Price'] = f"Invalid value: {price} (Must be >= 0)"
        except:
            errors['Price'] = f"Not a number: {price}"
            
    if errors:
        return False, json.dumps(errors)
    return True, None

def run_remediation_loop():
    agent = setup_agent()
    
    try:
        docker_client = docker.from_env()
        build_sandbox_image(docker_client)
    except Exception as e:
        print(f"Docker setup failed: {e}")
        print("Please ensure Docker is running and accessible.")
        return

    quarantine_file = os.path.join(os.path.dirname(__file__), '../data/quarantine/quarantined_batch.csv')
    if not os.path.exists(quarantine_file):
        print("No quarantine file found.")
        return
        
    df = pd.read_csv(quarantine_file)
    print(f"Starting Remediation Loop for {len(df)} records.\n")
    
    from sqlalchemy import create_engine
    try:
        engine = create_engine('postgresql+psycopg2://airflow:airflow@localhost:5432/airflow')
    except Exception as e:
        print(f"Failed to connect to Postgres: {e}")
        engine = None
        
    resolved_count = 0
    unresolved_count = 0
    
    for idx, row in df.iterrows():
        print(f"--- Processing Record {idx} ---")
        row_dict = row.to_dict()
        # record_key is unique per source row (Invoice is not: one invoice has
        # many line items). It is kept out of row_dict so the agent can't
        # see or modify it.
        record_id = row_dict.pop('record_key', None) or f'row_{idx}'
        current_error_trace = row_dict.pop('error_trace', 'Unknown Error')

        is_resolved = False

        for attempt in range(1, MAX_RETRIES + 1):
            print(f"  Attempt {attempt}/{MAX_RETRIES} - Trace: {current_error_trace}")
            decision = None  # reset so a failed call never logs the previous attempt's decision

            try:
                # 1. Agent Diagnosis
                decision = agent.invoke({
                    "row_data": json.dumps(row_dict),
                    "error_trace": current_error_trace
                })
                
                print(f"    Agent chose: {decision.function_name} on '{decision.target_column}' with {decision.parameters}")
                
                # 2. Sandbox Execution
                result = run_in_sandbox(
                    docker_client, 
                    row_dict, 
                    decision.function_name, 
                    decision.target_column, 
                    decision.parameters
                )
                
                if result.get("status") == "error":
                    print(f"    Sandbox Error: {result.get('message')}")
                    current_error_trace = f"Sandbox Exception: {result.get('message')}"
                    
                    if engine:
                        pd.DataFrame([{
                            'record_id': record_id,
                            'fault_trace': current_error_trace,
                            'function_selected': decision.function_name,
                            'parameters': json.dumps(decision.parameters),
                            'passed_validation': False,
                            'attempt_number': attempt
                        }]).to_sql('audit_log', engine, if_exists='append', index=False)
                    continue
                    
                cleaned_row = result.get("cleaned_row")
                
                # 3. Validation using Great Expectations
                is_valid, new_error = validate_row_with_gx(cleaned_row)
                
                if engine:
                    pd.DataFrame([{
                        'record_id': record_id,
                        'fault_trace': current_error_trace if not is_valid else "Passed",
                        'function_selected': decision.function_name,
                        'parameters': json.dumps(decision.parameters),
                        'passed_validation': is_valid,
                        'attempt_number': attempt
                    }]).to_sql('audit_log', engine, if_exists='append', index=False)
                
                if is_valid:
                    print("    SUCCESS: Record re-validated successfully.")
                    is_resolved = True
                    
                    # Insert into clean_data (idempotent, keyed by record_key)
                    if engine:
                        load_resolved_row(engine, cleaned_row, record_id)
                    break
                else:
                    print(f"    FAILED VALIDATION: {new_error}")
                    # Feed new error back to agent in next loop
                    current_error_trace = f"Validation failed after applying fix: {new_error}"
                    row_dict = cleaned_row # Use the partially cleaned row for the next attempt
                    
            except Exception as e:
                print(f"    Agent/Loop Exception: {e}")
                current_error_trace = f"System Error: {e}"
                
                if engine:
                    # Log the failure even if LLM crashed before making a decision
                    func_selected = decision.function_name if decision is not None else 'API_ERROR'
                    params = decision.parameters if decision is not None else {}
                    
                    pd.DataFrame([{
                        'record_id': record_id,
                        'fault_trace': current_error_trace,
                        'function_selected': func_selected,
                        'parameters': json.dumps(params),
                        'passed_validation': False,
                        'attempt_number': attempt
                    }]).to_sql('audit_log', engine, if_exists='append', index=False)
        
        if is_resolved:
            resolved_count += 1
        else:
            print(f"  -> Record {idx} marked UNRESOLVED (exhausted retries).")
            unresolved_count += 1
            
    print(f"\nRemediation Complete. Resolved: {resolved_count}, Unresolved: {unresolved_count}")

if __name__ == "__main__":
    run_remediation_loop()
