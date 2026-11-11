import sys

sys.path.append('.')

# Mock airflow
import sys
from unittest.mock import MagicMock
sys.modules['airflow'] = MagicMock()
sys.modules['airflow.operators.python'] = MagicMock()
sys.modules['airflow.models'] = MagicMock()

# Import after mocking
from dags.ingest_validate_route import extract_batch, validate_and_route
from agent.diagnoser import run_diagnoser
from agent.remediation_loop import validate_row_with_gx

print("--- Running Ingestion ---")
try:
    extract_batch()
    print("--- Running Validation & Routing (Great Expectations) ---")
    validate_and_route()
    
    print("\n--- Testing Single-Record Re-Validation (Great Expectations) ---")
    # Test valid sample
    sample_valid = {
        "Invoice": "489434", "StockCode": "85048", "Description": "TEST ITEM",
        "Quantity": 10, "InvoiceDate": "2009-12-01 07:45:00", "Price": 5.99,
        "Customer ID": 13085.0, "Country": "United Kingdom"
    }
    is_valid, err = validate_row_with_gx(sample_valid)
    print(f"  Valid record test: {'✅ Passed' if is_valid else '❌ Failed'} (Error: {err})")
    
    # Test corrupted sample
    sample_invalid = {
        "Invoice": "C489435", "StockCode": "85048", "Description": "CANCELLED ITEM",
        "Quantity": -5, "InvoiceDate": "2009-12-01 07:45:00", "Price": 5.99,
        "Customer ID": 13085.0, "Country": "United Kingdom"
    }
    is_valid_bad, err_bad = validate_row_with_gx(sample_invalid)
    print(f"  Corrupted record test: {'✅ Correctly caught' if not is_valid_bad else '❌ Missed'} (Detected: {err_bad})")
    
    print("\n--- Running Agent Diagnoser (Sample) ---")
    run_diagnoser()
except Exception as e:
    print(f"Error: {e}")
