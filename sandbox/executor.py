import os
import sys
import json
import pandas as pd
from transformation_library import strip_and_cast, regex_replace, type_coerce, null_impute, deduplicate

def run():
    # The payload arrives in the SANDBOX_PAYLOAD environment variable.
    # (Reading stdin via an attached socket never received EOF, so the
    # executor blocked forever; stdin is kept only as a manual-test fallback.)
    try:
        input_data = os.environ.get("SANDBOX_PAYLOAD")
        if input_data is None:
            input_data = sys.stdin.read()
        payload = json.loads(input_data)
    except Exception as e:
        print(json.dumps({"status": "error", "message": f"Failed to parse input: {e}"}))
        sys.exit(1)
        
    row_data = payload.get("row_data")
    function_name = payload.get("function_name")
    target_column = payload.get("target_column")
    parameters = payload.get("parameters", {})
    
    if not all([row_data, function_name, target_column]):
        print(json.dumps({"status": "error", "message": "Missing required fields in payload."}))
        sys.exit(1)

    # DataFrame operations for deduplicate are special cases
    if function_name == "deduplicate":
        df = pd.DataFrame([row_data])
        try:
            cleaned_df = deduplicate(df, **parameters)
            if cleaned_df.empty:
                print(json.dumps({"status": "error", "message": "Record was dropped as duplicate"}))
            else:
                print(json.dumps({"status": "success", "cleaned_row": cleaned_df.iloc[0].to_dict()}))
        except Exception as e:
            print(json.dumps({"status": "error", "message": str(e)}))
        sys.exit(0)
        
    # Standard column-level transformations
    val = row_data.get(target_column)
    
    try:
        if function_name == "strip-and-cast":
            new_val = strip_and_cast(val, **parameters)
        elif function_name == "regex-replace":
            new_val = regex_replace(val, **parameters)
        elif function_name == "type-coerce":
            new_val = type_coerce(val, **parameters)
        elif function_name == "null-impute":
            new_val = null_impute(val, **parameters)
        else:
            print(json.dumps({"status": "error", "message": f"Unknown function: {function_name}"}))
            sys.exit(1)
            
        row_data[target_column] = new_val
        print(json.dumps({"status": "success", "cleaned_row": row_data}))
        
    except Exception as e:
        print(json.dumps({"status": "error", "message": str(e)}))
        sys.exit(1)

if __name__ == "__main__":
    run()
