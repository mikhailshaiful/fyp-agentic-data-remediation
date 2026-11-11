import pandas as pd
import re

def strip_and_cast(val, target_type):
    """Removes whitespace and casts to target type."""
    if pd.isna(val):
        return val
    val_str = str(val).strip()
    return type_coerce(val_str, target_type)

def regex_replace(val, pattern, replacement):
    """Replaces substring based on regex pattern."""
    if pd.isna(val):
        return val
    try:
        return re.sub(pattern, replacement, str(val))
    except Exception as e:
        raise ValueError(f"Regex replace failed: {e}")

def type_coerce(val, target_type):
    """Coerces types, usually numeric."""
    if pd.isna(val):
        return val
    
    target_type = target_type.lower()
    
    try:
        if target_type in ['int', 'integer']:
            return int(float(val))
        elif target_type in ['float', 'double', 'numeric']:
            return float(val)
        elif target_type in ['str', 'string', 'text']:
            return str(val)
        elif target_type in ['bool', 'boolean']:
            return str(val).lower() in ['true', '1', 't', 'y', 'yes']
        else:
            return val # Unsupported type, return as is
    except (ValueError, TypeError):
        # If coercion fails, return original value to let validation catch it
        return val

def null_impute(val, impute_value):
    """Fills missing values."""
    if pd.isna(val) or val == "" or str(val).strip() == "":
        return impute_value
    return val

def deduplicate(df, subset_columns):
    """Removes duplicate records from a DataFrame."""
    if not isinstance(subset_columns, list):
        subset_columns = [subset_columns]
    
    # Ensure subset_columns exist
    valid_cols = [col for col in subset_columns if col in df.columns]
    
    if valid_cols:
        return df.drop_duplicates(subset=valid_cols)
    return df
