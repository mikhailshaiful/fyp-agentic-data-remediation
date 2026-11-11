"""
Shared data-quality validation, used by every component that judges a record:
  - the Airflow DAG (routing a batch to warehouse / quarantine)
  - the agent remediation loop (re-validating a candidate fix)
  - the evaluation harness (detection + re-validation for the baseline)
Using one module guarantees all three apply exactly the same rules.

WHY A "VALIDATION FRAME"?
In Great Expectations 0.18, a range check such as
expect_column_values_to_be_between(Quantity > 0) CRASHES when the column
contains even one text value (e.g. "12 pcs" or "£2.95"). Inside a suite
run the crash is swallowed and the rule reports no failing rows, so
corrupted rows would silently pass. To avoid this, each numeric column
is validated in two forms:
  - <col>__raw : the value as TEXT, checked by format rules (regex)
  - <col>      : the value converted to a number (text that is not a plain
                 number becomes null), checked by range rules
All rules live in one GX suite: gx/expectations/retail_quality_suite.json.

Duplicate detection is a BATCH-level property (a row is only a duplicate
relative to other rows), so it is checked here with pandas rather than
per-row GX expectations.
"""
import os
import json
import time

import pandas as pd

GX_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'gx'))
SUITE_NAME = 'retail_quality_suite'
NUMERIC_COLUMNS = ['Quantity', 'Price']
DATA_COLUMNS = ['Invoice', 'StockCode', 'Description', 'Quantity',
                'InvoiceDate', 'Price', 'Customer ID', 'Country']
DUPLICATE_KEY = '_record'   # error-trace key used for batch-level duplicate faults

_context = None


def get_context():
    """Load the GX DataContext once per process (it is slow to create)."""
    global _context
    if _context is None:
        import great_expectations as gx
        _context = gx.get_context(context_root_dir=GX_DIR)
    return _context


def _as_text(value):
    """Render a cell as the text a human would see (None stays None)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)):
        if float(value).is_integer():
            return str(int(value))
        return ('%.10f' % value).rstrip('0').rstrip('.')
    return str(value)


def build_validation_frame(df):
    """Add <col>__raw text columns and make <col> strictly numeric."""
    v = df.copy()
    for col in NUMERIC_COLUMNS:
        if col in v.columns:
            v[f'{col}__raw'] = v[col].map(_as_text).astype(object)
            v[col] = pd.to_numeric(v[col], errors='coerce')
    return v


def _message(exp_type, kwargs, value):
    """Human-readable error text; this is what the AI agent reads."""
    if exp_type == 'expect_column_values_to_not_be_null':
        return 'Null value detected'
    if exp_type == 'expect_column_values_to_match_regex':
        return f"Invalid format: {value!r} is not a plain number"
    if exp_type == 'expect_column_values_to_not_match_regex':
        return f"Encoding error: corrupted characters in {value!r}"
    if exp_type == 'expect_column_values_to_be_between':
        op = '>' if kwargs.get('strict_min') else '>='
        return f"Invalid value: {value} (Must be {op} {kwargs.get('min_value')})"
    return f"Failed expectation: {exp_type}"


def validate_frame(df, batch_id=None, check_duplicates=True, reference=None):
    """
    Validate a whole DataFrame.

    Returns (summary, failures) where failures maps the DataFrame index of
    every failing row to {column: error message}. summary holds GX
    statistics and per-rule violation counts.

    reference: optional DataFrame of rows already accepted (e.g. the clean
    warehouse). A row identical to a reference row counts as a duplicate.
    """
    from great_expectations.core.batch import RuntimeBatchRequest

    vframe = build_validation_frame(df)
    batch_request = RuntimeBatchRequest(
        datasource_name='pandas_datasource',
        data_connector_name='runtime_data_connector',
        data_asset_name='retail_batch',
        runtime_parameters={'batch_data': vframe},
        batch_identifiers={'batch_id': batch_id or f'batch_{time.time()}'},
    )
    validator = get_context().get_validator(batch_request=batch_request,
                                            expectation_suite_name=SUITE_NAME)
    # result_format COMPLETE returns the index of every failing row
    results = validator.validate(result_format='COMPLETE')

    failures = {}
    rule_counts = {}
    for r in results.results:
        cfg = r.expectation_config
        col = cfg.kwargs.get('column', 'unknown')
        target = col.replace('__raw', '')           # report on the real column
        rule = f"{cfg.expectation_type}({col})"
        if r.exception_info and r.exception_info.get('raised_exception'):
            # Never let a crashing rule silently pass rows
            raise RuntimeError(f"GX rule {rule} crashed: {r.exception_info.get('exception_message')}")
        if r.success:
            rule_counts[rule] = 0
            continue
        idx_list = r.result.get('unexpected_index_list') or []
        rule_counts[rule] = len(idx_list)
        for idx in idx_list:
            value = vframe.at[idx, col]
            # first failing rule per column wins (format rules come before range rules)
            failures.setdefault(idx, {}).setdefault(
                target, _message(cfg.expectation_type, cfg.kwargs, value))

    if check_duplicates:
        dup_failures = find_duplicates(df, reference)
        rule_counts['batch_duplicate_check'] = len(dup_failures)
        for idx, msg in dup_failures.items():
            failures.setdefault(idx, {})[DUPLICATE_KEY] = msg

    summary = {
        'success': not failures,
        'evaluated_expectations': results.statistics['evaluated_expectations'],
        'successful_expectations': results.statistics['successful_expectations'],
        'unsuccessful_expectations': results.statistics['unsuccessful_expectations'],
        'rule_violations': rule_counts,
    }
    return summary, failures


def _row_signature(df):
    """Text signature of the 8 data columns, so 2.95 and '2.95' compare equal."""
    cols = [c for c in DATA_COLUMNS if c in df.columns]
    return df[cols].apply(lambda row: '\x1f'.join(str(_as_text(v)) for v in row), axis=1)


def find_duplicates(df, reference=None):
    """
    Exact duplicates on the 8 data columns. The first occurrence is kept as the
    original; every later copy (or any copy of a reference row) is flagged.
    """
    if df.empty:
        return {}
    sig = _row_signature(df)
    keys = df['record_key'] if 'record_key' in df.columns else pd.Series(df.index.astype(str), index=df.index)
    first_key = {}
    if reference is not None and not reference.empty:
        ref_keys = reference['record_key'] if 'record_key' in reference.columns else reference.index.astype(str)
        for s, k in zip(_row_signature(reference), ref_keys):
            first_key.setdefault(s, k)
    out = {}
    for idx, s in sig.items():
        if s in first_key and first_key[s] != keys[idx]:
            out[idx] = f"Exact duplicate of record {first_key[s]}; this copy should be removed"
        else:
            first_key.setdefault(s, keys[idx])
    return out


def validate_row(row, reference=None):
    """
    Validate one record (a dict). Returns (is_valid, error_json_or_None).
    Used to re-validate a candidate fix. Pass `reference` (accepted rows) to
    also catch a fix that leaves the record as a duplicate.
    """
    df = pd.DataFrame([row])
    _, failures = validate_frame(df, batch_id=f'row_{time.time()}',
                                 check_duplicates=reference is not None, reference=reference)
    errors = failures.get(0)
    return (False, json.dumps(errors)) if errors else (True, None)
