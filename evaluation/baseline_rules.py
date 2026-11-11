"""
Static rule-based remediation baseline (interim report, Section 3.9).

Operationalises the "traditional manual debugging workflow": a data
engineer writes one fixed cleaning rule per failing column, and the
script applies it to every quarantined row whose error trace names that
column. No per-record reasoning, no retries.

For a fair comparison it uses the SAME constrained transformation library
the agent uses (sandbox/transformation_library.py). The only difference
between baseline and agent is WHO chooses the function and its
parameters: fixed rules (here) vs the LLM, record by record.

The rules below were written for the fault formats a data engineer would
reasonably anticipate, and fixed BEFORE any agent results existed.
"""
import json
import time

from sandbox.transformation_library import regex_replace, type_coerce, null_impute

UNKNOWN_CUSTOMER = 'UNKNOWN'

# column -> (description, function applying the fixed rule to one value)
RULES = {
    'Quantity': (
        "keep the first whole number in the text, cast to int "
        "(regex-replace '^\\D*(\\d+).*$' -> '\\1', then type-coerce int)",
        lambda v: type_coerce(regex_replace(v, r'^\D*(\d+).*$', r'\1'), 'int'),
    ),
    'Price': (
        "strip everything except digits, '.' and ',', treat ',' as decimal point, cast to float "
        "(regex-replace '[^0-9.,]' -> '', regex-replace ',' -> '.', then type-coerce float)",
        lambda v: type_coerce(regex_replace(regex_replace(v, r'[^0-9.,]', ''), ',', '.'), 'float'),
    ),
    'Customer ID': (
        f"impute the sentinel '{UNKNOWN_CUSTOMER}' (null-impute)",
        lambda v: null_impute(v, UNKNOWN_CUSTOMER),
    ),
    'Description': (
        "delete every non-printable-ASCII character (regex-replace '[^\\x20-\\x7E]' -> '')",
        lambda v: regex_replace(v, r'[^\x20-\x7E]', ''),
    ),
}
DUPLICATE_RULE = "drop every exact duplicate after the first occurrence (deduplicate)"


def describe_rules():
    lines = [f"  {col:<12} {desc}" for col, (desc, _) in RULES.items()]
    lines.append(f"  {'_record':<12} {DUPLICATE_RULE}")
    return '\n'.join(lines)


def remediate(row, error_trace):
    """
    Apply the fixed rules to one quarantined row.
    Returns (status, fixed_row, seconds) with status 'fixed' | 'dropped' | 'no_rule'.
    """
    start = time.perf_counter()
    errors = json.loads(error_trace) if isinstance(error_trace, str) else error_trace
    if '_record' in errors:                      # batch-level duplicate
        return 'dropped', None, time.perf_counter() - start

    fixed = dict(row)
    applied = False
    for column in errors:
        if column in RULES:
            fixed[column] = RULES[column][1](fixed.get(column))
            applied = True
    return ('fixed' if applied else 'no_rule'), fixed, time.perf_counter() - start
