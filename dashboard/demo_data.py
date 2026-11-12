"""
DEMO MODE ONLY - illustrative audit-log rows for previewing the dashboard while
the real audit_log is empty (before the OpenAI-backed remediation run).

The rows are generated deterministically from the REAL quarantine file (real
record keys and real error traces), but every agent decision, reasoning text and
outcome here is SCRIPTED. They are never written to the database and must never
be reported as results. The dashboard shows a permanent banner in this mode.
"""
import json
from datetime import datetime, timedelta

import pandas as pd

from metrics import fault_columns

AWAITING_TAIL = 8          # leave the last few records unprocessed, to show the "awaiting" state


def _row(rid, trace, attempt, fn, column, params, passed, reasoning, ts):
    return {'record_id': rid, 'fault_trace': trace, 'function_selected': fn,
            'parameters': json.dumps(params), 'passed_validation': passed,
            'attempt_number': attempt, 'created_at': ts, 'target_column': column, 'reasoning': reasoning}


def demo_audit(quarantine):
    rows = []
    t = datetime.now().replace(microsecond=0) - timedelta(minutes=45)
    todo = quarantine.iloc[:max(0, len(quarantine) - AWAITING_TAIL)]
    for i, q in enumerate(todo.itertuples(index=False)):
        rid, trace = q.record_key, q.error_trace
        cols = fault_columns(trace)
        t += timedelta(seconds=19 + (i * 7) % 23)
        if 'Duplicate record' in cols:
            rows.append(_row(rid, 'Dropped as duplicate', 1, 'deduplicate', '_record', {'subset_columns': None}, True,
                             'The error trace marks the record as an exact copy of an accepted record, so the copy is removed.', t))
        elif 'Customer ID' in cols:
            rows.append(_row(rid, trace, 1, 'escalate', 'Customer ID', {}, False,
                             'The Customer ID is missing and cannot be derived from this record. Inserting a placeholder '
                             'would pass validation but attribute the sale to a customer who does not exist.', t))
        elif i % 7 == 3:
            # a record that runs out of attempts (shows the retry path)
            for a in (1, 2, 3):
                rows.append(_row(rid, trace if a == 1 else f'Validation failed after applying fix: {trace}', a,
                                 'type-coerce', 'Quantity', {'target_type': 'int'}, False,
                                 'Quantity fails the positivity rule; coercing the type is attempted to normalise the value.',
                                 t + timedelta(seconds=4 * (a - 1))))
        else:
            rows.append(_row(rid, trace, 1, 'escalate', 'Quantity', {}, False,
                             'A negative quantity on a cancelled invoice records a return. Changing its sign would alter '
                             'the business meaning, so the record is left for a data engineer.', t))
    return pd.DataFrame(rows)
