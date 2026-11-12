"""
Data access and derived metrics for the remediation dashboard.

The dashboard only READS: clean_data (warehouse), audit_log (one row per agent
attempt) and the quarantine file written by the Airflow DAG. All metrics are
computed per distinct record, never per attempt (a record fixed on attempt 3 is
one success, not one in three).
"""
import json
import os
from datetime import datetime

import pandas as pd

QUARANTINE_FILE = os.path.join(os.path.dirname(__file__), '..', 'data', 'quarantine', 'quarantined_batch.csv')
DB_URL = 'postgresql+psycopg2://airflow:airflow@localhost:5432/airflow'

# Outcome of one quarantined record, in display order
RESOLVED, ESCALATED, UNRESOLVED, AWAITING = 'Resolved', 'Escalated by agent', 'Unresolved after retries', 'Awaiting remediation'
OUTCOMES = [RESOLVED, ESCALATED, UNRESOLVED, AWAITING]

COLUMN_LABELS = {'_record': 'Duplicate record'}


def fault_columns(trace):
    """Columns named in an error trace such as {"Quantity": "..."}; '_record' = duplicate."""
    if not isinstance(trace, str):
        return []
    start = trace.find('{')
    if start == -1:
        return []
    try:
        obj = json.loads(trace[start:trace.rfind('}') + 1])
        return [COLUMN_LABELS.get(k, k) for k in obj]
    except (ValueError, TypeError):
        return []


def load_live(engine):
    """Read the three sources. Missing tables or files give empty frames, never an error."""
    try:
        audit = pd.read_sql('SELECT * FROM audit_log ORDER BY created_at, id', engine)
    except Exception:
        audit = pd.DataFrame()
    try:
        clean = pd.read_sql('SELECT * FROM clean_data ORDER BY id DESC', engine)
    except Exception:
        clean = pd.DataFrame()
    if not audit.empty and 'created_at' in audit.columns:
        # Postgres runs in UTC (CURRENT_TIMESTAMP); show audit times in the machine's local time.
        local_tz = datetime.now().astimezone().tzinfo
        audit['created_at'] = (pd.to_datetime(audit['created_at']).dt.tz_localize('UTC')
                               .dt.tz_convert(local_tz).dt.tz_localize(None))
    quarantine = pd.read_csv(QUARANTINE_FILE, dtype=str) if os.path.exists(QUARANTINE_FILE) else pd.DataFrame()
    for col in ('target_column', 'reasoning'):          # columns added on 12 Nov 2026
        if not audit.empty and col not in audit.columns:
            audit[col] = None
    return audit, clean, quarantine


def record_outcomes(audit, quarantine):
    """One row per quarantined record: outcome, attempts used, fault columns, last action."""
    rows = []
    seen = set()
    # the record's ORIGINAL fault comes from the quarantine file when available
    # (a dropped duplicate is logged as "Dropped as duplicate", which names no column)
    original = dict(zip(quarantine['record_key'], quarantine['error_trace'])) if not quarantine.empty else {}
    if not audit.empty:
        for rid, g in audit.groupby('record_id', sort=False):
            g = g.sort_values('attempt_number')
            passed = g['passed_validation'].fillna(False).astype(bool)
            if passed.any():
                outcome = RESOLVED
                final = g[passed].iloc[0]
            elif (g['function_selected'] == 'escalate').any():
                outcome = ESCALATED
                final = g[g['function_selected'] == 'escalate'].iloc[0]
            else:
                outcome = UNRESOLVED
                final = g.iloc[-1]
            rows.append({'record_id': rid, 'outcome': outcome,
                         'attempts': int(final['attempt_number']),
                         'fault_columns': fault_columns(original.get(rid, g.iloc[0]['fault_trace'])),
                         'action': final['function_selected'],
                         'last_seen': g['created_at'].max()})
            seen.add(rid)
    if not quarantine.empty:
        for _, q in quarantine.iterrows():
            if q['record_key'] not in seen:
                rows.append({'record_id': q['record_key'], 'outcome': AWAITING, 'attempts': 0,
                             'fault_columns': fault_columns(q.get('error_trace')),
                             'action': None, 'last_seen': pd.NaT})
    return pd.DataFrame(rows, columns=['record_id', 'outcome', 'attempts', 'fault_columns', 'action', 'last_seen'])


def kpis(records, clean):
    processed = records[records['outcome'] != AWAITING]
    resolved = records[records['outcome'] == RESOLVED]
    return {
        'warehouse': len(clean),
        'auto_loaded': int(clean['is_auto_resolved'].fillna(False).sum()) if 'is_auto_resolved' in clean else 0,
        'quarantined': len(records),
        'awaiting': int((records['outcome'] == AWAITING).sum()),
        'processed': len(processed),
        'resolved': len(resolved),
        'first_attempt': int((resolved['attempts'] == 1).sum()),
        'escalated': int((records['outcome'] == ESCALATED).sum()),
        'unresolved': int((records['outcome'] == UNRESOLVED).sum()),
    }


def faults_by_column(records):
    s = records.explode('fault_columns')['fault_columns'].dropna()
    return s.value_counts().rename_axis('column').reset_index(name='records')


def repairs_by_function(audit):
    if audit.empty:
        return pd.DataFrame(columns=['function', 'records'])
    ok = audit[audit['passed_validation'].fillna(False).astype(bool)]
    return ok.groupby('function_selected')['record_id'].nunique().sort_values(ascending=False) \
             .rename_axis('function').reset_index(name='records')
