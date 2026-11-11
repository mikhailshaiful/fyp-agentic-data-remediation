"""
Scoring against ground truth (interim report, Table 4.1).

Per injected fault:
  detected            the faulty record was quarantined by the validation gate
  resolved            after remediation it passes re-validation (or, for a
                      duplicate, it was removed)
  correct             the final record exactly matches the ground truth on all
                      8 data columns (for a duplicate copy: it was removed)
  silent_corruption   resolved but NOT correct: the record passes every quality
                      rule yet holds a wrong value, the most dangerous outcome

Metrics (overall, per category, per variant):
  detection rate        detected / injected
  auto-resolution rate  resolved / detected               (Table 4.1)
  repair accuracy       correct / resolved                (Table 4.1)
  end-to-end accuracy   correct / injected
  silent corruptions    count of resolved-but-wrong records
  latency               mean / median seconds per remediated record (Table 4.1)
"""
import json
import os

import pandas as pd

from evaluation import config as C
from quality.validation import _as_text

NUMERIC = {'Quantity', 'Price', 'Customer ID'}


def _norm(col, value):
    text = _as_text(value)
    if text is None:
        return None
    if col in NUMERIC:
        try:
            return round(float(text), 6)
        except ValueError:
            return text
    return text


def rows_equal(a, b):
    return all(_norm(c, a.get(c)) == _norm(c, b.get(c)) for c in C.DATA_COLUMNS)


def score(method, manifest, ground_truth, quarantined_keys, outcomes, clean_keys_all):
    """
    outcomes: {record_key: {'status': 'resolved'|'dropped'|'unresolved',
                            'row': dict|None, 'seconds': float, 'attempts': int}}
    """
    truth = ground_truth.set_index('record_key')
    faulty_keys = set(manifest['record_key'])
    records = []
    for _, m in manifest.iterrows():
        key = m['record_key']
        out = outcomes.get(key)
        detected = key in quarantined_keys
        resolved = bool(out) and out['status'] in ('resolved', 'dropped')
        if m['category'] == 'duplicate_record':
            correct = bool(out) and out['status'] == 'dropped'
        else:
            correct = resolved and out['status'] == 'resolved' and rows_equal(out['row'], truth.loc[key].to_dict())
        final_value = None
        if out and out.get('row') is not None and m['column'] in out['row']:
            final_value = _as_text(out['row'][m['column']])
        records.append({
            'method': method, 'record_key': key, 'category': m['category'], 'variant': m['variant'],
            'column': m['column'], 'true_value': m['true_value'], 'injected_value': m['injected_value'],
            'final_value': final_value, 'status': out['status'] if out else 'not_detected',
            'detected': detected, 'resolved': resolved, 'correct': correct,
            'silent_corruption': resolved and not correct,
            'attempts': out.get('attempts') if out else 0,
            'seconds': out.get('seconds') if out else None,
        })
    per_record = pd.DataFrame(records)

    false_positives = sorted(set(quarantined_keys) - faulty_keys)

    def summarise(g):
        inj, det, res = len(g), int(g['detected'].sum()), int(g['resolved'].sum())
        cor, sil = int(g['correct'].sum()), int(g['silent_corruption'].sum())
        secs = g.loc[g['detected'], 'seconds'].dropna()
        return pd.Series({
            'injected': inj, 'detected': det, 'resolved': res, 'correct': cor,
            'silent_corruptions': sil,
            'detection_rate': det / inj if inj else 0,
            'auto_resolution_rate': res / det if det else 0,
            'repair_accuracy': cor / res if res else 0,
            'end_to_end_accuracy': cor / inj if inj else 0,
            'mean_latency_s': secs.mean() if len(secs) else None,
            'median_latency_s': secs.median() if len(secs) else None,
        })

    overall = summarise(per_record).to_frame('ALL').T
    by_cat = per_record.groupby('category').apply(summarise, include_groups=False)
    by_var = per_record.groupby('variant').apply(summarise, include_groups=False)
    summary = pd.concat([overall, by_cat, by_var.rename(index=lambda v: f"variant:{v}")])
    summary.index.name = 'group'

    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    per_record.to_csv(os.path.join(C.RESULTS_DIR, f'{method}_per_record.csv'), index=False)
    summary.to_csv(os.path.join(C.RESULTS_DIR, f'{method}_summary.csv'))
    with open(os.path.join(C.RESULTS_DIR, f'{method}_summary.json'), 'w') as f:
        json.dump({'method': method, 'seed': C.SEED, 'sample_size': C.SAMPLE_SIZE,
                   'fault_rate': C.FAULT_RATE, 'clean_rows_in_batch': len(clean_keys_all),
                   'false_positives': false_positives,
                   'summary': json.loads(summary.to_json(orient='index'))}, f, indent=2)
    return per_record, summary, false_positives


def print_summary(method, summary, false_positives):
    pct = lambda x: f"{x:6.1%}"
    cols = ['injected', 'detected', 'resolved', 'correct', 'silent_corruptions',
            'auto_resolution_rate', 'repair_accuracy', 'end_to_end_accuracy', 'mean_latency_s']
    t = summary[cols].copy()
    for c in ['auto_resolution_rate', 'repair_accuracy', 'end_to_end_accuracy']:
        t[c] = t[c].map(pct)
    t['mean_latency_s'] = t['mean_latency_s'].map(lambda s: '-' if s is None or pd.isna(s) else f"{s * 1000:.2f} ms" if s < 1 else f"{s:.2f} s")
    t.columns = ['inj', 'det', 'res', 'correct', 'silent', 'auto-res', 'accuracy', 'end-to-end', 'latency']
    print(f"\n=== {method.upper()} RESULTS ===")
    print(t.to_string())
    print(f"\nFalse positives (clean rows wrongly quarantined): {len(false_positives)}")
