"""
End-to-end baseline evaluation.

  1. Stage 0 ground truth  (built once; skipped if it already exists)
  2. Fault injection        (deterministic, seed in evaluation/config.py)
  3. Validation gate        (shared GX suite + duplicate check) -> clean / quarantine
  4. Rule-based remediation of every quarantined record
  5. Re-validation of the remediated records (same rules)
  6. Scoring against ground truth -> results/baseline_*.csv / .json

Run:  venv/bin/python -m evaluation.run_baseline
"""
import os
import time

import pandas as pd

from evaluation import config as C
from evaluation import baseline_rules, scoring
from evaluation.inject_faults import inject
from evaluation.stage0_ground_truth import build_ground_truth
from quality.validation import validate_frame


def load_batch():
    return pd.read_csv(C.INJECTED_BATCH, dtype=str, keep_default_na=False, na_values=[''])


def main():
    print("STEP 1  Stage 0 ground truth")
    if not os.path.exists(C.GROUND_TRUTH):
        build_ground_truth()
    else:
        print(f"  using existing {C.GROUND_TRUTH}")
    gt = pd.read_csv(C.GROUND_TRUTH, dtype=str, keep_default_na=False, na_values=[''])

    print("\nSTEP 2  Fault injection")
    _, manifest = inject()
    batch = load_batch()

    print("\nSTEP 3  Validation gate (Great Expectations + duplicate check)")
    t = time.perf_counter()
    summary, failures = validate_frame(batch, batch_id='eval_injected_batch')
    print(f"  {len(batch):,} rows validated in {time.perf_counter() - t:.1f}s")
    for rule, n in summary['rule_violations'].items():
        print(f"    {n:>4}  {rule}")
    quarantined = batch.loc[sorted(failures)]
    clean = batch.drop(index=list(failures))
    print(f"  clean: {len(clean):,}   quarantined: {len(quarantined):,}")

    print("\nSTEP 4  Rule-based remediation")
    print(baseline_rules.describe_rules())
    outcomes, fixed_rows, fixed_idx = {}, [], []
    for idx, row in quarantined.iterrows():
        key = row['record_key']
        status, fixed, secs = baseline_rules.remediate(row.to_dict(), failures[idx])
        outcomes[key] = {'status': 'dropped' if status == 'dropped' else 'unresolved',
                         'row': fixed, 'seconds': secs, 'attempts': 1}
        if status == 'fixed':
            fixed_rows.append(fixed)
            fixed_idx.append(key)

    print("\nSTEP 5  Re-validation of remediated records (same rules, against accepted clean rows)")
    if fixed_rows:
        fixed_df = pd.DataFrame(fixed_rows)
        t = time.perf_counter()
        _, refail = validate_frame(fixed_df, batch_id='eval_baseline_revalidation', reference=clean)
        per_row = (time.perf_counter() - t) / len(fixed_df)
        for i, key in enumerate(fixed_idx):
            outcomes[key]['seconds'] += per_row          # include validation time per record
            if i not in refail:
                outcomes[key]['status'] = 'resolved'
        print(f"  {len(fixed_df) - len(refail)} of {len(fixed_df)} remediated records now pass")

    print("\nSTEP 6  Scoring against ground truth")
    _, summ, fps = scoring.score('baseline', manifest, gt, set(quarantined['record_key']),
                                 outcomes, set(clean['record_key']))
    scoring.print_summary('baseline', summ, fps)
    print(f"\nSaved: {C.RESULTS_DIR}/baseline_per_record.csv, baseline_summary.csv, baseline_summary.json")


if __name__ == '__main__':
    main()
