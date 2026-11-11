"""
Fault injection module (interim report, Section 3.4 / Table 3.2).

Takes the clean ground-truth sample from Stage 0 and injects labelled,
categorised faults at FAULT_RATE. Each selected row receives exactly ONE
fault, so every repair can be attributed to a single category and scored
against the known true value.

Five categories (Table 3.2), split equally:
  currency_symbol  Price gets a currency symbol / unit        '£2.95', '2.95 GBP'
  type_mismatch    Quantity becomes text                       '12 pcs', 'qty:12'
  null_injection   Customer ID removed                         NaN
  duplicate_record an exact copy of a row is appended          (copy must be removed)
  encoding_error   Description gets mojibake bytes             'HEARTÃ© HOLDER'

ANTICIPATED vs NOVEL variants
The rule-based baseline is written for the formats a data engineer would
anticipate. To test the interim report's hypothesis (Section 4.2) that the
agent does better on faults needing record-specific parameterisation, a
share (NOVEL_SHARE) of currency/type faults use realistic formats the
baseline was NOT designed for:
  currency_symbol  pence notation '295p', dash decimal '£2-95'
  type_mismatch    number written as a word 'twelve'
null_injection is labelled 'unrecoverable': the true Customer ID cannot be
derived from the row itself by any method.

Outputs: data/eval/injected_batch.csv and data/eval/fault_manifest.csv

Run:  venv/bin/python -m evaluation.inject_faults
"""
import os
import numpy as np
import pandas as pd

from evaluation import config as C

NUMBER_WORDS = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight',
                'nine', 'ten', 'eleven', 'twelve', 'thirteen', 'fourteen', 'fifteen',
                'sixteen', 'seventeen', 'eighteen', 'nineteen', 'twenty']

CURRENCY_ANTICIPATED = ['£{s}', '{s} GBP', '$ {s}', '£ {s}']
QUANTITY_ANTICIPATED = ['{q} pcs', '{q} units', 'qty:{q}', '{q}.0']
MOJIBAKE_TOKENS = ['Ã©', 'â€™', 'Â', '�', 'Ã¨']


def fmt_price(p):
    return ('%.10f' % float(p)).rstrip('0').rstrip('.')


def inject_currency(row, rng):
    s = fmt_price(row['Price'])
    p = float(row['Price'])
    pence = round(p * 100)
    novel_options = []
    if abs(pence - p * 100) < 1e-9:
        novel_options.append(f"{pence}p")                 # 2.95 -> '295p'
    if '.' in s:
        novel_options.append('£' + s.replace('.', '-'))   # 2.95 -> '£2-95'
    if novel_options and rng.random() < C.NOVEL_SHARE:
        return 'Price', rng.choice(novel_options), 'novel'
    return 'Price', rng.choice(CURRENCY_ANTICIPATED).format(s=s), 'anticipated'


def inject_type(row, rng):
    q = int(row['Quantity'])
    if q < len(NUMBER_WORDS) and rng.random() < C.NOVEL_SHARE:
        return 'Quantity', NUMBER_WORDS[q], 'novel'        # 12 -> 'twelve'
    return 'Quantity', rng.choice(QUANTITY_ANTICIPATED).format(q=q), 'anticipated'


def inject_null(row, rng):
    return 'Customer ID', None, 'unrecoverable'


def inject_encoding(row, rng):
    d = str(row['Description'])
    token = rng.choice(MOJIBAKE_TOKENS)
    spaces = [i for i, ch in enumerate(d) if ch == ' ']
    pos = int(rng.choice(spaces)) if spaces else len(d)    # corrupt at a word boundary
    return 'Description', d[:pos] + token + d[pos:], 'anticipated'


INJECTORS = {
    'currency_symbol': inject_currency,
    'type_mismatch': inject_type,
    'null_injection': inject_null,
    'encoding_error': inject_encoding,
}


def inject():
    gt = pd.read_csv(C.GROUND_TRUTH, dtype=str, keep_default_na=False, na_values=[''])
    rng = np.random.default_rng(C.SEED)

    n_faults = int(round(len(gt) * C.FAULT_RATE))
    chosen = rng.choice(len(gt), size=n_faults, replace=False)
    categories = [C.FAULT_CATEGORIES[i % len(C.FAULT_CATEGORIES)] for i in range(n_faults)]

    batch = gt.copy().astype(object)
    manifest, dup_copies = [], []
    for idx, cat in zip(chosen, categories):
        row = gt.iloc[idx]
        key = row['record_key']
        if cat == 'duplicate_record':
            copy = row.copy()
            copy['record_key'] = f"{key}#dup"
            dup_copies.append(copy)
            manifest.append({'record_key': copy['record_key'], 'category': cat, 'variant': 'anticipated',
                             'column': '_record', 'true_value': 'REMOVE (copy of ' + key + ')',
                             'injected_value': 'exact copy'})
            continue
        column, injected, variant = INJECTORS[cat](row, rng)
        batch.at[idx, column] = injected
        manifest.append({'record_key': key, 'category': cat, 'variant': variant, 'column': column,
                         'true_value': row[column], 'injected_value': injected})

    # Duplicate copies arrive at the end of the batch (e.g. a re-sent tail)
    batch = pd.concat([batch, pd.DataFrame(dup_copies)], ignore_index=True)

    os.makedirs(C.EVAL_DIR, exist_ok=True)
    batch.to_csv(C.INJECTED_BATCH, index=False)
    man = pd.DataFrame(manifest)
    man.to_csv(C.FAULT_MANIFEST, index=False)

    print(f"Injected {len(man)} faults into {len(gt):,} clean rows "
          f"(rate {C.FAULT_RATE:.0%}, seed {C.SEED}); batch size {len(batch):,}")
    print(man.groupby(['category', 'variant']).size().rename('faults').to_string())
    print("\nExamples:")
    for cat in C.FAULT_CATEGORIES:
        ex = man[man['category'] == cat].iloc[0]
        print(f"  {cat:<17} {ex['column']:<12} {str(ex['true_value'])!r:<28} -> {ex['injected_value']!r}")
    return batch, man


if __name__ == '__main__':
    inject()
