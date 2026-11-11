"""
STAGE 0: Ground-truth baseline preparation (interim report, Section 3.3).

The UCI Online Retail II dataset contains native, real-world messiness
(cancellations, returns, missing customer IDs, non-product lines, ...).
Before faults are injected, every category of native irregularity is
removed by an explicit, documented rule, so that every fault in the
evaluation batch is one we injected ourselves: it can be unambiguously
attributed to a category and its correction scored against a known
true value.

Each rule is applied in order and the number of rows it removes is
recorded in results/stage0_report.csv (a ready-made dissertation table).

Output: data/eval/ground_truth.csv, a seeded random sample of
SAMPLE_SIZE clean rows, each with a stable record_key.

Run:  venv/bin/python -m evaluation.stage0_ground_truth
"""
import os
import pandas as pd

from evaluation import config as C


def load_raw():
    """Read both yearly sheets once and cache them (the Excel read is slow)."""
    if os.path.exists(C.RAW_CACHE):
        print(f"Loading cached raw dataset: {C.RAW_CACHE}")
        return pd.read_parquet(C.RAW_CACHE)

    print("Reading both Excel sheets (takes a few minutes, done once)...")
    frames = []
    for sheet in ['Year 2009-2010', 'Year 2010-2011']:
        df = pd.read_excel(C.RAW_XLSX, sheet_name=sheet, dtype={'Invoice': str, 'StockCode': str})
        # Stable identity: sheet + row position in that sheet
        tag = '0910' if sheet.endswith('2010') else '1011'
        df.insert(0, 'record_key', [f"gt:{tag}:{i}" for i in range(len(df))])
        # A few raw Descriptions are numbers, not text; store them as text
        df['Description'] = df['Description'].map(
            lambda x: x if pd.isna(x) or isinstance(x, str) else str(x))
        frames.append(df)
        print(f"  {sheet}: {len(df):,} rows")
    raw = pd.concat(frames, ignore_index=True)
    os.makedirs(C.EVAL_DIR, exist_ok=True)
    raw.to_parquet(C.RAW_CACHE, index=False)
    return raw


# Each rule: (id, description / justification, predicate selecting rows to REMOVE)
RULES = [
    ("R1", "Cancelled invoices (Invoice starts with 'C'): reversals of earlier sales, not sales",
     lambda d: d['Invoice'].str.startswith('C', na=False)),
    ("R2", "Non-positive Quantity on non-cancelled invoices: stock adjustments / write-offs",
     lambda d: d['Quantity'] <= 0),
    ("R3", "Non-positive Price: free items, bad-debt adjustments (Invoice 'A...')",
     lambda d: d['Price'] <= 0),
    ("R4", "Missing Customer ID: true value unknown, cannot serve as ground truth",
     lambda d: d['Customer ID'].isna()),
    ("R5", "Non-product StockCodes (POST, M, D, BANK CHARGES, ...): service/fee lines, not products",
     lambda d: ~d['StockCode'].str.match(r'^\d{5}', na=False)),
    ("R6", "Missing or non-ASCII Description: keeps encoding-fault injection unambiguous",
     lambda d: d['Description'].isna() | ~d['Description'].astype(str).str.match(r'^[\x20-\x7E]+$')),
    ("R7", "Exact duplicate rows (all 8 data columns): keeps duplicate injection unambiguous",
     lambda d: d.duplicated(subset=C.DATA_COLUMNS, keep='first')),
]


def build_ground_truth():
    raw = load_raw()
    df = raw.copy()
    report = [{"rule": "R0", "description": "Raw dataset (both sheets)",
               "rows_removed": 0, "rows_remaining": len(df)}]

    for rule_id, desc, predicate in RULES:
        mask = predicate(df)
        removed = int(mask.sum())
        df = df[~mask]
        report.append({"rule": rule_id, "description": desc,
                       "rows_removed": removed, "rows_remaining": len(df)})
        print(f"  {rule_id}: removed {removed:>8,}  remaining {len(df):>9,}  | {desc}")

    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    pd.DataFrame(report).to_csv(C.STAGE0_REPORT, index=False)

    # Normalise types so ground-truth values compare cleanly later
    df = df.copy()
    df['Customer ID'] = df['Customer ID'].astype(int).astype(str)
    df['InvoiceDate'] = pd.to_datetime(df['InvoiceDate']).dt.strftime('%Y-%m-%d %H:%M:%S')

    # Seeded sample, kept in original dataset order (like a real batch)
    sample = df.sample(n=C.SAMPLE_SIZE, random_state=C.SEED).sort_index()
    sample = sample[['record_key'] + C.DATA_COLUMNS].reset_index(drop=True)
    sample.to_csv(C.GROUND_TRUTH, index=False)

    print(f"\nClean population: {len(df):,} rows ({len(df) / len(raw):.1%} of raw)")
    print(f"Ground-truth sample: {len(sample):,} rows (seed {C.SEED}) -> {C.GROUND_TRUTH}")
    print(f"Stage 0 report -> {C.STAGE0_REPORT}")
    return sample


if __name__ == '__main__':
    build_ground_truth()
