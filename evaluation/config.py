"""
Shared configuration for the evaluation (Objective 3).

Every random choice in the evaluation is driven by SEED, so the ground
truth sample, the injected faults and therefore the results are fully
reproducible: re-running the scripts produces identical files.
"""
import os

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))

RAW_XLSX = os.path.join(PROJECT_ROOT, 'data', 'raw', 'online_retail_II.xlsx')
EVAL_DIR = os.path.join(PROJECT_ROOT, 'data', 'eval')          # generated, git-ignored
RESULTS_DIR = os.path.join(PROJECT_ROOT, 'results')            # committed: evidence for the dissertation

RAW_CACHE = os.path.join(EVAL_DIR, 'raw_full.parquet')          # both sheets, read once
STAGE0_REPORT = os.path.join(RESULTS_DIR, 'stage0_report.csv')
GROUND_TRUTH = os.path.join(EVAL_DIR, 'ground_truth.csv')
INJECTED_BATCH = os.path.join(EVAL_DIR, 'injected_batch.csv')
FAULT_MANIFEST = os.path.join(EVAL_DIR, 'fault_manifest.csv')

SEED = 42
SAMPLE_SIZE = 2000          # clean ground-truth rows in the evaluation batch
FAULT_RATE = 0.10           # share of sampled rows that receive one injected fault
NOVEL_SHARE = 1 / 3         # share of currency/type faults using formats the baseline was not designed for

DATA_COLUMNS = ['Invoice', 'StockCode', 'Description', 'Quantity',
                'InvoiceDate', 'Price', 'Customer ID', 'Country']

FAULT_CATEGORIES = ['currency_symbol', 'type_mismatch', 'null_injection',
                    'duplicate_record', 'encoding_error']
