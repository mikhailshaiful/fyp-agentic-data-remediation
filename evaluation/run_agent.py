"""
End-to-end AGENT evaluation (Objective 3) -- the counterpart of run_baseline.py.

The agent is scored on EXACTLY the same injected batch, with the same
validation gate and the same scoring code as the rule-based baseline.
The only thing that changes is WHO chooses the fix:
    baseline -> one fixed rule per column
    agent    -> GPT-4o-mini, record by record, with up to 3 attempts,
                each fix executed in the Docker sandbox and re-validated

Steps:
  1. Load the same ground truth + injected batch (no re-sampling)
  2. Same validation gate -> clean / quarantine
  3. For every quarantined record: agent -> sandbox -> re-validate -> retry
  4. Log every attempt (function, parameters, reasoning, result)
  5. Score with evaluation/scoring.py -> results/agent_*.csv / .json

Safeguards:
  * If OpenAI credits run out (or the API is unreachable) the run STOPS.
    It never records an infrastructure failure as an agent failure, which
    would make the agent look worse than it is.
  * Progress is saved after every record, so a stopped run resumes where
    it left off without paying for the same API calls twice.
  * --agent mock replaces the LLM with a scripted stand-in so the whole
    harness can be tested for free. Mock results are saved under a
    different name (agent_mock_*) and are NOT evaluation results.

Run:
  venv/bin/python -m evaluation.run_agent                      # real run (needs credits + Docker)
  venv/bin/python -m evaluation.run_agent --agent mock         # free harness test
  venv/bin/python -m evaluation.run_agent --limit 5            # try the first 5 records only
  venv/bin/python -m evaluation.run_agent --executor local     # skip Docker (debugging only)
  venv/bin/python -m evaluation.run_agent --fresh              # ignore saved progress
"""
import argparse
import json
import os
import time
from datetime import datetime

import pandas as pd

from evaluation import config as C
from evaluation import scoring
from quality.validation import validate_frame, validate_row, DUPLICATE_KEY

MAX_RETRIES = 3            # same bound as agent/remediation_loop.py
ESCALATE = 'escalate'        # the agent's "hand to a human" action (no sandbox, no change)
from agent.retry_feedback import retry_feedback, describe
MODEL_NAME = 'gpt-4o-mini'  # same model and temperature as agent/diagnoser.py
TEMPERATURE = 0


def progress_file(method):
    """Per-record results saved as they happen (git-ignored, under data/eval/)."""
    return os.path.join(C.EVAL_DIR, f'{method}_progress.jsonl')


# ---------------------------------------------------------------------------
# Steps 1-2: the same inputs and the same validation gate as the baseline
# ---------------------------------------------------------------------------
def load_inputs():
    """Load the files run_baseline.py produced. Nothing is re-sampled, so the
    agent sees exactly the same 2,040 rows and 200 faults as the baseline."""
    for path in (C.GROUND_TRUTH, C.INJECTED_BATCH, C.FAULT_MANIFEST):
        if not os.path.exists(path):
            raise SystemExit(f"Missing {path}. Run `python -m evaluation.run_baseline` first.")
    read = lambda p: pd.read_csv(p, dtype=str, keep_default_na=False, na_values=[''])
    return read(C.GROUND_TRUTH), read(C.INJECTED_BATCH), read(C.FAULT_MANIFEST)


def validation_gate(batch):
    """Same call as run_baseline.py STEP 3 -> (clean rows, quarantined rows, failures)."""
    summary, failures = validate_frame(batch, batch_id='eval_injected_batch')
    for rule, n in summary['rule_violations'].items():
        print(f"    {n:>4}  {rule}")
    quarantined = batch.loc[sorted(failures)]
    clean = batch.drop(index=list(failures))
    return clean, quarantined, failures


# ---------------------------------------------------------------------------
# The decision-maker: the real LLM agent, or a free scripted stand-in
# ---------------------------------------------------------------------------
class StopRun(Exception):
    """Infrastructure failure (no credits, no network): stop, don't score."""


class OpenAIAgent:
    """The production agent from agent/diagnoser.py (same prompt, model, schema)."""
    name = 'agent'

    def __init__(self):
        from agent.diagnoser import setup_agent
        if not os.getenv('OPENAI_API_KEY'):
            raise StopRun("OPENAI_API_KEY is not set (.env).")
        self.chain = setup_agent()

    def decide(self, row, error_trace):
        import openai
        try:
            return self.chain.invoke({"row_data": json.dumps(row, default=str),
                                      "error_trace": error_trace})
        except openai.RateLimitError as e:
            if 'insufficient_quota' in str(e):
                raise StopRun("OpenAI credits exhausted (429 insufficient_quota).") from e
            raise StopRun(f"OpenAI rate limit persisted after retries: {e}") from e
        except (openai.APIConnectionError, openai.AuthenticationError,
                openai.PermissionDeniedError) as e:
            raise StopRun(f"OpenAI API unavailable: {type(e).__name__}: {e}") from e
        except openai.BadRequestError as e:
            # HTTP 400 = OUR request is malformed (e.g. a schema OpenAI rejects). That is a
            # harness bug, not an agent decision, so it must not be scored as an agent failure.
            raise StopRun(f"OpenAI rejected the request (harness bug, not an agent failure): {e}") from e
        # Anything else (e.g. an output that does not fit the schema) is the
        # agent's own failure and is counted as a failed attempt by the caller.


class Decision:
    """Same fields as agent.diagnoser.TransformationFunction."""
    def __init__(self, function_name, target_column, parameters, reasoning):
        self.function_name, self.target_column = function_name, target_column
        self.parameters, self.reasoning = parameters, reasoning


class MockAgent:
    """
    HARNESS TEST ONLY. Picks a fix for the first failing column from a fixed
    script, so every code path (sandbox, re-validation, retries, drops,
    logging, scoring) can be exercised without API credits. Its numbers say
    nothing about the LLM and must never be reported as agent results.
    """
    name = 'agent_mock'
    SCRIPT = {
        'Quantity':    ('regex-replace', {'pattern': r'^\D*(\d+).*$', 'replacement': r'\1'}),
        'Price':       ('regex-replace', {'pattern': r'[^0-9.]', 'replacement': ''}),
        'Customer ID': ('null-impute',   {'impute_value': 'UNKNOWN'}),
        'Description': ('regex-replace', {'pattern': r'[^\x20-\x7E]', 'replacement': ''}),
    }

    def decide(self, row, error_trace):
        errors = _first_json_object(error_trace)
        column = next(iter(errors), None)
        if column == DUPLICATE_KEY:
            return Decision('deduplicate', DUPLICATE_KEY, {'subset_columns': []}, 'scripted: duplicate')
        fn, params = self.SCRIPT.get(column, ('null-impute', {'impute_value': ''}))
        return Decision(fn, column, params, f'scripted rule for {column}')


def _first_json_object(text):
    """Pull the {column: error} JSON out of an error trace (it may be prefixed)."""
    try:
        start = text.index('{')
        return json.loads(text[start:text.rindex('}') + 1])
    except (ValueError, json.JSONDecodeError):
        return {}


# ---------------------------------------------------------------------------
# Where the fix runs: the Docker sandbox (default), or in-process (debug)
# ---------------------------------------------------------------------------
class SandboxExecutor:
    """The production path: agent/remediation_loop.run_in_sandbox
    (no network, 128 MB memory, 10 s timeout, container always removed)."""
    name = 'sandbox'

    def __init__(self):
        import docker
        from agent.remediation_loop import build_sandbox_image, run_in_sandbox
        try:
            self.client = docker.from_env()
            self.client.ping()
        except Exception as e:
            raise StopRun(f"Docker is not running: {e}") from e
        build_sandbox_image(self.client)
        self._run = run_in_sandbox

    def run(self, row, decision):
        return self._run(self.client, row, decision.function_name,
                         decision.target_column, decision.parameters)


class LocalExecutor:
    """DEBUG ONLY: same library and same result format as sandbox/executor.py,
    but in this Python process, so it has none of the sandbox's isolation."""
    name = 'local'

    def run(self, row, decision):
        from sandbox import transformation_library as lib
        functions = {'strip-and-cast': lib.strip_and_cast, 'regex-replace': lib.regex_replace,
                     'type-coerce': lib.type_coerce, 'null-impute': lib.null_impute}
        if decision.function_name == 'deduplicate':
            return {"status": "dropped", "message": "Record removed as a duplicate"}
        fn = functions.get(decision.function_name)
        if fn is None:
            return {"status": "error", "message": f"Unknown function: {decision.function_name}"}
        try:
            new_row = dict(row)
            new_row[decision.target_column] = fn(row.get(decision.target_column), **decision.parameters)
            return {"status": "success", "cleaned_row": new_row}
        except Exception as e:
            return {"status": "error", "message": str(e)}


# ---------------------------------------------------------------------------
# Step 3-4: the retry loop for ONE record (mirrors agent/remediation_loop.py)
# ---------------------------------------------------------------------------
def remediate_record(agent, executor, row, error_trace, clean):
    """
    Up to MAX_RETRIES attempts of: agent decides -> sandbox executes ->
    same rules re-validate. A failed attempt feeds its error back to the agent.

    Returns (outcome, attempt_log). outcome has the shape scoring.score expects:
        {'status': 'resolved'|'dropped'|'unresolved', 'row', 'seconds', 'attempts'}
    """
    start = time.perf_counter()
    original_trace = error_trace
    current_trace = error_trace
    log = []
    status, final_row = 'unresolved', None
    agent_escalated = False
    tried = []               # every fix tried for this record, fed back on retry

    for attempt in range(1, MAX_RETRIES + 1):
        entry = {'attempt': attempt, 'error_trace_in': current_trace, 'function': None,
                 'target_column': None, 'parameters': None, 'reasoning': None,
                 'sandbox_status': None, 'passed': False, 'error_after': None,
                 'llm_s': 0.0, 'sandbox_s': 0.0, 'validation_s': 0.0}   # per-stage timing
        log.append(entry)

        # 1. Agent diagnosis (StopRun propagates: infrastructure, not the agent)
        t = time.perf_counter()
        try:
            decision = agent.decide(row, current_trace)
        except StopRun:
            raise
        except Exception as e:
            entry['llm_s'] = time.perf_counter() - t
            entry['error_after'] = f"Agent output error: {e}"
            current_trace = f"Your previous answer could not be used ({e}). Original errors: {original_trace}"
            continue
        entry['llm_s'] = time.perf_counter() - t
        entry.update(function=decision.function_name, target_column=decision.target_column,
                     parameters=json.dumps(decision.parameters, default=str),
                     reasoning=decision.reasoning)

        if decision.function_name != ESCALATE:
            tried.append(describe(decision))

        # 2a. The agent may decline to repair (12 Nov 2026 design fix): an escalated
        #     record changes nothing, never reaches the sandbox and stays unresolved.
        if decision.function_name == ESCALATE:
            entry['sandbox_status'] = 'escalated'
            entry['error_after'] = 'Escalated by the agent to a human'
            agent_escalated = True
            break

        # 2b. Execution in the sandbox
        t = time.perf_counter()
        result = executor.run(row, decision)
        entry['sandbox_s'] = time.perf_counter() - t
        entry['sandbox_status'] = result.get('status')

        if result.get('status') == 'error':
            entry['error_after'] = f"Sandbox Exception: {result.get('message')}"
            current_trace = retry_feedback(decision, row, None, entry['error_after'], original_trace, tried)
            continue

        if result.get('status') == 'dropped':
            # SAFETY (same rule as the production loop): a drop only counts for
            # a record the gate flagged as a duplicate.
            if DUPLICATE_KEY in str(original_trace):
                entry['passed'] = True
                status = 'dropped'
                break
            entry['error_after'] = "Drop rejected: record is not a duplicate"
            current_trace = retry_feedback(decision, row, None,
                                           "'deduplicate' only applies to duplicate records.", original_trace, tried)
            continue

        # 3. Re-validation with the SAME rules, against the batch's clean rows
        #    (so a "fix" that turns the record into a duplicate is also caught)
        cleaned = result.get('cleaned_row')
        t = time.perf_counter()
        is_valid, new_error = validate_row(cleaned, reference=clean)
        entry['validation_s'] = time.perf_counter() - t
        if is_valid:
            entry['passed'] = True
            status, final_row = 'resolved', cleaned
            break
        entry['error_after'] = new_error
        current_trace = retry_feedback(decision, row, cleaned, new_error, original_trace, tried)
        row = cleaned            # keep partial progress for the next attempt

    outcome = {'status': status, 'row': final_row,
               'seconds': time.perf_counter() - start, 'attempts': len(log),
               'agent_escalated': agent_escalated,   # declined by the agent vs. ran out of attempts
               # where the time went (answers "why is the agent slower than the baseline?")
               'llm_s': sum(a['llm_s'] for a in log),
               'sandbox_s': sum(a['sandbox_s'] for a in log),
               'validation_s': sum(a['validation_s'] for a in log)}
    return outcome, log


# ---------------------------------------------------------------------------
# Main: resumeable run over every quarantined record, then scoring
# ---------------------------------------------------------------------------
def load_progress(path, executor_name):
    done = {}
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                rec = json.loads(line)
                if rec['executor'] != executor_name:
                    raise SystemExit(f"{path} was made with --executor {rec['executor']}. "
                                     f"Use the same executor or pass --fresh.")
                done[rec['record_key']] = rec
    return done


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--agent', choices=['openai', 'mock'], default='openai')
    p.add_argument('--executor', choices=['sandbox', 'local'], default='sandbox')
    p.add_argument('--limit', type=int, help='process only the first N quarantined records (no scoring)')
    p.add_argument('--fresh', action='store_true', help='discard saved progress and start again')
    args = p.parse_args()

    print("STEP 1  Load the same ground truth and injected batch as the baseline")
    gt, batch, manifest = load_inputs()
    print(f"  {len(batch):,} rows, {len(manifest)} injected faults")

    print("\nSTEP 2  Validation gate (Great Expectations + duplicate check)")
    clean, quarantined, failures = validation_gate(batch)
    print(f"  clean: {len(clean):,}   quarantined: {len(quarantined):,}")

    print(f"\nSTEP 3  Remediation  (agent={args.agent}, executor={args.executor}, max {MAX_RETRIES} attempts)")
    try:
        agent = OpenAIAgent() if args.agent == 'openai' else MockAgent()
        executor = SandboxExecutor() if args.executor == 'sandbox' else LocalExecutor()
    except StopRun as e:
        raise SystemExit(f"  STOPPED before starting: {e}")
    method = agent.name if args.executor == 'sandbox' else f'{agent.name}_local'
    if args.agent == 'mock':
        print("  NOTE: mock agent = harness test only; these are NOT agent results.")

    os.makedirs(C.EVAL_DIR, exist_ok=True)
    prog_path = progress_file(method)
    if args.fresh and os.path.exists(prog_path):
        os.remove(prog_path)
    done = load_progress(prog_path, executor.name)
    if done:
        print(f"  resuming: {len(done)} records already done (saved in {prog_path})")

    todo = list(quarantined.iterrows())
    if args.limit:
        todo = todo[:args.limit]
    stopped = None
    with open(prog_path, 'a') as prog:
        for n, (idx, row) in enumerate(todo, 1):
            key = row['record_key']
            if key in done:
                continue
            record = {c: (None if pd.isna(v) else v) for c, v in row.items() if c != 'record_key'}
            trace = json.dumps(failures[idx])
            try:
                outcome, log = remediate_record(agent, executor, record, trace, clean)
            except StopRun as e:
                stopped = str(e)
                break
            done[key] = {'record_key': key, 'executor': executor.name, 'outcome': outcome, 'log': log}
            prog.write(json.dumps(done[key], default=str) + '\n')
            prog.flush()                       # saved now, so a crash loses nothing
            last = log[-1]
            print(f"  [{n:>3}/{len(todo)}] {key:<16} {outcome['status']:<10} "
                  f"attempts={outcome['attempts']}  last={last['function']}({last['target_column']})  "
                  f"{outcome['seconds']:.1f}s (llm {outcome['llm_s']:.1f} / sandbox {outcome['sandbox_s']:.1f} "
                  f"/ validate {outcome['validation_s']:.1f})", flush=True)

    if stopped:
        print(f"\n  STOPPED: {stopped}")
        print(f"  {len(done)} of {len(quarantined)} records are saved; re-run the same command to resume.")
        print("  No scores were written, so no partial result can be mistaken for a final one.")
        raise SystemExit(1)

    # Step 4: every attempt, with the agent's reasoning, for the dissertation
    attempts = [{'method': method, 'record_key': k, **a} for k, rec in done.items() for a in rec['log']]
    os.makedirs(C.RESULTS_DIR, exist_ok=True)
    if args.limit:
        tally = pd.Series([rec['outcome']['status'] for rec in done.values()]).value_counts()
        print(f"\n  --limit run: {len(done)} records processed (not scored)\n{tally.to_string()}")
        return
    pd.DataFrame(attempts).to_csv(os.path.join(C.RESULTS_DIR, f'{method}_attempts.csv'), index=False)
    with open(os.path.join(C.RESULTS_DIR, f'{method}_run_info.json'), 'w') as f:
        json.dump({'method': method, 'agent': args.agent, 'model': MODEL_NAME if args.agent == 'openai' else None,
                   'temperature': TEMPERATURE, 'executor': executor.name, 'max_retries': MAX_RETRIES,
                   'records': len(done), 'llm_calls': sum(1 for a in attempts if a['function']),
                   'agent_escalations': sum(1 for rec in done.values() if rec['outcome'].get('agent_escalated')),
                   'finished_at': datetime.now().isoformat(timespec='seconds')}, f, indent=2)

    print("\nSTEP 5  Scoring against ground truth (same code as the baseline)")
    outcomes = {k: rec['outcome'] for k, rec in done.items()}
    _, summ, fps = scoring.score(method, manifest, gt, set(quarantined['record_key']),
                                 outcomes, set(clean['record_key']))
    scoring.print_summary(method, summ, fps)
    print(f"\nSaved: {C.RESULTS_DIR}/{method}_per_record.csv, _summary.csv, _summary.json, "
          f"_attempts.csv, _run_info.json")


if __name__ == '__main__':
    main()
