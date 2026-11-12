"""
Retry feedback for the remediation loop (12 Nov 2026).

Before this, a failed attempt only told the agent "Validation failed after applying
fix: <the same error>". It never said WHICH fix had been tried or what it did, and at
temperature 0 the same input gives the same answer, so the agent repeated the same
failed fix on every retry. The message below tells the agent what it tried, what the
value became, why it still fails, and asks for a different approach.

Used by BOTH agent/remediation_loop.py (live) and evaluation/run_agent.py (evaluation),
so the agent receives identical feedback in both.
"""
import json


def describe(decision):
    params = json.dumps(getattr(decision, 'parameters', {}) or {}, default=str)
    return f"{decision.function_name} {params} on '{decision.target_column}'"


def retry_feedback(decision, row_before, row_after, problem, original_trace, tried=None):
    """Build the error trace for the next attempt.

    decision:       the failed decision (function_name, target_column, parameters)
    row_before:     the row the fix was applied to
    row_after:      the row after the fix (None if the fix did not execute)
    problem:        why it failed (validation errors, sandbox exception or rejection)
    original_trace: the record's original error trace from the validation gate
    tried:          descriptions of ALL fixes tried so far for this record (incl. this one)
    """
    col = decision.target_column
    lines = [f"Your previous fix did not work. You tried: {describe(decision)}."]
    if row_after is not None:
        before = (row_before or {}).get(col)
        after = row_after.get(col)
        if str(before) == str(after):
            lines.append(f"It left '{col}' unchanged as {after!r}.")
        else:
            lines.append(f"It changed '{col}' from {before!r} to {after!r}.")
    lines.append(f"Why it failed: {problem}")
    if tried and len(tried) > 1:
        lines.append("Fixes already tried for this record, all failed: " + "; ".join(tried) + ".")
    lines.append(f"Original errors: {original_trace}")
    lines.append("Do not repeat a fix that already failed. Choose a different function or different "
                 "parameters, or escalate if the correct value cannot be recovered from the record.")
    return " ".join(lines)
