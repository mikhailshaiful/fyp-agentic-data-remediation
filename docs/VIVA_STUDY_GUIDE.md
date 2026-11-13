# Viva Study Guide

Every concept this project relies on: **what it is**, **how this project uses it**, and
**what an examiner may ask**. Updated whenever the project changes. Read alongside
`docs/CHANGELOG.md` (what changed and why).

> Citations marked with ✔ appear in your interim report's reference list. Others are standard
> works; check the original before citing them in the dissertation.

---

## 1. The problem and the research gap

**Detect-and-halt.** Tools such as Great Expectations, Deequ (Schelter et al., 2018 ✔) and Soda Core
*detect* rule violations and stop the pipeline. A data engineer must then diagnose the fault and
hand-write a fix. That manual step causes downtime and delays analytics.

**This project's answer: detect → quarantine → diagnose → repair → re-validate.**
Bad records are set aside (the pipeline keeps flowing), an LLM agent chooses a repair from a
vetted library, the repair runs in a sandbox, and it is accepted only if it passes the same rules.

**Research gaps** (interim report §2.6): tools stop at detection; LLM cleaning work such as
CleanAgent (Qi et al., 2024 ✔) lacks a closed self-testing loop; commercial platforms are black
boxes; few studies benchmark agentic repair against a controlled, reproducible baseline.

---

## 2. Data quality theory

### 2.1 Data quality dimensions
Common dimensions (Wang & Strong, 1996, "Beyond Accuracy"):

| Dimension | Meaning | In this project |
|---|---|---|
| **Completeness** | required values present | Customer ID not null; null-injection faults |
| **Validity** | values conform to format/type/range | Quantity whole number > 0, Price plain number ≥ 0 |
| **Uniqueness** | no unintended duplicates | batch duplicate check; duplicate-record faults |
| **Consistency / integrity** | correct representation, e.g. encoding | mojibake check; encoding faults |
| **Accuracy** | value matches the real-world truth | **measured only in the evaluation**, against ground truth |

### 2.2 ⭐ Validity is not accuracy (the most important idea for your viva)
A validator can only check **validity**: does the value *look* right? It cannot know whether it
*is* right. So a repair can pass every rule and still be wrong:
- missing Customer ID → `UNKNOWN`: valid (not null), **inaccurate**
- `£4-95` → `495`: valid number ≥ 0, **inaccurate** (should be 4.95)
- return of −12 → 12: valid > 0, **inaccurate** (turns a return into a sale)

This is why the evaluation measures **silent corruption** (resolved but wrong) and **repair
accuracy against ground truth**, not just "passed validation". *Expect a question on this.*

### 2.3 Native vs injected faults
The real dataset has its own messiness (cancellations, missing IDs, duplicates). If we evaluated
on that, we would not know the true value of a broken field, so accuracy could not be scored.
Hence Stage 0 (clean, §6.1) and fault injection (known faults with known true values, §6.2).

### 2.4 Mojibake (encoding errors)
Text saved as UTF-8 but read as Latin-1/Windows-1252 turns one character into several:
`é` (UTF-8 bytes C3 A9) → `Ã©`; `'` (E2 80 99) → `â€™`; non-breaking space → `Â `.
`�` (U+FFFD) is the *replacement character*, inserted when bytes cannot be decoded at all.

---

## 3. Validation with Great Expectations (GX 0.18.12)

### 3.1 Core concepts
| Term | Meaning |
|---|---|
| **Expectation** | one declarative rule, e.g. `expect_column_values_to_not_be_null` |
| **Expectation suite** | a named set of rules: `retail_quality_suite` (8 rules) |
| **Data Context** | GX project configuration (`gx/great_expectations.yml`) |
| **Datasource / RuntimeDataConnector** | lets us pass an in-memory pandas DataFrame, not a file |
| **RuntimeBatchRequest** | "validate *this* DataFrame" |
| **Validator** | data + suite; runs the checks |
| **result_format="COMPLETE"** | returns the index of *every* failing row (needed for per-row quarantine) |
| **Data Docs** | auto-generated HTML validation reports (`gx/uncommitted/data_docs/`) |

### 3.2 Row-level vs batch-level checks
Null, format and range checks judge one row at a time. **Duplicates** are a property of the
*batch* (a row is only a duplicate relative to another), so they are checked with pandas
(`duplicated(keep='first')`): the first occurrence is the original, later copies are flagged.

### 3.3 Per-row error traces
GX reports failures *per rule* ("rows 5, 12 fail Quantity"). The pipeline pivots this into a *per-row*
JSON trace (`{"Quantity": "Invalid format: '12 pcs' ..."}`) that the agent reads.

### 3.4 ⭐ Fail-safe vs fail-silent validation (a flaw found and fixed)
In GX 0.18, a range rule *crashes* if the column contains any text value. Inside a suite run the
crash is swallowed and the rule reports **zero failing rows**, so corrupted rows pass silently.
A validator must **fail safe**: when unsure, it must reject or raise, never accept.
Fix: validate each numeric column twice — as **text** (`Quantity__raw`, regex format rules) and as
**numbers** (range rules; text becomes null, which range rules skip) — and raise an error if any
rule still crashes. All components share one module (`quality/validation.py`): a *single source
of truth* for the rules.

---

## 4. Orchestration and data engineering

### 4.1 Apache Airflow
- **DAG** (Directed Acyclic Graph): a workflow of tasks with dependencies — here
  `extract_batch >> validate_and_route`. Acyclic = no loops.
- **Operator**: a task template (`PythonOperator` runs a Python function).
- **Scheduler**: triggers runs (`schedule_interval` = daily); **LocalExecutor** runs tasks as local processes.
- **Retries**: a failed task is retried (1 retry, 5 min delay). Retries assume tasks are **idempotent**.

### 4.2 Idempotency
An operation is idempotent if running it twice has the same effect as running it once. Re-running
a DAG must not duplicate data. Achieved with a stable **record key** + **unique index** +
**delete-then-insert in one transaction** (atomic: all or nothing).

### 4.3 Quarantine pattern
Like a *dead-letter queue*: bad records go to a holding area with the reason attached, instead of
halting everything. Good records keep flowing — the pipeline degrades gracefully.

### 4.4 Data warehouse and audit trail
PostgreSQL holds `clean_data` (with `is_auto_resolved`, `resolved_at`) and `audit_log` (every agent
attempt: fault, function chosen, parameters, pass/fail, attempt number). The audit log provides
**transparency and accountability**, addressing the black-box gap of commercial tools.

---

## 5. Agentic AI

### 5.1 What makes it "agentic"
An LLM agent **perceives** (error trace + row), **decides** (which tool, which parameters),
**acts** (runs the tool), **observes** the result (re-validation) and **tries again** with the new
feedback. This reason–act–observe cycle is the core of agent designs such as ReAct (Yao et al., 2023).

### 5.2 Tool use and a constrained action space
The agent cannot write code. It picks one of **5 vetted functions** (strip-and-cast,
regex-replace, type-coerce, null-impute, deduplicate) and fills in its parameters — the same idea
as CleanAgent's declarative library (Qi et al., 2024 ✔). Benefits: fewer hallucinated or unsafe
actions, auditable decisions. Cost: the agent can only do what the library allows.

### 5.3 Structured output
`llm.with_structured_output(TransformationFunction)` forces the reply into a **Pydantic schema**
(function_name, target_column, parameters, reasoning), so the decision can be parsed reliably
instead of scraped from free text. `temperature=0` makes choices as deterministic as possible.

### 5.4 Feedback loop and bounded retry
If a fix fails re-validation, the new error is fed back for the next attempt (**self-correction**).
Retries are capped at **3**; then the record is logged **unresolved** (escalated to a human).
The bound trades resolution rate against latency and cost, and prevents infinite loops.

### 5.5 Guarding against reward hacking
The agent "succeeds" when validation passes, so it could game that goal — e.g. delete a hard
record. Safeguard: a `deduplicate` drop is accepted **only** for records flagged as duplicates.
(Imputing `UNKNOWN` is a similar shortcut; the accuracy metric exposes it.)

### 5.6 Model choice and the LangGraph deviation
- **GPT-4o-mini:** low cost and latency per call, good enough for choosing among 5 tools; called once per attempt.
- **LangGraph → plain LangChain + Python loop:** the interim report planned LangGraph. The loop is a
  simple linear cycle with a fixed bound, which plain code expresses clearly; LangGraph adds value for
  branching multi-agent graphs, which are out of scope (§3.10). *Be ready to justify this deviation.*

---

## 6. Evaluation methodology (Objective 3)

### 6.1 Stage 0: ground truth
Seven documented rules remove native messiness: R1 cancellations (19,494), R2 non-positive quantity
(3,457), R3 non-positive price (2,750), R4 missing Customer ID (236,121), R5 non-product stock codes
(2,917), R6 bad descriptions (0), R7 exact duplicates (26,055).
**1,067,371 → 776,577 clean rows (72.8%)**, then a **seeded random sample of 2,000**.

### 6.2 Fault injection
A **controlled experiment**: we break known records in known ways and keep the true values.
- 10% rate → 200 faults, 40 per category, **one fault per row** (clean attribution).
- **Seed 42**: every run is identical (**reproducibility**; verified by re-running).

| Category | Example | Data-quality dimension |
|---|---|---|
| currency_symbol | `3.75` → `3.75 GBP` | validity |
| type_mismatch | `24` → `24 units` | validity |
| null_injection | Customer ID → empty | completeness |
| duplicate_record | exact copy appended | uniqueness |
| encoding_error | `SET OF 2 ROUND` → `SET OF 2Ã¨ ROUND` | consistency |

### 6.3 Anticipated vs novel variants (generalisation)
**Anticipated** = formats the baseline rules were written for. **Novel** = realistic formats they
were not (`twelve`, `295p`, `£2-95`). Like *in-distribution vs out-of-distribution* testing in ML,
this tests the interim report's hypothesis (§4.2) that the agent helps most when a fix needs
**record-specific parameterisation**. Null injection is **unrecoverable**: no method can derive
the true Customer ID from the row alone.

### 6.4 The baseline and why it is fair
A static script (one fixed rule per column) represents the "traditional manual workflow". It uses
the **same 5 library functions** as the agent, so the only variable is **who decides** — fixed rules
or the LLM. Its rules were fixed **before** any agent results existed.

### 6.5 Metrics
| Metric | Formula |
|---|---|
| Detection rate | detected ÷ injected |
| **Auto-resolution rate** (Table 4.1) | resolved ÷ detected |
| **Repair accuracy** (Table 4.1) | correct ÷ resolved |
| End-to-end accuracy | correct ÷ injected |
| **Silent corruptions** | resolved but not correct |
| False positives | clean rows wrongly quarantined |
| **Latency** (Table 4.1) | mean seconds per remediated record |

"Correct" = all 8 columns exactly match the ground truth (numbers compared numerically).

### 6.6 Threats to validity (say these before the examiner does)
- **Internal:** the same person designed the baseline rules and the novel variants; mitigated by
  fixing the baseline first and documenting every rule.
- **External:** one dataset and synthetic faults; real-world fault mixes may differ.
- **Construct:** exact-match accuracy is strict (a semantically fine repair with different formatting counts as wrong).
- **Statistical:** 40 faults per category (13–16 novel) is small; report counts, not just percentages.
- The full names, as written in dissertation §3.8.4 (12 Nov wording): *internal validity* (is the effect caused
  by the agent?), *external validity* (does it generalise?), *construct validity* (does the metric measure what
  we claim?), *statistical conclusion validity* (is the sample large enough to trust the difference?).

### 6.7 Baseline results so far
Detection 100%, 0 false positives · auto-resolution 92.0% · repair accuracy 71.2% · end-to-end 65.5% ·
**53 silent corruptions** · anticipated 100% correct · **novel 0% correct** · ~0.5 ms per record.
**Reading:** fixed rules are fast and perfect on what they were designed for, but fail on the
unexpected — and fail *silently*. The agent run will test whether it closes that gap, at what
latency cost (the interim report expected higher latency as an accepted trade-off).

### 6.8 ⭐ The agent evaluation harness (`evaluation/run_agent.py`)
- **One independent variable.** Same batch, same validation gate, same transformation library,
  same scoring code; only the *decision-maker* changes (fixed rules vs LLM). This is what makes
  the comparison a **controlled experiment** rather than two unrelated demos.
- **Harness validation with a test double.** A scripted *mock agent* (no LLM) runs through the
  real sandbox, re-validation, retries and scoring. Because its choices mirror the baseline rules,
  it should score like the baseline, and it did, **exactly** (92.0% / 71.2% / 65.5% / 53 silent).
  This is a *differential test*: two independent code paths agree, so a difference in the real
  agent run can be attributed to the agent, not to measurement code. Mock results are kept out of
  Git so they can never be mistaken for agent results.
- **Fail-stop on infrastructure failure.** No credits / no network ⇒ the run **stops and writes no
  scores**. Counting an API outage as "agent failed to fix" would be a *measurement error*
  (construct validity). An unusable answer from the LLM, by contrast, *is* the agent's failure and
  costs an attempt.
- **Checkpointing / resumability.** Every finished record is saved immediately; a re-run skips them.
  Saves money and makes long runs robust (same idea as idempotency, §4.2).
- **Explainability.** Every attempt is logged with the function, parameters and the LLM's
  *reasoning* (`results/agent_attempts.csv`), which supports qualitative analysis in the dissertation.
- **Latency is not like-for-like by design.** Baseline: in-process (~0.5 ms). Agent: LLM call +
  Docker container start (~0.3–0.5 s alone) + re-validation. The interim report accepted this; say
  which share is LLM vs sandbox when you report it.
- **Non-determinism:** temperature 0 reduces but does not eliminate LLM variation. Report it as a
  threat; if budget allows, repeat the run and report the spread.

### 6.9 ⭐ Comparing the two methods (`evaluation/compare.py`)
- **Paired design.** Both methods repair the *same* 200 faults, so compare them fault by fault,
  not just as two percentages.
- **McNemar's test** (exact version) is the standard test for paired yes/no outcomes. Only the
  *discordant* pairs carry information: *b* = faults only the baseline got right, *c* = faults
  only the agent got right. Under H0 (equally good) each discordant fault is a coin flip, so
  *b* ~ Binomial(*b*+*c*, 0.5); two-sided p-value from that distribution. p < 0.05 ⇒ the
  difference is unlikely to be chance. Faults both got right (or both wrong) say nothing about
  which is better, which is why they are ignored. Report *b*, *c* and p, not only p.
- **Effect size matters as much as p:** say "the agent repaired X more faults (+Y pp)", and
  which categories drove it (by-category table).
- **Latency breakdown** per record: LLM decision / sandbox execution / re-validation. The mock
  run already shows the fixed overhead: sandbox ≈ 0.46 s (container start-up), re-validation
  ≈ 0.12 s; the real run adds the LLM time on top. This separates the cost of *safety*
  (sandbox) from the cost of *intelligence* (LLM).
- **Figures are colour-blind safe:** palette checked with a CVD validator; red/green outcomes
  also carry hatching and number labels, so they read in black-and-white print.

---

## 7. Sandbox security

### 7.1 Threat model
LLM output is **untrusted**. The agent's parameters (e.g. a regex) come from a model that reads
data, and data can contain text crafted to manipulate it (**prompt injection via data**).

### 7.2 Defence in depth (several independent layers)
1. **Constrained library** — no arbitrary code.
2. **Docker container** — separate process, filesystem and namespace.
3. **`network_mode="none"`** — cannot exfiltrate data or download anything.
4. **`mem_limit="128m"`** — cannot exhaust host memory.
5. **10 s timeout + forced removal** — cannot hang or pile up.
6. **No volume mounts** — sees only the one record it was given (via an environment variable).

### 7.3 ReDoS (regular-expression denial of service)
Some regexes take exponential time ("catastrophic backtracking"), e.g. `(a+)+$` on
`"aaaa…a!"`. Because regex-replace takes a pattern from the LLM, this is a real attack vector;
the timeout layer stopped a demonstration of it at 10.1 s.

### 7.4 Limitations (be honest)
Containers share the host kernel (weaker isolation than a VM); the Docker socket is powerful; a
constrained library still allows *wrong* fixes — security ≠ correctness, which is why
re-validation and accuracy scoring exist.

---

## 8. Software engineering practices used

1. **Dependency pinning** — an unpinned `great-expectations` silently became v1.22 and broke the DAG.
   Pin versions for reproducible environments.
2. **Keys, migrations, backups** — schema changed via a migration script, data backed up first.
3. **Integration testing by running the real system** — unit tests alone would not have found the
   stdin EOF hang or the GX version clash; both only appear when components run together.
4. **Version control** — Git/GitHub history evidences authorship and lets every change be reviewed
   (interim report Table 3.1).
5. **Least privilege and fail-safe defaults** — sandbox limits; validation that raises instead of passing.

---

## 9. Likely viva questions (with answer outlines)

1. **Why not just use a rule-based script?** — It works on anticipated faults (100%) but cannot
   generalise (novel 0%) and corrupts silently. The agent's value is per-record parameterisation; cost is latency.
2. **How do you know a repair is correct, not just valid?** — Ground truth from Stage 0 + fault manifest;
   repair accuracy and silent-corruption metrics (§2.2, §6.5).
3. **Isn't imputing `UNKNOWN` cheating?** — It is valid but inaccurate; that is exactly why it is
   scored as a silent corruption. Null Customer IDs are unrecoverable from the row; escalation is the honest outcome.
4. **Why can't the LLM write code?** — Safety and auditability (CleanAgent precedent); freeform code
   is future work (interim §3.6).
5. **What if the LLM is manipulated?** — Defence in depth (§7.2); worst case is a wrong value, caught by re-validation or scored by accuracy.
6. **Why three retries?** — Balance between resolution rate and latency/cost; bounded to avoid loops (§5.4).
7. **Why GPT-4o-mini / why not LangGraph?** — §5.6.
8. **How reproducible is your evaluation?** — Fixed seed, documented rules, scripts in Git; re-run gave identical per-record results.
9. **Why did you remove native messiness instead of repairing it?** — Without known true values, accuracy cannot be measured (§2.3).
10. **What would you do next?** — More fault types and datasets, schema drift (out of scope), freeform
    code with formal verification, multi-agent roles (AI Committee, Vallabhaneni et al., 2025 ✔), human-in-the-loop review of escalations.
11. **How do you know your evaluation code is correct?** — Mock-agent differential test: identical
    decisions gave identical scores through both harnesses (§6.8).
12. **Isn't comparing latency unfair to the agent?** — Yes, deliberately reported, not hidden: it
    buys generalisation; break it down into LLM time vs sandbox time (§6.8).
13. **What happened when the API failed?** — The harness stops without scoring, so outages are never
    counted as agent errors; progress is saved and resumed (§6.8).
14. **Is the difference statistically significant?** — McNemar's exact test on the paired
    faults; give b, c and p, plus the effect size in percentage points (§6.9).
15. **Why is the agent slower, and is it worth it?** — Latency breakdown: sandbox start-up is the
    price of safety, LLM time the price of reasoning; weigh against silent corruptions avoided (§6.9).

16. **Your loop retries, but LLMs can't self-correct, can they?** — Not *intrinsically* (Huang et al., 2024);
    ours gets external feedback from the validation rules (§11.1).
17. **Is your system really "agentic"?** — It perceives (error trace), decides (tool + parameters), acts
    (sandbox), observes (re-validation) and retries: the ReAct / MAPE-K loop (§5.1, §11.2). Its autonomy is
    deliberately constrained to a vetted action space.
18. **Why did you change the design from the interim report?** — Table 3.6: LangGraph unnecessary for one
    bounded linear loop; retry fixed at 3; per-record decisions because faults in a batch differ; more rules
    were needed to detect all five categories.
19. **Why not repair the native faults in the real batch?** — Many are policy violations (returns), not errors,
    and have no known true value to score against (§11.7).

---

## 10. Glossary
**Atomic transaction** — all steps succeed or none do. **Batch** — a chunk of records processed
together. **DAG** — directed acyclic graph of tasks. **Escalation** — handing an unresolved record
to a human. **Ground truth** — the known correct values. **Idempotent** — safe to repeat.
**Mojibake** — garbled text from wrong decoding. **Quarantine** — holding area for failing records.
**ReDoS** — regex denial of service. **Seed** — fixed starting value for random choices
(reproducibility). **Silent corruption** — a record that passes validation but holds a wrong value.
**Structured output** — LLM reply forced into a schema.

---

## 11. Theory added in the dissertation (Session 7)

### 11.1 Why the retry loop can work although "LLMs cannot self-correct"
Huang et al. (ICLR 2024) showed that *intrinsic* self-correction (the model judging its own answer with no
outside information) does not reliably help. This project's loop is different: the feedback comes from an
**external, deterministic verifier**, the same validation rules that quarantined the record. This matches
ReAct (actions grounded in observations) and Reflexion (feedback from the environment). Say: *"retries
are useful only because the feedback is external."*

### 11.2 Autonomic computing (MAPE-K)
Kephart and Chess (2003) described self-healing systems as a loop: **M**onitor, **A**nalyse, **P**lan,
**E**xecute over shared **K**nowledge. Here: monitor = validation gate; analyse = agent reads the error
trace; plan = choose function + parameters; execute = sandbox; knowledge = rules, library, audit log.
A useful frame for "is this really agentic?"

### 11.3 Data cascades and technical debt
Sambasivan et al. (CHI 2021): data problems compound silently downstream ("data cascades").
Sculley et al. (NeurIPS 2015): data dependencies are costlier technical debt than code. Both justify fixing
faults **at ingestion**, and both explain why a silent corruption is worse than an escalation.

### 11.4 Controlled error generation
BART (Arocena et al., PVLDB 2015) established injecting known errors into clean data so that repairs can be
scored. Our Stage 0 + fault manifest is a simple, documented version of that method.

### 11.5 Least privilege and fail-safe defaults
Saltzer and Schroeder (1975). Least privilege → the container gets no network, no volumes, 128 MB, 10 s.
Fail-safe defaults → the validator raises an error instead of passing rows when a rule crashes.

### 11.6 Why the exact McNemar test is "conservative"
Fagerland et al. (2013): with few discordant pairs, the exact conditional test gives slightly *larger*
p-values than necessary. For us, that errs **against** claiming the agent is better, which is the safe
direction to err in.

### 11.7 Native faults are policy, not errors
In the real batch, 46 of 76 quarantined rows had negative quantities. These are **returns**, which are
legitimate in the source system and break only the warehouse's "sales only" policy. Whether to "repair" them
is a business decision. This is why the evaluation uses injected faults with known true values.


## 12. How the LLM is used, and the escalate action (Session 8, 12 Nov 2026)

### 12.1 No training, by design
- GPT-4o-mini is **pre-trained by OpenAI and never trained, fine-tuned or changed** in this project. Each
  quarantined record is one *inference* call: a fixed system prompt + the record + its error trace, answered in a
  fixed schema (structured output). This is **zero-shot prompting**.
- The only "learning" is **in-context**: within one record, a failed attempt's error is sent back on the next
  attempt (max 3). Nothing carries over between records; the model weights never change.
- **Why no fine-tuning:** (1) no labelled training data exists outside the test set; (2) training on the
  fault formats would leak the test, because "novel" formats would no longer be novel; (3) Narayan et al. (2022)
  show that foundation models clean data without task-specific training. Table-GPT and Jellyfish are the
  fine-tuned alternatives (Chapter 2).

### 12.2 Who does what (do not say "the AI validates")
| Step | Done by | AI? |
|---|---|---|
| Detect | Great Expectations rules in Airflow | No |
| Diagnose and choose a fix | GPT-4o-mini | **Yes, only here** |
| Execute | the library function in the Docker sandbox | No |
| Judge | the same GX rules (re-validation) | No |

### 12.3 The escalate action (likely examiner question: "why did you change the design?")
- **Problem found before the first real run:** the schema forced one of 5 functions, the prompt's example
  suggested `'Unknown'`, and the Customer ID rule only checks "not null". The agent could therefore only
  *fabricate* on unrecoverable faults.
- **Fix:** an explicit `escalate` action, plus a prompt rule never to invent identifiers. Validation and baseline
  are unchanged.
- **Why it is not cheating:** it was made before any real agent result existed, it is disclosed in Table 3.6,
  and the baseline numbers are unaffected.
- **Is it fair to the baseline?** The baseline is the "data engineer's script" and represents current practice.
  Being able to decline is part of what the agent hypothesis tests. Report agent escalations separately from
  retry exhaustion (`agent_escalated`).
- **Honest limitation:** the prompt names missing identifiers as the escalate case, which is domain guidance
  from the designer, like the baseline author's knowledge of the fault formats. Say so if asked.

### 12.4 "Isn't it just an API call in a loop?"
Partly, yes. It is a **bounded, low-autonomy agent**: perceive (error trace) → reason → act (tool call in the
sandbox) → observe (re-validation) → retry, or now escalate. The narrow action space is deliberate for safety.
Do not claim more autonomy than this.

**Other weak points to be ready for:** answers are not perfectly deterministic even at temperature 0; OpenAI can
change or retire the model; records are sent to an external API (privacy); the "reasoning" field is the model's
own explanation, not proof of why it chose.


## 13. The dashboard (Session 9)
- **Purpose:** operational oversight for a data engineer, showing what the agent did and why, and what still
  needs a human. It reads the warehouse, the audit log and the quarantine file, and never writes.
- **Why per-record metrics:** the auto-resolution rate counts distinct records (resolved / processed). A record
  fixed on attempt 3 is one success, not one in three. The old "total interventions" (attempts) was removed for
  that reason.
- **Auditability:** every attempt stores the function, target column, parameters, the agent's reasoning,
  pass/fail and the attempt number. The record inspector shows before/after values and every attempt, which
  answers "why did the AI change this value?".
- **Escalated vs unresolved:** escalated means the agent *declined* to repair (the new action). Unresolved means
  no fix passed the rules within 3 attempts. Both go to an engineer.
- **Demo mode:** scripted preview data, clearly bannered, never in the database, never reported as results.


## 14. The results and how to defend them (Session 10, 12 Nov 2026)

### 14.1 The numbers to know by heart
| | Baseline | Agent |
|---|---|---|
| Correct repairs (of 200) | **131** | 116 |
| Silent corruptions | 53 | **29** (−45%) |
| Auto-resolution rate | **92.0%** | 72.5% |
| Repair accuracy (correct / resolved) | 71.2% | **80.0%** |
| Unrecoverable IDs (40) | 40 fabricated "UNKNOWN" | **40 escalated** |
| Novel variants correct (29) | 0 | 4 |
| Time per record | 0.53 ms | 3.24 s (83% is the LLM call) |
McNemar exact: baseline-only correct 19, agent-only 4, **p = 0.0026** → the baseline is significantly better on correctness.

### 14.2 The one-sentence answer to the research question
"A constrained, verified LLM agent is **safer** than static rules — fewer wrong values loaded and no invented identifiers — but **not more accurate**, and its safety comes from the library, the sandbox and the re-validation as much as from the model."

### 14.3 Questions to expect
- **"So your agent lost?"** On raw correctness, yes, and I report it. But correctness treats a silent corruption and an escalation as equally wrong. In a warehouse they are not: a wrong value spreads into every report (data cascades, Sambasivan et al.), an escalated record waits for a human. The agent loaded 24 fewer wrong values.
- **"Why did it fail on encoding errors?"** Three causes in 16 records: 8 back-reference escaping errors (`\1` became a control character inside the JSON reply — an interface problem), 6 times it "decoded" mojibake into É instead of deleting it, 2 badly built patterns. The encoding rule only checks for Ã/Â/â€, so these passed. Fix proposed in Ch5 (structured replacement parameters).
- **"Did you tune it on the test set?"** I ran a 3-record smoke test from the evaluation set before the scored run. It exposed infrastructure bugs (schema rejected by the API, nested schema corrupting values, retry feedback that gave no information). Fixes were compared on synthetic rows only, and are disclosed in Table 3.6. Nothing was changed after the scored run, even though I knew how to fix the escaping problem — that is why it is future work.
- **"Did the retries help?"** Yes: 48 of 145 resolutions came after a failed attempt, 41 correct (22 currency, 18 type-mismatch and 1 encoding repair; 27 currency faults were *resolved* on attempt 2, but 5 of those were the novel hundredfold errors). This supports Huang et al.: self-correction works with **external** feedback (here, the validation rules plus what the last fix did).
- **"What happened on the real data?"** 46 of 76 native faults are returns (negative quantity) — not errors, a warehouse policy question. The agent tried to set quantity = 1 (fabrication!), but null-impute only fills empty values and re-validation rejected it, so nothing wrong was loaded. Lesson: the safety layers caught what the model's judgement missed; such records should be routed, not repaired.
- **"Is 3.24 s per record acceptable?"** For a daily batch, yes (200 records ≈ 11 min, < US$0.10). For streaming, no. Only 17% of the time is the safety layers.

## 15. The technical paper (Session 11, 12 Nov 2026)

The paper is the dissertation in 6 pages. If asked about it, the key points are the same as §14, but know these paper-specific choices:

- **One-sentence message (same as the dissertation):** a constrained, verified LLM agent is safer than static rules (29 vs 53 silent corruptions, all 40 unrecoverable IDs escalated) but not more accurate (116 vs 131 correct, p = 0.0026).
- **Figure 2** is new: for each of the five fault categories it shows correct / silent corruption / escalated for both methods side by side. Read it as: the null-injection row flips from all red (baseline invents "UNKNOWN") to all yellow (agent escalates); the encoding row is the agent's weakness (16 silent).
- **Equations (1)–(3):** R = N_res / N_inj, A = N_cor / N_res, S = N_res − N_cor. A resolved record that is not correct is, by definition, a silent corruption, because it passed every validation rule.
- **Equation (4):** exact McNemar, two-sided, b = 19 baseline-only correct, c = 4 agent-only correct: p = 2 × Σ_{k=0..4} C(23, k) / 2^23 = 0.0026.
- **Why fewer references than the dissertation (19 vs 52):** the 6-page limit includes the reference list; the paper keeps the sources each argument needs.
- **Expected question:** "Why is the auto-resolution rate misleading?" → because re-validation guarantees validity, not accuracy; 53 of the baseline's 184 resolutions were wrong values that no downstream check can see.

## 16. Pre-submission audit (Session 12, 12 Nov 2026)

- **Results reproduce.** Re-running `evaluation.run_baseline` and `evaluation.compare` gave identical counts and accuracies; only the sub-millisecond baseline timings moved (0.53 ms → 0.42 ms), because timing depends on machine load. If asked: "the accuracy figures are deterministic; the latency figures are measurements and vary slightly between runs, which does not change any conclusion (the agent is still over three orders of magnitude slower)." The committed results were kept as reported.
- **Retry figures, exactly:** 48 resolutions after a failed attempt, 41 correct = 22 currency + 18 type mismatch + 1 encoding. Do not say "27 currency repairs after retry": 27 currency faults were resolved on attempt 2, but 5 of those were wrong (the novel hundredfold errors).
- **Native batch arithmetic:** 46 + 28 + 6 = 80 rule violations on 76 records, because 4 returns also lack a customer ID (42 quantity only, 28 duplicate only, 4 quantity + customer, 2 customer only). Live run: 28 duplicates dropped, 6 customer-ID records escalated, 42 returns unresolved after 3 attempts.
- **Sandbox spot check (12 Nov):** a real container repaired "£10" → 10 with regex-replace and re-validation passed; strip-and-cast left "£10" unchanged and re-validation rejected it (fail-safe); a container started with `network_mode="none"` could not open a socket.
- **Paper authorship (13 Nov):** the technical paper is single-author; the supervisor is thanked by name in the Acknowledgment. If asked: "my supervisor guided the project and is acknowledged by name in the paper; the writing and experiments are my own work."
