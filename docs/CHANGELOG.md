# Project Change Log

Every change made to the project, **what** changed, **why**, and **how it was verified**.
Newest session at the bottom. Kept up to date at the end of every working session.

**How to see the exact line-by-line changes**
- From Session 3 onward, every change is a Git commit. In **VS Code** (open the whole `FYP` folder; the installed
  Antigravity 2.x is an agent hub and hands files to VS Code): open the **Source Control**
  panel (branch icon, left bar) → **Graph / Commits** → click a commit → click a file to see a
  side-by-side diff. On GitHub: repository → **Commits**.
- Session 2 happened *before* Git was set up, so its changes are inside the first commit
  ("Initial import") and Git cannot show them as a diff. They are documented below with
  **before / after** code instead.

| Commit | Session | Summary |
|---|---|---|
| `9011494` | 1 + 2 | Initial import (code as of 11 Nov 2026, including Session 2 fixes) |
| `9f90fd4` | 3 | README: repo link, dataset download, `.env.example` |
| `dc0975e` | 4 | Fault injection, rule-based baseline, shared validation |
| `c0c7881` | 4 | Docs: this change log and the viva study guide |
| `7ff37a1` | 5 | Agent evaluation harness, mock test, VS Code viewing |
| `39933b3` | 6 | Per-stage latency timing, comparison tables/figures, McNemar test |

---

## Session 1 — 10 Nov 2026 (earlier assistant session, before this log)

Recorded from `CONTEXT_HANDOFF.md`:
- Added `agent/__init__.py`, `sandbox/__init__.py`, `.gitignore`, `README.md`.
- Fixed `requirements.txt` (added streamlit, docker, python-dotenv, pydantic; removed unused langgraph).
- Mounted `db/init.sql` into the Postgres container.
- Integrated Great Expectations into the DAG (RuntimeDataConnector, `retail_quality_suite`
  with 3 rules, Data Docs) and added single-row GX re-validation to the remediation loop.

---

## Session 2 — 11 Nov 2026 morning: live run-through and integration fixes

**How these were found:** every component was run live in the terminal. Two serious bugs
(2.1 and 2.3) had been hidden because the AI agent failed earlier (OpenAI credits exhausted),
so execution never reached those parts.

### 2.1 Airflow DAG had never worked inside Docker — `docker-compose.yml`
- **Symptom:** `validate_and_route` crashed with `InvalidDataContextConfigError`.
- **Cause:** the container installed `great-expectations` *unpinned* → version 1.22, which cannot
  read the project's 0.18 configuration. All earlier results came from `verify.py` (outside Airflow).
- **Theory:** *dependency pinning / reproducible environments* (see study guide §8.1).

Before:
```yaml
version: '3.8'
  image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:2.9.1}
  _PIP_ADDITIONAL_REQUIREMENTS: ...great-expectations pandas psycopg2-binary openpyxl docker}
```
After:
```yaml
  # Python 3.11 image: Great Expectations 0.18.x does not support Python 3.12
  image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:2.9.1-python3.11}
  _PIP_ADDITIONAL_REQUIREMENTS: ...great-expectations==0.18.12 pandas psycopg2-binary openpyxl docker}
```
- **Verified:** DAG run inside Airflow → `state=success`.

### 2.2 Duplicate rows in the warehouse — DAG, `db/init.sql`, new `db/migrate_001_record_key.sql`
- **Symptom:** `clean_data` held 2,856 rows = the same 952 rows × 3 runs.
- **Cause:** every run *appended*; rows had no identity, so a re-run looked like new data.
- **Fix:** stable `record_key` per source row (`retail_ii:17` = row 17), a **unique index**, and an
  **idempotent** load (delete this batch's keys, then insert, in one transaction).
- **Theory:** *idempotency*, *natural vs surrogate keys*, *transactions* (study guide §8.2).

Before (`dags/ingest_validate_route.py`):
```python
sql_df.to_sql('clean_data', engine, if_exists='append', index=False)
```
After:
```python
df.insert(0, 'record_key', [f"{SOURCE_NAME}:{i}" for i in range(len(df))])   # in extract_batch
...
with engine.begin() as conn:                                                    # load_clean_rows
    conn.execute(text("DELETE FROM clean_data WHERE record_key = ANY(:keys)"), {"keys": keys})
    df.to_sql('clean_data', conn, if_exists='append', index=False)
```
Plus in `db/init.sql`: `record_key VARCHAR(50)` and
`CREATE UNIQUE INDEX clean_data_record_key_uq ON clean_data (record_key);`
- Old rows backed up to `db/backups/clean_data_before_migration_2026-11-11.csv`, then removed by the migration.
- **Verified:** two DAG runs back-to-back → 952 rows both times.

### 2.3 The Docker sandbox had never worked — `sandbox/executor.py`, `agent/remediation_loop.py`
- **Symptom:** a trivial fix timed out after 10 s, every time.
- **Cause:** the payload was sent to the container's stdin over a socket; closing the socket never
  delivered *end-of-file*, so `sys.stdin.read()` waited forever. Each hung container was also leaked.
- **Theory:** *sandboxing, defence in depth, resource limits, fail-safe cleanup* (study guide §5).

Before (`remediation_loop.py`):
```python
container = client.containers.run("fyp-sandbox:latest", stdin_open=True,
                                   network_mode="none", mem_limit="128m", detach=True)
socket = container.attach_socket(params={'stdin': 1, 'stream': 1})
socket._sock.sendall(json.dumps(payload).encode('utf-8'))
socket._sock.close()
result = container.wait(timeout=10)
logs = container.logs().decode('utf-8')
container.remove()          # never reached on timeout -> container leaked
```
After:
```python
container = client.containers.run("fyp-sandbox:latest",
    environment={"SANDBOX_PAYLOAD": json.dumps(payload, default=str)},
    network_mode="none", mem_limit="128m", detach=True)
...
finally:
    if container is not None:
        container.remove(force=True)     # always removed, even after timeout/crash
```
`executor.py` now reads `os.environ["SANDBOX_PAYLOAD"]` (stdin kept as a manual-test fallback).
- **Verified:** real fix in ~1 s; a deliberately hanging regex was killed at 10.1 s with 0 leftover containers.

### 2.4 Audit `record_id` was not unique — `agent/remediation_loop.py`
- **Cause:** `record_id` was the **Invoice** number, but one invoice has many line items
  (`C489449` covered 2 quarantined rows). The dashboard could not count records correctly.

Before: `record_id = row_dict.get('Invoice', f'row_{idx}')`
After:  `record_id = row_dict.pop('record_key', None) or f'row_{idx}'` (also hides the key from the agent)

### 2.5 Dashboard auto-resolution rate — `dashboard/app.py`
- **Cause:** divided by *attempts*; a record fixed on attempt 3 counted as 1 of 3.
- **Fix:** distinct resolved records ÷ distinct attempted records (interim report Table 4.1).

Before: `auto_resolved / total_attempts`
After:  `audit_df.loc[passed, 'record_id'].nunique() / audit_df['record_id'].nunique()`

### 2.6 Smaller fixes — `agent/remediation_loop.py`
- **Stale decision logged:** `'decision' in locals()` found the *previous* attempt's decision after an
  API failure. Now `decision = None` at the start of every attempt.
- **Unhelpful feedback:** wrong-type values were reported as `Invalid value: N/A`; now
  `Invalid value: '12' (type str)`, so the agent knows to coerce the type.
- **`resolved_at`** is now set when a record is auto-resolved.

### 2.7 Audit log cleared (data, not code)
- 288 rows from September, all `API_ERROR` (OpenAI 429 "no credits"), backed up to
  `db/backups/audit_log_before_clear_2026-11-11.csv`, then `TRUNCATE audit_log RESTART IDENTITY`.

---

## Session 3 — 11 Nov 2026: Git and GitHub

- Private repository: https://github.com/mikhailshaiful/fyp-agentic-data-remediation
- Commits use the GitHub *noreply* e-mail (personal address not in history).
- `.gitignore` extended: `FYP docs/` (signed forms), `db/backups/`, generated `data/` CSVs,
  Office lock files `~$*`; `.gitkeep` files keep the empty data folders.
- README: clone + dataset download instructions; `.env.example` added; stale "stdin" wording fixed;
  dataset size corrected to ~1.07M rows.
- **Why it matters:** interim report Table 3.1 lists Git/GitHub; history evidences authorship. (study guide §8.4)

---

## Session 4 — 11 Nov 2026: Objective 3 evaluation harness (commit `dc0975e`)

### 4.1 Hidden flaw: GX range rules crash on text and silently pass rows
- `expect_column_values_to_be_between` in GX 0.18 raises `TypeError` if a column holds any text
  (e.g. `"£2.95"`). Inside a suite run the error is swallowed and the rule reports **no failing rows**,
  so corrupted rows would be routed to the warehouse as clean.
- **Fix:** new shared module `quality/validation.py`. Numeric columns are validated twice:
  `<col>__raw` as **text** (format/regex rules) and `<col>` as **numbers** (range rules; text → null,
  which range rules ignore). Any rule that still crashes now raises an error instead of passing rows.
- One module is used by the DAG, the agent loop and the evaluation → identical rules everywhere.
- **Theory:** *fail-safe vs fail-silent validation*, *single source of truth* (study guide §3.4).

### 4.2 GX suite extended — `gx/expectations/retail_quality_suite.json` (3 → 8 rules)
| Rule | Purpose |
|---|---|
| not_null(Customer ID) | (existing) traceability |
| not_null(Quantity__raw), not_null(Price__raw) | presence |
| match_regex(Quantity__raw, `^-?\d+$`) | format: whole number (catches `12 pcs`, `twelve`) |
| match_regex(Price__raw, `^-?\d+(\.\d+)?$`) | format: plain decimal (catches `£2.95`) |
| not_match_regex(Description, mojibake) | encoding errors (`Ã©`, `â€™`, `Â`, `�`) |
| between(Quantity > 0), between(Price ≥ 0) | (existing) range, now on numeric view |

Plus a **batch-level duplicate check** (pandas) — duplicates are a property of the batch, not of one row.
- **Effect on real data:** first 1,000 native rows now split **924 clean / 76 quarantined**
  (was 952 / 48) because **28 real exact duplicates** were found.

### 4.3 Evaluation harness — new `evaluation/` package
| File | Role |
|---|---|
| `config.py` | seed 42, 2,000-row sample, 10% fault rate, 1/3 novel share |
| `stage0_ground_truth.py` | 7 documented cleaning rules R1–R7 → clean population → seeded sample |
| `inject_faults.py` | 5 fault categories, one fault per row, full manifest with true values |
| `baseline_rules.py` | static rule-based remediation using the same transformation library |
| `scoring.py` | detection, auto-resolution, accuracy, end-to-end, silent corruption, latency |
| `run_baseline.py` | runs all steps end to end |

Stage 0 result: 1,067,371 raw → **776,577 clean (72.8%)** (`results/stage0_report.csv`).
Baseline result (`results/baseline_summary.csv`): detection 100%, 0 false positives,
auto-resolution 92.0%, repair accuracy 71.2%, end-to-end 65.5%, **53 silent corruptions**,
anticipated 100% correct, novel 0% correct, ~0.5 ms/record.
- **Verified:** a second run produced identical per-record results (reproducibility).

### 4.4 Agent loop: safe duplicate handling — `sandbox/executor.py`, `agent/remediation_loop.py`, `agent/diagnoser.py`
- `deduplicate` now returns `"dropped"`. A drop is **accepted only if the record was flagged as a
  duplicate**; otherwise it is rejected and fed back. Prevents the agent "resolving" a hard record by deleting it.
- Agent prompt explains the `_record` key (whole-record duplicate).
- Removed the `mock_validate` fallback: if GX cannot run, the error surfaces instead of fixes being
  judged by different rules.

### 4.5 DAG load replays the whole batch — `dags/ingest_validate_route.py`
- Before: only keys that were *clean in this run* were replaced, so 28 rows quarantined under the new
  rules lingered from earlier runs. After: all batch keys are deleted first, then clean rows inserted.
- **Verified:** DAG in Airflow → 924 rows, 924 distinct keys.

---

## Session 5 — 11 Nov 2026: agent evaluation harness

### 5.1 Live viewing switched to VS Code
- The installed Antigravity (v2.31) is an AI-agent hub with no editor or Source Control panel of its
  own; opening a file from it hands the file to VS Code. VS Code (whole `FYP` folder open) is now the
  live viewer: every new or edited file is opened there as it is written, and uncommitted changes
  appear in its **Source Control** panel. Header of this log corrected.

### 5.2 New `evaluation/run_agent.py` (written in four visible stages)
| Part | What it does |
|---|---|
| Inputs + gate | loads the *same* ground truth, injected batch and manifest; same validation gate (1,840 clean / 200 quarantined) |
| Agents | `OpenAIAgent` = production prompt/model from `agent/diagnoser.py`; `MockAgent` = scripted stand-in, harness test only |
| Executors | `SandboxExecutor` = production `run_in_sandbox` (default); `LocalExecutor` = in-process, debugging only |
| Retry loop | agent → sandbox → re-validate against the batch's clean rows → feed error back, max 3 attempts; same drop-safety rule as production |
| Main | progress saved per record (`data/eval/<method>_progress.jsonl`) and resumed; attempts log + run info; scoring via `evaluation/scoring.py` |
- **Fail-stop:** no credits / no network / no Docker ⇒ run stops, nothing scored (an outage is not an agent failure).
- Evaluation runs log to `results/`, **not** to the live `audit_log`, so the dashboard is not polluted.
- **Theory:** controlled experiment, test doubles, differential testing, fail-stop, checkpointing (study guide §6.8).

### 5.3 Verification
- `--agent mock --limit 5` → 5/5 resolved through the real Docker sandbox (~0.4 s each).
- `--agent mock` full run (200 records, 232 decisions): **identical totals to the baseline**
  (auto-resolution 92.0%, accuracy 71.2%, end-to-end 65.5%, 53 silent corruptions, 0 false positives),
  as expected because the script mirrors the baseline rules → the two harnesses measure identically.
  Mean latency 523 ms/record (sandbox start + re-validation; baseline in-process 0.5 ms).
  Mock outputs are git-ignored (`results/agent_mock_*`) so they cannot be mistaken for agent results.
- Real agent `--limit 1` → `STOPPED: OpenAI credits exhausted (429 insufficient_quota)`, 0 records saved,
  no scores written. **The real run is still blocked on credits.**
- README: evaluation table + run commands updated.

---

## Session 6 — 11 Nov 2026: latency breakdown and comparison script (pre-credit work)

### 6.1 Per-stage timing — `evaluation/run_agent.py`
- Each attempt now records `llm_s`, `sandbox_s`, `validation_s`; each record sums them. Shown live
  in the progress line and saved in `results/agent_attempts.csv`.
- Progress lines now print immediately (`flush=True`) instead of in bursts.
- **Why:** answers "why is the agent slower?" by separating the cost of safety (sandbox) from
  the cost of reasoning (LLM). Must exist *before* the real run, or the split is lost.
- **Verified (mock run, 200 records):** totals unchanged (92.0 / 71.2 / 65.5 / 53); mean per record
  ≈ 0.58 s = sandbox 0.46 s + re-validation 0.12 s + LLM ≈ 0 (mock makes no API calls).

### 6.2 New `evaluation/compare.py` — dissertation tables and figures
| Output (`results/comparison/`) | Content |
|---|---|
| `table_overall` | Table 4.1 metrics, baseline vs agent, difference in pp / counts / ×latency |
| `table_by_category`, `table_by_variant` | correct and silent corruptions per category; anticipated / novel / unrecoverable |
| `table_latency` | mean seconds per record by stage |
| `significance.json` | McNemar exact test on the 200 paired faults (b, c, p) |
| `fig_accuracy_by_category`, `fig_accuracy_by_variant`, `fig_outcomes`, `fig_latency` | PNG, 200 dpi, Times font, 150 mm wide |
| `comparison.md` | everything above in one paste-ready Markdown file |
- Refuses to compare runs scored on different faults.
- Colours checked with a colour-vision-deficiency validator (baseline blue / agent orange pass all
  checks); outcome colours use status green/red/amber **plus** hatching and number labels.
- Figure fixes after visual inspection: legible count chips on hatched bars, two-line category
  labels, legend spacing.
- **Verified on the mock run:** every table identical between methods, McNemar b = 0, c = 0, p = 1
  (correct: no difference). Mock comparison output is git-ignored (`results/comparison_agent_mock/`).
- `matplotlib` (3.11.2) added to the venv and `requirements.txt`.
- **Theory:** paired design, McNemar's test, effect size vs p-value (study guide §6.9; viva Q14–15).

### After the OpenAI top-up, the whole agent evaluation is two commands
```bash
venv/bin/python -m evaluation.run_agent
venv/bin/python -m evaluation.compare
```

---

## Session 7 — 11 Nov 2026: dissertation draft (chapters that do not depend on agent results)

**Where:** `FYP docs/dissertation/Dissertation_22006311.docx`. The build scripts are in
`FYP docs/dissertation/build/` and the figures in `FYP docs/dissertation/figures/`. This folder is
git-ignored because it holds your name, ID and signature fields. **It exists only on this Mac, so back it up.**

### 7.1 How the .docx is produced
- The document is generated by Node.js scripts using the `docx` library: `lib.js` (all formatting
  rules), `front.js`, `ch1.js` … `ch5.js`, `appendices.js`, `refs.js`, `build.js`. `render.sh` rebuilds it and asks
  Word to fill in the Table of Contents and lists and to export a PDF.
- **Why scripts, not typing in Word:** every guideline rule is encoded once in `lib.js`. Citations are
  numbered automatically in order of first mention (IEEE). Re-numbering is automatic after edits.
- **You can still edit the .docx directly in Word.** Once you start editing in Word, edit only there
  (re-running the build would overwrite your Word edits).

### 7.2 Guideline rules applied (FYP Guidelines §6.3–6.5, Appendices 4-1 to 9-1)
| Rule | Applied as |
|---|---|
| Order of parts (§6.3) | Title, Certification of Approval + Originality, Abstract, Acknowledgements, TOC, List of Figures, List of Tables, Abbreviations and Nomenclatures, Ch 1–5, References, Appendices |
| Page | A4; margins top/bottom/right 25 mm, left 40 mm |
| Text | Times New Roman 12, 1.5 line spacing, 18 pt between paragraphs, no first-line indent, passive voice |
| Headings | "CHAPTER n / TITLE" 14 pt bold capitals, double spaced, 50 mm from top; 1.1 and 1.1.1 bold title case 12 pt; max 3 levels |
| Tables / figures | "TABLE 3.1." caption centred above / "FIGURE 3.1." centred below; single spaced; tables 11 pt |
| Page numbers | bottom centre; none on title page; i, ii … front matter; 1, 2 … from Chapter 1 to the appendices |
| Equations | centred, numbered (3.1)–(3.7) at the right margin |
| Code | 8 pt Courier, single spaced (Appendices C, D) |
| References | IEEE, numbered by first citation; every listed reference is cited (52/52) |

Defaults you approved for the unclear points: IEEE; chapter-based caption numbering in the sample's style;
"3 spacing" = one 1.5 blank line (18 pt); semester **SEPTEMBER 2026 (highlighted, to confirm)**; 50-page budget
from Chapter 1 to References; 52 references in total (about 40 peer-reviewed), each verified online; interim deviations disclosed in Table 3.6;
appendices without the signed FYP1 forms; acknowledgements reused from the interim report.

### 7.3 Content written
| Part | Status |
|---|---|
| Front matter | Done (abstract drafted with yellow placeholders for agent numbers) |
| Ch 1 Introduction | Done: background, problem statement + 3 research questions, objectives (verbatim from interim), scope + limitations, relevancy and feasibility |
| Ch 2 Literature Review | Done: 9 sections, Table 2.1 comparison, 4 research gaps, how the project addresses them |
| Ch 3 Methodology / Project Work | Done: architecture (Fig 3.1, Table 3.1), Stage 0 (Table 3.2), validation (Table 3.3), fault injection (Table 3.4), agent, library (Table 3.5), sandbox, loop (Fig 3.2), **changes from interim incl. LangGraph (Table 3.6)**, baseline (Table 3.7), evaluation design (Fig 3.3), metrics eq. 3.1–3.6, McNemar eq. 3.7, harness verification, threats to validity |
| Ch 4 Results and Discussion | Partly: setup; native-batch validation (Table 4.1, new numbers below); detection of injected faults; baseline results (Table 4.2 with agent column pending, Fig 4.1, Table 4.3) and discussion. §4.4–4.5 are placeholders |
| Ch 5 Conclusion | Objective (i) conclusion written; (ii)–(iii) partly; 6 recommendations drafted |
| Appendices | A Gantt (from interim), B dataset attributes, C library code, D agent schema and prompt, E fault-manifest sample |

All placeholders are **yellow-highlighted [PENDING …]** and say what goes there.

### 7.4 New numbers computed this session (for Chapter 4)
- Native batch (first 1,000 real rows): 76 quarantined = 46 Quantity ≤ 0, 28 exact duplicates, 6 missing Customer ID
  (42 quantity only, 28 duplicate only, 4 quantity + customer, 2 customer only); 924 clean.
- Injected batch: each category caught by exactly one rule, 40 times each; range rules 0 (format rules fire first).

### 7.5 Sources checked online (corrections to the interim report)
- **Dataset:** the interim report cited UCI id **352**, which is the *older* "Online Retail" (541,909 rows). The
  dataset used is **Online Retail II**, id 502, DOI 10.24432/C5CG6D (1,067,371 rows). Fixed.
- **The AI Committee** (Vallabhaneni et al.) is now published at **EACL 2026** (System Demonstrations); cited as such.
- **Interim §2.5 duplicated §2.4's text** (copy-paste error). Rewritten as §2.5 in the new structure.
- Other venue and page details verified: BART (PVLDB 9(2) 36–47), Narayan et al. (PVLDB 16(4) 738–746),
  Jellyfish (EMNLP 2024, 8754–8782), Baran (PVLDB 13(11) 1948–1961), Ehrlinger and Wöß (Front. Big Data 5, 850611),
  Greshake et al. (AISec 2023, 79–90), ToolEmu (ICLR 2024), Huang et al. (ICLR 2024), Wang et al. survey
  (Front. Comput. Sci. 18(6) 186345), Chen et al. (JDMCSM 19(3) 197–208), Table-GPT (SIGMOD 2024, DOI 10.1145/3654979).
- **Check these yourself:** CleanAgent is cited as arXiv (its VLDB 2025 venue could not be confirmed), and the
  Xi et al. survey is cited in *Science China Information Sciences* 68(2) (the journal version was reported by a secondary source).

### 7.6 Figures (`FYP docs/dissertation/build/make_figures.py`)
Fig 3.1 architecture, Fig 3.2 remediation loop, Fig 3.3 evaluation design (diagrams drawn with matplotlib),
and Fig 4.1 baseline outcome per category (from `results/baseline_per_record.csv`; colour-blind-safe
status colours + hatching + labels). No mock data is used in any figure.

### 7.7 Not yet verified
- **Word rendering/page count.** Word (and Pages) showed a dialog that blocked automation, so the TOC page numbers
  and the exact page count were not yet checked. Estimate: about 46–47 pages from Ch 1 to the References, which leaves
  about 3–4 pages for the agent results under the 50-page limit, so trimming may be needed.

### 7.8 Rendering verified in Word (follow-up to 7.7)
- `render.sh` now runs end to end. Two AppleScript fixes: close any open copy with a tolerant `whose name contains`
  clause, and update the three tables of contents (TOC, List of Figures, List of Tables) by index, twice.
- **Page count measured:** 57 PDF pages in total. Front matter i–x; Chapters 1–5 on pages 1–35; References on
  pages 36–41; Appendices on 42–46. **41 of the 50 allowed pages are used**, leaving about 9 pages for the agent
  results (the earlier estimate of 46–47 was too pessimistic).
- **Measured against the guideline:** left margin 40.0 mm, right margin 25 mm, page numbers bottom centre, roman
  numerals in the front matter and arabic from Chapter 1.
- **Fixes made after checking the rendered pages:**
  1. Chapters 2–5 started 25 mm from the top instead of 50 mm, because Word drops "space before" after a page
     break. Each chapter now begins with an exact-height 25 mm spacer paragraph, and all five chapters measure
     50.1 mm (`lib.js` `chapter()`).
  2. Equations 3.2 and 3.4 showed "Auto − resolution", because Word's equation editor read the hyphens as minus
     signs. They are now non-breaking hyphens.
  3. Reference [5] (Sambasivan et al.) had doubled quotation marks. The inner quote is now in single quotes.

## Session 8 — 12 Nov 2026: hand-over of the dissertation to manual editing
- From 12 Nov 2026, **the student edits `Dissertation_22006311.docx` in Word** (with Track Changes on), for example
  to add signatures. That file is now the master copy and is never regenerated.
- `build.js` now writes to `render/Dissertation_22006311_generated.docx` instead of the master. An accidental
  rebuild therefore cannot overwrite the student's edits, and the generated file stays as Claude's original draft
  for comparison.
- `render.sh` no longer rebuilds anything. It copies the master to a temporary file, has Word update the
  TOC/List of Figures/List of Tables in the copy, exports the PDF and deletes the copy. The master is never
  opened, saved or closed by the script. It exports the last *saved* version. Not yet test-run, to avoid
  interrupting the student's Word session.
- Future changes (agent results in Ch 4.4–4.5, the abstract and Ch 5) are typed into the master copy directly,
  replacing the yellow [PENDING] markers, and only while Word does not have the file open with unsaved changes.

### 8.1 Review of the student's first manual edits (saved 12 Nov 2026, 00:38)
Read from the saved .docx: tracked changes (all by the student), plus a comparison against Claude's generated draft.
- **Certification of Originality:** hand-drawn (ink) signature added above the student's name (tracked).
- **Chapter 1, 1.1, paragraph 1:** "organisations" → "organizations"; "do not stay local: they propagate" → two
  sentences ("…stay local. They propagate…").
- **Chapter 1, 1.1, paragraph 2:** "machine-learning platforms" → "machine learning platforms"; "detect-and-halt
  model: a violation is reported" → "detect-and-halt model where if a violation is reported"; "[11]; correction is
  not among them, and is left" → "[11] where correction is not among them and is left".
- **Untracked:** "[12]–[14]" → "[12] – [14]" (paragraph 3); one empty paragraph at the end of the document;
  TOC/LoF/LoT page numbers filled in by Word (expected).
- Points raised with the student (not changed by Claude): mixed US/UK spelling, hyphenation of
  "machine-learning", sentence structure of the two "where" edits, and the spaced citation range.
- Layout unaffected: still 57 pages and Chapters 1–5 on the same pages.
- `render.sh` no longer updates the TOC: that step crashed Word on the edited copy (ink + tracked changes). It now
  only exports a PDF of a temporary copy. The student's open document was never touched.

### 8.2 Colons replaced with conjunctions (student request, 12 Nov 2026, 11:01)
The student found that colons used to complete sentences made the text read as machine-written, and asked for
them to be replaced with conjunctions or suitable words, keeping the guideline format and rubric.
- **How:** 68 rewrites applied directly to the master copy as **tracked changes by author "Claude"**, so each
  one can be accepted or rejected in Word. The student's own tracked changes and ink signature were not
  touched; the ink files, images, styles and settings are byte-identical to before.
- **Backup:** `FYP docs/dissertation/render/Dissertation_22006311_backup_before_colon_edits.docx` (the 00:38
  save).
- **Patterns used:** "X: list" → "X, which are / namely / consisting of …"; "X: reason" → "X, since / because /
  so …"; "X: example" → "X. For example, …"; "… as follows:" → "… are listed below." The italic threat labels in
  §3.8.4 now read "*Internal* validity is threatened because …". Heading 2.6 is now "Safety of Agent Actions
  through Constrained Tools and Sandboxing", with the TOC entry changed to match. Passive voice is kept
  throughout (guideline §6.4).
- **Covered:** the abstract, Chapters 1–5, the nomenclature, Appendix D, and table cells in Tables 2.1, 3.1 and 3.2.
- **Colons kept on purpose:** the IEEE reference list (required by the style), record keys (`gt:0910:…`), times,
  the JSON error example, `python:3.11-slim`, `qty:{q}`, the [PENDING: …] notes (to be replaced), and the RQ1–RQ3
  labels. Colons inside the diagram images (Figures 3.1 and 3.2) were not changed.
- **Page count:** with deletions still showing as markup, the References end on page 42. After the changes are
  accepted they will end on page 42 or earlier (previously 41 of the 50 allowed pages).
- **Word automation:** Word stopped responding while exporting temporary copies, leaving windows
  `_render_copy.docx` and `_accepted_copy.docx` open. These are disposable copies, and the student should close them
  without saving. `render.sh` now uses the name `_pdf_export_copy.docx`.

### 8.3 Design fix before the first real agent run: explicit "escalate" action (commit `76604f6`)
**Problem found while answering the student's question "does GPT-4o-mini need training?":**
- The agent's output schema *forced* it to pick one of the 5 library functions. It had no way to say "I cannot
  fix this safely"; a record was escalated only after 3 failed attempts.
- The prompt's own example for null-impute was `{'impute_value': 'Unknown'}`, which suggests a placeholder.
- The only Customer ID rule is "not null", so any invented value passes re-validation.
- Expected effect: the agent would fabricate a placeholder on all 40 unrecoverable faults, like the baseline,
  while the dissertation asks whether the agent "escalates, rather than fabricates". The agent could not
  actually make that choice.

**Fix (student chose option A, 12 Nov 2026):**
- `agent/diagnoser.py`: new `escalate` action (changes nothing, no parameters). The "Unknown" example is removed
  and the prompt adds a rule: never invent or insert a placeholder for a missing identifier; escalate instead.
- `evaluation/run_agent.py`: `escalate` ends the record at once as unresolved, without running the sandbox, and is
  flagged `agent_escalated`. `run_info.json` counts agent escalations.
- `agent/remediation_loop.py` (live loop): `escalate` is written to `audit_log` and stops the retries.
- **Not changed:** the validation suite and the baseline, so all baseline numbers stand.

**Why this is legitimate:** no real agent result existed when the change was made (the OpenAI run had never
completed), so the change could not be tuned to the test results. It is disclosed in the dissertation as the
fifth change from the interim design (Table 3.6).

**Tests (no credits used):**
- A stand-in agent that escalates: one model call, the sandbox is never called, the outcome is unresolved and
  flagged. A normal repair still resolves.
- The full mock run through the real sandbox still reproduces the baseline exactly (184 resolved, 131 correct,
  53 silent, 0 false positives).

**Dissertation (tracked changes by "Claude", prepared and applied once Word is closed):**
- Text: abstract, §1.3.2, §3.6.1, §3.6.2, §3.6.4 (two paragraphs) and §5.1 Objective (ii).
- §3.6.6: "Four changes" becomes "Five changes", and Table 3.6 gets a new row.
- Appendix D: the code listing is re-synced with the new prompt.
- Figure 3.2: regenerated with a dashed "escalate" path from the agent's decision to UNRESOLVED
  (`make_figures.py`). The image replacement cannot be tracked by Word.
- **Applied 12 Nov 2026** after the student saved and closed Word; the file was unchanged since the colon edits.
  Backup: `render/Dissertation_22006311_backup_before_escalate_edits.docx`. Of the embedded images, only Figure 3.2
  (`image4.png`) changed. The ink signature and the other images are byte-identical. The PDF check shows the
  Table 3.6 row, the new Figure 3.2 and Appendix D as intended. The References still end by page 42 (with markup).

## Session 9 — 12 Nov 2026: dashboard redesign (student's request: professional, sleek, no clutter)
**Files:** `dashboard/app.py` (rewritten), new `dashboard/metrics.py` (data loading and per-record metrics), new
`dashboard/demo_data.py` (preview data), `.streamlit/config.toml` (new theme). The dashboard only reads data;
evaluation code and results are untouched.

**What it shows (top to bottom):**
1. A header with a live/demo status and the last refresh time, plus a refresh button.
2. Four indicator cards: warehouse records, quarantined records (with the number awaiting remediation),
   auto-resolution rate (per distinct record, with the first-attempt count), and records escalated to an engineer
   (split into declined by the agent and unresolved after 3 attempts).
3. Remediation outcomes: one segmented bar for every quarantined record (resolved, escalated by the agent,
   unresolved after retries, awaiting). Status colours always come with an icon, a label and a count.
4. Two charts: faults by column, and repairs applied by each library function (only fixes that passed
   re-validation). A single blue colour is used, with value labels and hover tooltips.
5. An audit trail tab: filter by outcome, search, and select a row to open a record inspector showing the
   original error, the quarantined values (faulty field in red), the values after remediation (or why the record
   was not loaded) and each agent attempt with its parameters and reasoning.
6. A warehouse tab: the latest 500 rows of clean_data, with a filter for rows repaired automatically.

**Removed clutter:** the old "Total AI interventions" count (per attempt, which is misleading next to
per-record metrics), the colour-coded raw log, and the emojis.

**Design rules followed:** light neutral theme, one accent colour, a fixed status palette never used alone,
thin bars, recessive grid, no dual axes, empty states, and a single-column layout on phones.

**Demo mode (`?demo=1` or `DASHBOARD_DEMO=1`):** because `audit_log` is empty until the real run, demo mode builds
*scripted* attempts from the real quarantine file (duplicates removed, missing Customer ID escalated, negative
quantities escalated, a few running out of retries, 8 left awaiting). A permanent banner says it is not an
experimental result. Nothing is written to the database. It must never be used for the dissertation figure
(§4.4.6 needs the real run).

**Audit log extended (non-destructive):** `audit_log` gains two nullable columns, `target_column` and `reasoning`.
They were added to `db/init.sql`, added to the existing table with `ADD COLUMN IF NOT EXISTS`, and written by
`agent/remediation_loop.py` on every attempt, so the inspector can show *why* the agent acted. No rows were
changed. An escalation now logs the original fault trace (the reasoning has its own column).

**Dissertation:** §3.6.5 updated as tracked changes by "Claude" to describe the new audit fields and dashboard.
Backup: `render/Dissertation_22006311_backup_before_dashboard_text.docx`.

**Checked in the browser pane:** demo and live modes, at laptop (1366 px) and phone (375 px) widths, the audit
filter, the record inspector (escalated and unresolved records) and the warehouse tab. No errors in the
dashboard log.

**To run:** `venv/bin/streamlit run dashboard/app.py`. Restart any already-running instance, because the theme
file is read only at start-up.

## Session 10 — 12 Nov 2026: first real API calls (credits added)

### 10.1 3-record smoke test exposed three problems (fixed before any scored run)
1. **Schema rejected by OpenAI (HTTP 400).** `parameters: dict` is a free-form object, which OpenAI's strict Structured Outputs refuses. All 3 records failed without the model ever deciding anything. *Fix:* `agent/diagnoser.py` now has a typed `FunctionParameters` model (pattern, replacement, target_type, impute_value, subset_columns; unused = null). `to_decision()` converts it back to a plain dict holding only the keys the chosen function accepts, so the sandbox, loops and audit log are unchanged.
2. **Harness flaw:** an HTTP 400 (our bug) was being counted as a failed *agent* attempt. *Fix:* `evaluation/run_agent.py` now treats `openai.BadRequestError` as `StopRun` (infrastructure, never scored).
3. **Malformed values and placeholder fabrication.** Even with `strict=True` (now set explicitly; LangChain sent `strict: None`), the model filled a missing Customer ID with `"Unknown},"`. The old prompt itself named "'Unknown'," as an example of what not to do, which primed exactly that output. *Fix:* the escalate rule was rewritten as a positive decision procedure with no example placeholders. Tested on **synthetic rows only** (not the evaluation set), 2 repeats: missing Customer ID → escalate 4/4.
- The 3 invalid smoke-test entries were discarded with `--fresh`; they are not results. Mock regression still gives 184 / 131 / 53 / 0 FP.
- **Disclosure:** the 3 smoke-test records were drawn from the 200 evaluation faults, so the escalate-wording change was made after seeing one evaluation record. Report this in Table 3.6.

### 10.2 Retry feedback made informative (user decision: "Yes, fix retries first")
- **Problem:** a failed attempt only told the agent "Validation failed after applying fix: <same error>". At temperature 0 that gave the same answer again, so record `gt:0910:35300` ('48 units') tried `strip-and-cast` three times. The retries did nothing.
- **Fix:** new `agent/retry_feedback.py`, used by BOTH `agent/remediation_loop.py` and `evaluation/run_agent.py`. The next attempt is told: the fix it tried (function + parameters + column), what the value became (or that it was unchanged), why it still fails, **every** fix already tried for this record, the original errors, and "do not repeat a fix that already failed… or escalate".
- **Two more smoke-test findings, fixed:**
  - *Nested schema corrupts short strings.* With `parameters` as a nested object the model wrote replacement values such as `'é},'`. On 8 synthetic encoding rows: nested 3/8 corrupted, flat 0/8. The parameter fields are now flat (top level) in `TransformationFunction`; `to_decision()` still hands a plain dict to the sandbox.
  - *Regex dialect unstated.* The model wrote `$1` (JavaScript) for a captured group; the library uses Python `re.sub` (`\1`). The tool description now says so.
- **Result of the 3-record smoke test after the fixes:** missing Customer ID → escalated (attempt 1); encoding error → resolved (attempt 1); '48 units' → strip-and-cast fails, feedback, regex-replace `\1` → resolved (attempt 2). Mock regression unchanged (184 / 131 / 53 / 0 FP).
- **Disclosure for Table 3.6:** all fixes in 10.1–10.2 were made after a 3-record smoke test drawn from the evaluation set; the comparison tests for the schema and the escalate wording used synthetic rows only.

### 10.3 Full agent run (200 injected faults, GPT-4o-mini, sandbox, max 3 attempts) — finished 15:52
- 282 LLM calls, 0 infrastructure stops, 51 agent escalations. Mock agent NOT used; these are the real results (`results/agent_*`, `results/comparison/`).
- Agent vs baseline: correct 116 vs 131; silent corruptions 29 vs 53; auto-resolution 72.5% vs 92.0%; repair accuracy 80.0% vs 71.2%; end-to-end 58.0% vs 65.5%; FP 0 vs 0; latency 3.24 s vs 0.53 ms per record. McNemar exact p = 0.0026 (baseline-only correct 19, agent-only correct 4).
- Missing Customer ID (unrecoverable, 40): agent escalated 40/40 (0 silent); baseline filled all 40 with a placeholder (40 silent).
- Novel variants (29): agent 4 correct / 13 silent; baseline 0 / 13. Word numbers ('two', 'sixteen'): 11 escalated, 1 null-impute.
- Encoding (40): 21 correct, 16 silent, 3 unresolved. Silent errors come from two failure modes:
  (a) backreference escaping — the model writes `\1` so it arrives as a control character or newline (`\u0001`, `\n1`), wiping parts of the description (8 records);
  (b) "repairing" mojibake into an accented letter (`Ã©` → `É`) instead of deleting it (6 records);
  (c) a pattern that repeated part of the description (2 records). *(Counts corrected from the first estimate after checking all 16 records.)*
- Currency novel ('£4-95', '295p'): 13/13 silent for both methods (both strip to 495 / 295).
- Results committed as-is. No change has been made to the agent after seeing them.

### 10.4 Decision: the run is reported as is (user: "Report run as is")
- No change to the agent after the scored run. The escaping problem goes into Ch5 future work ("Safer parameter interface"), not into a rerun.

### 10.5 Live run on the 76 native quarantined records (for the §4.4.6 dashboard figure)
- `venv/bin/python -m agent.remediation_loop`, about 3 minutes, no exceptions. audit_log 0 → 160 rows; clean_data stays 924 (duplicates are dropped, not loaded).
- 28 duplicates removed (attempt 1); 6 missing-Customer-ID records escalated (exactly the 6 Customer ID faults, 4 of which also have negative quantities); 42 returns/cancellations (negative Quantity, invoice prefix "C") unresolved after 3 attempts.
- **Finding:** for the 42 returns the agent's reasoning says the value "cannot be recovered", yet it alternates null-impute {"impute_value": "1"} and type-coerce instead of escalating. null-impute only fills empty values, so nothing changed and re-validation rejected all attempts; no invented quantity reached the warehouse. Safety came from the constrained library + re-validation, not from the model's judgement. Reported in §4.4.6, not fixed.

### 10.6 Dashboard: audit times were shown in UTC
- Postgres runs in UTC (`CURRENT_TIMESTAMP`), so the audit trail showed 11:30 while the header said 19:34. `dashboard/metrics.py` `load_live()` now converts `audit_log.created_at` from UTC to the machine's local time. `clean_data.resolved_at` was already local (`pd.Timestamp.now()`), so it is unchanged.

### 10.7 Dissertation results written into the master copy (tracked changes, author "Claude")
- Backup first: `render/Dissertation_22006311_backup_before_results.docx` (master unchanged since 11:48; the `~$` lock file was stale from 11 Nov 22:43 and no process had the file open).
- **Filled:** abstract results + conclusion (now 299 words, limit 300; two sentences shortened to fit), §4.1 run details (12 Nov, 282 calls, 1.41 per record, cost < US$0.10), Table 4.2 agent + difference columns (12 cells), §4.4 intro, §4.4.1–4.4.6, §4.5 Discussion (hypothesis, latency, CleanAgent/AI Committee, Huang et al. on retries, threats), §5.1 objectives (ii) and (iii) ("Objective (iii) was achieved"), §5.2 two new items (Safer parameter interface; Policy routing for native faults), placeholder removed.
- **New figures:** Figure 4.2 (correct repairs per category, from `results/comparison/fig_accuracy_by_category.png`), Figure 4.3 (latency by stage, `fig_latency.png`), Figure 4.4 (live dashboard screenshot, 800 px, live mode not demo; copy in `figures/fig4_4_dashboard_live.png`).
- **Method chapter kept in sync:** §3.6.2 (strict mode, nullable parameter fields; prompt decides "recoverable or escalate", Python regex syntax), §3.6.4 (new retry feedback), Table 3.6 sixth row (pre-run smoke-test corrections, with disclosure), "Five changes" → "Six changes", Appendix D re-synced with `agent/diagnoser.py` (43 → 88 lines).
- Earlier insertions of mine were amended with nested tracked deletions, not rewritten, so their history stays visible. Validator: all checks passed, every change tracked.
- PDF export: Ch1–References now end on printed page **49 of 50**. Tight; Figure 4.4 can be reduced if the user adds anything.
- **For the user to check:** exact API cost on platform.openai.com → Usage (text says "less than US$0.10"); whether to replace Figure 4.4 with a sharper retina screenshot; update the TOC / List of Figures in Word (right-click → Update Field).

## Session 11 — 12 Nov 2026: technical paper (FYP2, due 14 Nov)

### 11.1 Rules taken from `FYP Guidelines.pdf` (read again before writing)
- §5.9 sections: Abstract, Keywords, Introduction, Literature Review, Methodology, Results, Discussion, Conclusions, References, Acknowledgment.
- §6.2: abstract < 300 words; 6 keywords; Times New Roman 11; 1.5 spacing; margins 1 in all round; one column; equations in Word/MathType format; figures and tables labelled and embedded; figures also attached separately as JPEG; IEEE references, every reference cited and vice versa.
- §6.4(c): technical paper **maximum 6 pages**. Appendix 10-1 (sample): title < 15 words; writer, affiliation, corresponding e-mail; abstract single spaced, no citations; keywords must not repeat title words; justified, flush left, one blank line between paragraphs; max 3 heading levels; table title above (11 pt, single spaced), figure title below (10 pt); figures JPEG 300 dpi; Acknowledgment before References.
- Form 15 (score sheet): Abstract ×1, Background/problem/objectives/scope/relevancy/feasibility ×1, Literature review ×1, References ×1, Methodology ×1, **Results and discussion ×2**, Conclusions ×1, Format ×1, English ×1.

### 11.2 What was built (all in the git-ignored `FYP docs/technical_paper/`, because it holds the student's name and ID)
- `TechnicalPaper_22006311.docx` (+ PDF exported through Word): **6 pages** including references; title 13 words; abstract 222 words; keywords "Large language models; Error repair; Silent corruption; Fault injection; Sandboxing; Human-in-the-loop" (script checks no word repeats the title); 19 IEEE references, all cited (entries reused from the dissertation's checked `refs.js`).
- `figures/Figure1_architecture.jpg` (dissertation Fig 3.1 drawing) and `figures/Figure2_outcomes_by_category.jpg` (new: correct / silent corruption / escalated per category, baseline vs agent side by side, from `results/*_per_record.csv`), both JPEG 300 dpi, for separate submission.
- `build/paper.js` (all content + format rules), `build/make_paper_figures.py`, `build/render.sh`.
- Every number matches the dissertation and `results/` (116 vs 131 correct, 29 vs 53 silent, 72.5% vs 92.0% resolved, p = 0.0026, 3.24 s vs 0.53 ms, 282 calls). No mock result is reported as an agent result.

### 11.3 Fitting 6 pages
- First draft was 10 pages at the mandatory 1.5 spacing. Cut by condensing every section (rubric items kept), folding the fault-category table into the text, merging Equations (1)–(3) onto one line, and reducing references 29 → 19. The guideline's spacing, font and paragraph gap were **not** changed to save space.
- Word's sandbox refuses AppleScript "save as PDF" into a new folder; the render script exports into Word's container folder and moves the PDF.

### 11.4 Open points for the student (guideline unclear or information missing)
- Corresponding e-mail (yellow placeholder); whether the supervisor is listed as co-author; whether the 6-page limit includes references (assumed yes); the sample's "5,000 words" vs §6.4(c) "6 pages" (followed the stricter 6 pages); reference font/spacing not specified (11 pt single used); Acknowledgment order (§5.9 lists it last, the sample puts it before References — sample followed).

## Session 12 — 12 Nov 2026: pre-submission audit (project, dissertation, technical paper)

### 12.1 Project
- Repo private; no `.env`, `FYP docs/`, dataset or backups tracked; no API key in history; only the noreply identity in commits.
- Live stack: Airflow (healthy, no DAG import errors), PostgreSQL (924 clean rows; 160 audit rows over 76 records), dashboard on :8502 answering, sandbox image present.
- Reproducibility: `evaluation.run_baseline` + `evaluation.compare` re-run; all counts and accuracies identical, only baseline timings moved (0.53 → 0.42 ms). Committed results restored with `git checkout -- results` so the reported numbers stay as reported.
- Sandbox spot check: regex-replace repaired "£10" → 10 and passed re-validation; strip-and-cast left it unchanged and re-validation rejected it; `network_mode="none"` blocked a socket.
- Lint (ruff, real-error rules only): 3 unused imports (`time` in remediation_loop.py; `pandas` and `deduplicate` in sandbox/executor.py). Cosmetic; **left unchanged** so the code stays identical to the evaluated version. `ruff` was installed into the venv for this check.
- README architecture line corrected: "Rule-Based Validation" → "Great Expectations validation (8 rules + batch duplicate check)".

### 12.2 Dissertation (read-only check of the saved master, 19:42)
- Order matches guideline §6.3; margins 25/25/25 mm + 40 mm left; TNR 12, chapter headings 14 pt bold caps centred, sub-headings 12 pt bold; code 8 pt; roman front-matter numbering then arabic; 52 references, all cited, IEEE, numbered in order of first citation.
- **Errors found, for the student to fix in Word (master is user-owned):**
  1. Captions of Figures 4.2, 4.3 and 4.4 were inserted by Claude (Session 10) with the List-of-Figures entry style (`TOC1`) instead of `FigureCaption`: they render left-aligned, and an Update Field of the List of Figures will not pick them up. Fix: apply style FigureCaption to each.
  2. §4.4.5 and §4.5 say 27 currency repairs came after a retry; correct figure is 22 correct (27 resolved, 5 of them wrong). 41-of-48 is right.
- Semester confirmed by the student as **SEPTEMBER 2026**: the title-page placeholder "[SEPTEMBER 2026: confirm semester]" (2 places) becomes plain "SEPTEMBER 2026" without highlight; to be done in Word by the student. Still pending from before: accept all tracked changes; update TOC / List of Figures / List of Tables; supervisor signature.
- **Incident:** exporting a scratch copy of the dissertation to PDF (accept revisions + update TOC via AppleScript) crashed Word at 23:24. The master file on disk was not touched (still 19:42, same size). Word's AutoRecovery file from 21:45 was copied to `FYP docs/dissertation/AutoRecovery_backup_2145/` in case it holds unsaved edits. No further Word automation this session.

### 12.3 Technical paper
- Re-checked against §5.9, §6.2, §6.4(c), App. 10-1 and Form 15: still compliant (6 pages, 13-word title, 222-word abstract, 6 keywords, 19 references cited in order, figures JPEG 300 dpi). All numbers match `results/` and the dissertation.
- Clarity fix applied (student approved): Results now reads "42 returns with negative quantities, 28 duplicates, 2 rows without a customer identifier and 4 returns also lacking one" (sums to 76), and the live-run sentence reads "On the other 42 returns". `build/paper.js` edited, .docx rebuilt (self-checks pass: 13-word title, 222-word abstract, 6 keywords, 19 references). Backups: scratchpad `paper_before_s12.js`, `TechnicalPaper_before_s12.docx`.
- PDF re-exported through Word at 23:32, after the student confirmed Word had no documents open: still **6 pages** (references on page 6); both corrected sentences on page 4 checked visually.
- Still open: corresponding e-mail placeholder; co-author decision.

### 12.4 Track Changes switched off (student request, 23:38)
- Checked first: the master was still the 19:42 save, so none of the Session 12 fixes (semester, Figure 4.2–4.4 caption style, 27 → 22) are in it yet. Word's AutoRecovery folder was emptied when Word closed; the 21:45 copy in `AutoRecovery_backup_2145/` was compared by text and shows no edits missing from the saved file.
- Word had no documents open. Backup: `render/Dissertation_22006311_backup_before_trackchanges_off.docx`. Only change: removed `<w:trackRevisions/>` from `word/settings.xml` (the Track Changes switch). Verified that no other part of the file changed. The 286 insertions and 178 deletions already tracked remain and still have to be accepted (Review → Accept → Accept All Changes).
- Noted for the student, not changed: their own edit in §1.1 reads "a detect-and-halt model where if a violation is reported, …" ("in which, if a violation is reported, …" reads better).

### 12.5 Dissertation fixes applied (student request, 23:41)
- Word had no documents open. Backup: `render/Dissertation_22006311_backup_before_session12_fixes.docx`. All edits are tracked changes, author "Claude" (18 revision marks), so they are accepted with Accept All.
- Title page, both places: "[SEPTEMBER 2026: confirm semester]" (yellow) → "SEPTEMBER 2026" (bold, no highlight), as confirmed by the student.
- §4.4.5: "Twenty-seven … were resolved in this way" → "Twenty-two … were repaired correctly in this way". §4.5: "including 27 currency repairs" → "including 22 currency repairs".
- Figures 4.2, 4.3, 4.4 captions: style TOC1 → FigureCaption (tracked as a formatting change), so they are centred and will appear in the List of Figures after Update Field.
- Only `word/document.xml` changed; Track Changes stays off. Checked by opening a copy in Word (no accept / no field update, which crashed Word earlier) and exporting a PDF: the captions are centred and Word lists "Formatted: FigureCaption".
- A first repack attempt (reusing the old zip entry records) produced a file Python's strict reader rejected; it was discarded before reaching the master. The master was never in a broken state.
- Remaining for the student: Review → Accept All Changes; right-click TOC / List of Figures / List of Tables → Update Field (Entire table); check the page count (body must stay within 50 pages); supervisor signature.

### 12.6 Technical paper: corresponding e-mail filled in (student request, 23:53)
- The yellow placeholder was replaced with the student's UTP e-mail, as given by the student (address kept out of this public-facing log; it is only in the git-ignored paper). `build/paper.js` edited, .docx rebuilt, PDF re-exported through Word (no documents were open): still **6 pages**, no highlighted placeholders left, self-checks pass.

## Session 13 — 13 Nov 2026: technical paper single-author

### 13.1 Supervisor removed as co-author (student request, 10:45)
- `build/paper.js`: author line is now the student alone; the "1" affiliation superscripts were dropped (only one author and one affiliation remain).
- Acknowledgment changed from "The authors thank Universiti Teknologi PETRONAS…" to "The author thanks [the supervisor, by name] for supervising this Final Year Project, and Universiti Teknologi PETRONAS for supporting it."
- .docx rebuilt; self-checks pass (title 13 words, abstract 222 words, 6 keywords, 19 references). The PDF was re-exported at 11:03, after the student closed Word: still **6 pages**; the supervisor's name now appears only in the Acknowledgment (p5).
- Backups of the previous paper.js, .docx and PDF are kept in the session scratchpad.
