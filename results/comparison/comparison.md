# Baseline vs Agentic (GPT-4o-mini)
Seed 42, 200 injected faults, same batch, gate, library and scoring.

## Overall (interim report Table 4.1 metrics)

| Metric | Rule-based baseline | Agentic (GPT-4o-mini) | Difference |
|---|---|---|---|
| Detection rate | 100.0% | 100.0% | +0.0 pp |
| Auto-resolution rate | 92.0% | 72.5% | -19.5 pp |
| Repair accuracy (of resolved) | 71.2% | 80.0% | +8.8 pp |
| End-to-end accuracy (of injected) | 65.5% | 58.0% | -7.5 pp |
| Correct repairs (count) | 131 | 116 | -15 |
| Silent corruptions (count) | 53 | 29 | -24 |
| Mean latency per record | 0.53 ms | 3.24 s | x6,161 |

## By fault category

| Category | Faults | Baseline correct | Agent correct | Baseline silent | Agent silent |
|---|---|---|---|---|---|
| currency symbol | 40 | 27 (68%) | 27 (68%) | 13 | 13 |
| type mismatch | 40 | 24 (60%) | 28 (70%) | 0 | 0 |
| null injection | 40 | 0 (0%) | 0 (0%) | 40 | 0 |
| duplicate record | 40 | 40 (100%) | 40 (100%) | 0 | 0 |
| encoding error | 40 | 40 (100%) | 21 (52%) | 0 | 16 |

## By variant (generalisation)

| Variant | Faults | Baseline correct | Agent correct | Baseline silent | Agent silent |
|---|---|---|---|---|---|
| anticipated | 131 | 131 (100%) | 112 (85%) | 0 | 16 |
| novel | 29 | 0 (0%) | 4 (14%) | 13 | 13 |
| unrecoverable | 40 | 0 (0%) | 0 (0%) | 40 | 0 |

## Latency per quarantined record

| Method | Stage | Mean s per record |
|---|---|---|
| Rule-based baseline | Rules + re-validation | 0.53 ms |
| Agentic (GPT-4o-mini) | LLM decision | 2.68 s |
| Agentic (GPT-4o-mini) | Sandbox execution | 461.75 ms |
| Agentic (GPT-4o-mini) | Re-validation | 100.70 ms |

## Significance

McNemar exact test on 200 paired faults: baseline-only correct = 19, agent-only correct = 4, p = 0.002599 (significant at 0.05).

## Figures

![fig_accuracy_by_category](fig_accuracy_by_category.png)

![fig_accuracy_by_variant](fig_accuracy_by_variant.png)

![fig_outcomes](fig_outcomes.png)

![fig_latency](fig_latency.png)

