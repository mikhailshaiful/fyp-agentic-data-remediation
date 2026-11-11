"""
Baseline vs agent comparison: dissertation tables and figures (Objective 3).

Reads the per-record results both runs wrote (results/<method>_per_record.csv)
and produces, in results/comparison/ (or results/comparison_<method>/ for a
non-default agent method such as the mock):

  Tables (CSV + Markdown, ready to paste into the dissertation)
    table_overall      Table 4.1 metrics, baseline vs agent, with difference
    table_by_category  end-to-end accuracy and silent corruptions per fault category
    table_by_variant   anticipated / novel / unrecoverable (the generalisation question)
    table_latency      where the time goes per record (LLM / sandbox / validation)
    significance       McNemar's exact test on the paired per-fault outcomes

  Figures (PNG, 200 dpi, sized for a 150 mm text width)
    fig_accuracy_by_category, fig_accuracy_by_variant, fig_outcomes, fig_latency

Run:  venv/bin/python -m evaluation.compare                       # baseline vs real agent
      venv/bin/python -m evaluation.compare --agent agent_mock    # test on the mock run
"""
import argparse
import json
import os
from math import comb

import pandas as pd

from evaluation import config as C

LABELS = {'baseline': 'Rule-based baseline', 'agent': 'Agentic (GPT-4o-mini)',
          'agent_mock': 'Mock agent (harness test)'}
CATEGORY_ORDER = ['currency_symbol', 'type_mismatch', 'null_injection',
                  'duplicate_record', 'encoding_error']
VARIANT_ORDER = ['anticipated', 'novel', 'unrecoverable']


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def load(method):
    path = os.path.join(C.RESULTS_DIR, f'{method}_per_record.csv')
    if not os.path.exists(path):
        raise SystemExit(f"Missing {path}. Run the {method} evaluation first.")
    df = pd.read_csv(path, dtype={'record_key': str})
    for col in ('detected', 'resolved', 'correct', 'silent_corruption'):
        df[col] = df[col].astype(str).str.lower().eq('true')
    # one outcome per fault, for the outcome figure
    df['outcome'] = 'escalated'                              # not resolved -> left for a human
    df.loc[df['silent_corruption'], 'outcome'] = 'silent_corruption'
    df.loc[df['correct'], 'outcome'] = 'correct'
    return df


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------
def metrics(g):
    inj, det, res = len(g), int(g['detected'].sum()), int(g['resolved'].sum())
    cor, sil = int(g['correct'].sum()), int(g['silent_corruption'].sum())
    return {'injected': inj, 'detected': det, 'resolved': res, 'correct': cor,
            'silent_corruptions': sil,
            'detection_rate': det / inj if inj else 0,
            'auto_resolution_rate': res / det if det else 0,
            'repair_accuracy': cor / res if res else 0,
            'end_to_end_accuracy': cor / inj if inj else 0,
            'mean_latency_s': g.loc[g['detected'], 'seconds'].mean()}


def table_overall(base, agent, agent_name):
    b, a = metrics(base), metrics(agent)
    rows = []
    for key, label, kind in [
            ('detection_rate', 'Detection rate', 'pct'),
            ('auto_resolution_rate', 'Auto-resolution rate', 'pct'),
            ('repair_accuracy', 'Repair accuracy (of resolved)', 'pct'),
            ('end_to_end_accuracy', 'End-to-end accuracy (of injected)', 'pct'),
            ('correct', 'Correct repairs (count)', 'int'),
            ('silent_corruptions', 'Silent corruptions (count)', 'int'),
            ('mean_latency_s', 'Mean latency per record', 'sec')]:
        if kind == 'pct':
            fmt = lambda v: f"{v:.1%}"
            diff = f"{(a[key] - b[key]) * 100:+.1f} pp"
        elif kind == 'int':
            fmt = lambda v: f"{v:d}"
            diff = f"{a[key] - b[key]:+d}"
        else:
            fmt = fmt_seconds
            diff = f"x{a[key] / b[key]:,.0f}" if b[key] else '-'
        rows.append({'Metric': label, LABELS['baseline']: fmt(b[key]),
                     LABELS.get(agent_name, agent_name): fmt(a[key]), 'Difference': diff})
    return pd.DataFrame(rows)


def table_grouped(base, agent, agent_name, column, order):
    rows = []
    for value in order:
        b = metrics(base[base[column] == value])
        a = metrics(agent[agent[column] == value])
        rows.append({column.capitalize(): value.replace('_', ' '), 'Faults': b['injected'],
                     'Baseline correct': f"{b['correct']} ({b['end_to_end_accuracy']:.0%})",
                     'Agent correct': f"{a['correct']} ({a['end_to_end_accuracy']:.0%})",
                     'Baseline silent': b['silent_corruptions'],
                     'Agent silent': a['silent_corruptions']})
    return pd.DataFrame(rows)


def latency_breakdown(base, agent_name):
    """Mean seconds per quarantined record, split by stage (from the attempts log)."""
    path = os.path.join(C.RESULTS_DIR, f'{agent_name}_attempts.csv')
    stages = {'llm_s': 'LLM decision', 'sandbox_s': 'Sandbox execution',
              'validation_s': 'Re-validation'}
    rows = [{'Method': LABELS['baseline'], 'Stage': 'Rules + re-validation',
             'Mean s per record': base.loc[base['detected'], 'seconds'].mean()}]
    if os.path.exists(path):
        att = pd.read_csv(path)
        if set(stages) <= set(att.columns):
            per_record = att.groupby('record_key')[list(stages)].sum()
            for col, label in stages.items():
                rows.append({'Method': LABELS.get(agent_name, agent_name), 'Stage': label,
                             'Mean s per record': per_record[col].mean()})
    return pd.DataFrame(rows)


def mcnemar(base, agent):
    """
    McNemar's exact test on paired outcomes: both methods repaired the SAME
    faults, so we compare them fault by fault. Only discordant pairs matter:
      b = baseline correct, agent wrong;  c = agent correct, baseline wrong.
    H0: both methods are equally likely to be right (b and c ~ Binomial(b+c, 0.5)).
    """
    m = base[['record_key', 'correct']].merge(agent[['record_key', 'correct']],
                                              on='record_key', suffixes=('_base', '_agent'))
    b = int((m['correct_base'] & ~m['correct_agent']).sum())
    c = int((~m['correct_base'] & m['correct_agent']).sum())
    n = b + c
    p = 1.0 if n == 0 else min(1.0, 2 * sum(comb(n, k) for k in range(min(b, c) + 1)) / 2 ** n)
    return {'pairs': len(m), 'both_correct': int((m['correct_base'] & m['correct_agent']).sum()),
            'both_wrong': int((~m['correct_base'] & ~m['correct_agent']).sum()),
            'baseline_only_correct': b, 'agent_only_correct': c, 'p_value_exact': p,
            'significant_at_0.05': p < 0.05}


def fmt_seconds(s):
    if s is None or pd.isna(s):
        return '-'
    return f"{s * 1000:.2f} ms" if s < 1 else f"{s:.2f} s"


def to_markdown(df):
    """Plain Markdown table (no extra dependency)."""
    cols = [str(c) for c in df.columns]
    lines = ['| ' + ' | '.join(cols) + ' |', '|' + '|'.join('---' for _ in cols) + '|']
    for _, r in df.iterrows():
        lines.append('| ' + ' | '.join(str(v) for v in r.values) + ' |')
    return '\n'.join(lines) + '\n'


# ---------------------------------------------------------------------------
# Figures (colour-blind-safe: palette checked with a CVD validator; every
# colour is also named by a legend or a direct label, and status fills carry
# hatching so they still read in black-and-white print)
# ---------------------------------------------------------------------------
BLUE, ORANGE = '#2a78d6', '#eb6834'                 # baseline, agent (fixed per method)
GOOD, CRITICAL, WARNING = '#0ca30c', '#d03b3b', '#fab219'
INK, MUTED, GRID = '#0b0b0b', '#52514e', '#e4e3df'


def _style(plt):
    plt.rcParams.update({
        'font.family': 'serif', 'font.serif': ['Times New Roman', 'Times', 'DejaVu Serif'],
        'font.size': 10, 'axes.edgecolor': MUTED, 'axes.labelcolor': INK,
        'xtick.color': MUTED, 'ytick.color': MUTED, 'axes.spines.top': False,
        'axes.spines.right': False, 'savefig.dpi': 200, 'savefig.bbox': 'tight'})


def fig_grouped(plt, base, agent, agent_name, column, order, title, path):
    import numpy as np
    x = np.arange(len(order))
    w = 0.38
    b = [metrics(base[base[column] == v])['end_to_end_accuracy'] * 100 for v in order]
    a = [metrics(agent[agent[column] == v])['end_to_end_accuracy'] * 100 for v in order]
    fig, ax = plt.subplots(figsize=(6.3, 3.0))
    ax.yaxis.grid(True, color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    for vals, offset, color, label in [(b, -w / 2, BLUE, LABELS['baseline']),
                                       (a, w / 2, ORANGE, LABELS.get(agent_name, agent_name))]:
        bars = ax.bar(x + offset, vals, w * 0.94, color=color, label=label)
        for bar, v in zip(bars, vals):
            ax.text(bar.get_x() + bar.get_width() / 2, v + 1.5, f"{v:.0f}%",
                    ha='center', va='bottom', fontsize=8, color=INK)
    ax.set_xticks(x, [v.replace('_', '\n') for v in order])   # two lines: labels never touch
    ax.set_ylim(0, 112)
    ax.set_yticks(range(0, 101, 25))
    ax.set_ylabel('Correct repairs (% of injected)')
    ax.set_title(title, loc='left', fontsize=10, color=INK)
    ax.legend(frameon=False, loc='upper left', bbox_to_anchor=(0, -0.24), ncol=2)
    fig.savefig(path)
    plt.close(fig)


def fig_outcomes(plt, base, agent, agent_name, path):
    names = [LABELS.get(agent_name, agent_name), LABELS['baseline']]   # baseline on top
    frames = [agent, base]
    parts = [('correct', 'Correct', GOOD, None),
             ('silent_corruption', 'Silent corruption', CRITICAL, '////'),
             ('escalated', 'Escalated to human', WARNING, '....')]
    fig, ax = plt.subplots(figsize=(6.3, 1.9))
    for i, df in enumerate(frames):
        left = 0
        for key, label, color, hatch in parts:
            n = int((df['outcome'] == key).sum())
            ax.barh(i, n, left=left, height=0.6, color=color, hatch=hatch,
                    edgecolor='white', linewidth=1.5, label=label if i == 0 else None)
            if n >= 8:
                # white label chip so the count stays legible on top of hatching
                ax.text(left + n / 2, i, str(n), ha='center', va='center', fontsize=9, color=INK,
                        bbox=dict(boxstyle='round,pad=0.25', facecolor='white', edgecolor='none'))
            left += n
    ax.set_yticks(range(len(names)), names)
    ax.set_xlim(0, len(base))
    ax.set_xlabel(f'Injected faults (n = {len(base)})')
    ax.spines['left'].set_visible(False)
    ax.tick_params(axis='y', length=0)
    ax.legend(frameon=False, loc='upper left', bbox_to_anchor=(0, -0.32), ncol=3)
    fig.savefig(path)
    plt.close(fig)


def fig_latency(plt, lat, agent_name, path):
    agent_rows = lat[lat['Method'] == LABELS.get(agent_name, agent_name)]
    if agent_rows.empty:
        return False
    base_s = lat.loc[lat['Method'] == LABELS['baseline'], 'Mean s per record'].iloc[0]
    greys = ['#52514e', '#8b8a85', '#c3c2b7']
    hatches = [None, '\\\\\\\\', '....']
    fig, ax = plt.subplots(figsize=(6.3, 1.5))
    left = 0
    for (_, r), color, hatch in zip(agent_rows.iterrows(), greys, hatches):
        v = r['Mean s per record']
        ax.barh(0, v, left=left, height=0.55, color=color, hatch=hatch,
                edgecolor='white', linewidth=1.5, label=f"{r['Stage']} ({fmt_seconds(v)})")
        left += v
    ax.set_yticks([0], [LABELS.get(agent_name, agent_name)])
    ax.set_xlabel('Mean seconds per quarantined record')
    ax.set_xlim(0, left * 1.05 if left else 1)
    ax.spines['left'].set_visible(False)
    ax.tick_params(axis='y', length=0)
    ax.set_title(f"Baseline: {fmt_seconds(base_s)} per record (too small to draw at this scale)",
                 loc='left', fontsize=9, color=MUTED)
    ax.legend(frameon=False, loc='upper left', bbox_to_anchor=(0, -0.55), ncol=3, fontsize=8.5)
    fig.savefig(path)
    plt.close(fig)
    return True


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--agent', default='agent', help="agent method name (default 'agent'; 'agent_mock' to test)")
    args = p.parse_args()

    base, agent = load('baseline'), load(args.agent)
    if set(base['record_key']) != set(agent['record_key']):
        raise SystemExit("The two runs were scored on different faults; re-run both on the same batch.")
    out = os.path.join(C.RESULTS_DIR, 'comparison' if args.agent == 'agent' else f'comparison_{args.agent}')
    os.makedirs(out, exist_ok=True)

    tables = {
        'table_overall': ('Overall (interim report Table 4.1 metrics)', table_overall(base, agent, args.agent)),
        'table_by_category': ('By fault category', table_grouped(base, agent, args.agent, 'category', CATEGORY_ORDER)),
        'table_by_variant': ('By variant (generalisation)', table_grouped(base, agent, args.agent, 'variant', VARIANT_ORDER)),
        'table_latency': ('Latency per quarantined record', latency_breakdown(base, args.agent)),
    }
    sig = mcnemar(base, agent)
    with open(os.path.join(out, 'significance.json'), 'w') as f:
        json.dump(sig, f, indent=2)

    md = [f"# Baseline vs {LABELS.get(args.agent, args.agent)}\n",
          f"Seed {C.SEED}, {len(base)} injected faults, same batch, gate, library and scoring.\n"]
    for name, (title, df) in tables.items():
        if name == 'table_latency':
            df = df.assign(**{'Mean s per record': df['Mean s per record'].map(fmt_seconds)})
        df.to_csv(os.path.join(out, f'{name}.csv'), index=False)
        md += [f"\n## {title}\n\n", to_markdown(df)]
        print(f"\n=== {title} ===\n{df.to_string(index=False)}")
    verdict = 'significant' if sig['significant_at_0.05'] else 'not significant'
    sig_line = (f"McNemar exact test on {sig['pairs']} paired faults: baseline-only correct = "
                f"{sig['baseline_only_correct']}, agent-only correct = {sig['agent_only_correct']}, "
                f"p = {sig['p_value_exact']:.4g} ({verdict} at 0.05).")
    md += ["\n## Significance\n\n", sig_line + "\n"]
    print(f"\n=== Significance ===\n{sig_line}")

    import matplotlib
    matplotlib.use('Agg')                       # write files, no window
    import matplotlib.pyplot as plt
    _style(plt)
    fig_grouped(plt, base, agent, args.agent, 'category', CATEGORY_ORDER,
                'End-to-end repair accuracy by fault category',
                os.path.join(out, 'fig_accuracy_by_category.png'))
    fig_grouped(plt, base, agent, args.agent, 'variant', VARIANT_ORDER,
                'End-to-end repair accuracy: anticipated vs novel faults',
                os.path.join(out, 'fig_accuracy_by_variant.png'))
    fig_outcomes(plt, base, agent, args.agent, os.path.join(out, 'fig_outcomes.png'))
    has_lat = fig_latency(plt, tables['table_latency'][1], args.agent, os.path.join(out, 'fig_latency.png'))
    figs = ['fig_accuracy_by_category', 'fig_accuracy_by_variant', 'fig_outcomes'] + (['fig_latency'] if has_lat else [])
    md += ["\n## Figures\n\n"] + [f"![{f}]({f}.png)\n\n" for f in figs]

    with open(os.path.join(out, 'comparison.md'), 'w') as f:
        f.writelines(md)
    print(f"\nSaved to {out}/: comparison.md, {len(tables)} tables (.csv), significance.json, "
          f"{len(figs)} figures (.png)")


if __name__ == '__main__':
    main()
