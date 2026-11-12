"""
Remediation console: what the agentic pipeline did to quarantined records.

Run:   venv/bin/streamlit run dashboard/app.py
Demo:  open with ?demo=1 (or DASHBOARD_DEMO=1) to preview with SCRIPTED sample
       audit rows while the real audit_log is empty. Demo rows are never written
       to the database and are labelled on screen; they are not results.
"""
import html
import json
import os
import sys
from datetime import datetime

import altair as alt
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine

sys.path.insert(0, os.path.dirname(__file__))
import metrics as M                      # noqa: E402
from demo_data import demo_audit         # noqa: E402

st.set_page_config(page_title='Remediation Console', page_icon=':material/verified_user:',
                   layout='wide', initial_sidebar_state='collapsed')

# ---------------------------------------------------------------- design tokens
INK, INK2, MUTED = '#15171a', '#52514e', '#898781'
GRID, BORDER, SURFACE = '#ecebe6', '#e3e2dc', '#ffffff'
ACCENT = '#2a78d6'
STATUS = {M.RESOLVED: '#0ca30c', M.ESCALATED: '#fab219', M.UNRESOLVED: '#d03b3b', M.AWAITING: '#c9c8c1'}
ICON = {M.RESOLVED: '✓', M.ESCALATED: '↗', M.UNRESOLVED: '✕', M.AWAITING: '•'}
FONT = '"Source Sans Pro", "Source Sans 3", system-ui, sans-serif'

st.markdown(f"""<style>
.block-container {{ padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1240px; }}
header[data-testid="stHeader"] {{ background: transparent; }}
div[class*="st-key-panel"] {{ background: {SURFACE}; }}
.app-title {{ font-size: 1.75rem; font-weight: 600; color: {INK}; letter-spacing: -0.01em; margin: 0; }}
.app-sub {{ color: {INK2}; font-size: 0.95rem; margin-top: 2px; }}
.pill {{ display: inline-flex; align-items: center; gap: 7px; padding: 4px 11px; border-radius: 999px;
        font-size: 0.82rem; font-weight: 600; border: 1px solid {BORDER}; background: {SURFACE}; color: {INK2}; }}
.pill .dot {{ width: 8px; height: 8px; border-radius: 50%; }}
.meta {{ color: {MUTED}; font-size: 0.8rem; margin-top: 6px; }}
.banner {{ border: 1px solid #f3d27a; background: #fff8e5; color: #5c4400; border-radius: 10px;
          padding: 10px 14px; font-size: 0.9rem; margin: 4px 0 6px; }}
.kpi {{ background: {SURFACE}; border: 1px solid {BORDER}; border-radius: 12px; padding: 16px 18px 14px; height: 100%; }}
.kpi .label {{ color: {INK2}; font-size: 0.85rem; font-weight: 600; }}
.kpi .value {{ color: {INK}; font-size: 2rem; font-weight: 600; line-height: 1.15; margin-top: 6px; }}
.kpi .cap {{ color: {MUTED}; font-size: 0.82rem; margin-top: 4px; }}
.panel-title {{ color: {INK}; font-weight: 600; font-size: 1.02rem; margin: 0; }}
.panel-sub {{ color: {MUTED}; font-size: 0.83rem; margin: 2px 0 12px; }}
.section {{ color: {MUTED}; font-size: 0.72rem; font-weight: 600; letter-spacing: 0.06em; margin: 0 0 6px; }}
.seg {{ display: flex; gap: 2px; height: 14px; width: 100%; }}
.seg div {{ height: 100%; }}
.seg div:first-child {{ border-radius: 4px 0 0 4px; }}
.seg div:last-child {{ border-radius: 0 4px 4px 0; }}
.seg div:only-child {{ border-radius: 4px; }}
.legend {{ display: flex; flex-wrap: wrap; gap: 8px 24px; margin-top: 14px; }}
.legend .item {{ display: flex; align-items: baseline; gap: 8px; color: {INK2}; font-size: 0.88rem; }}
.legend .sw {{ width: 10px; height: 10px; border-radius: 2px; display: inline-block; transform: translateY(1px); }}
.legend b {{ color: {INK}; font-weight: 600; }}
.legend .pct {{ color: {MUTED}; }}
.badge {{ display: inline-block; padding: 2px 10px; border-radius: 999px; font-size: 0.8rem; font-weight: 600;
         border: 1px solid; }}
.kv {{ width: 100%; border-collapse: collapse; font-size: 0.86rem; border: none !important; margin: 0; }}
.kv tr {{ border: none !important; background: transparent !important; }}
.kv td {{ padding: 5px 2px !important; border: none !important; border-bottom: 1px solid {GRID} !important; vertical-align: top; }}
.kv td:first-child {{ color: {MUTED}; width: 34%; }}
.kv td.bad {{ color: #b42323; font-weight: 600; }}
.kv td.fixed {{ color: #0a7a0a; font-weight: 600; }}
.step {{ border-left: 2px solid {BORDER}; padding: 2px 0 12px 14px; margin-left: 6px; }}
.step .head {{ color: {INK}; font-size: 0.9rem; font-weight: 600; }}
.step .why {{ color: {INK2}; font-size: 0.86rem; margin-top: 3px; }}
.step code {{ font-size: 0.78rem; color: {INK2}; background: #f3f2ee; padding: 1px 5px; border-radius: 4px; }}
.fault {{ background: #fdf0f0; border: 1px solid #f3cccc; color: #7a1d1d; border-radius: 8px; padding: 7px 10px;
          font-size: 0.83rem; margin-bottom: 8px; }}
@media (max-width: 640px) {{ .kpi {{ margin-bottom: 10px; }} .app-title {{ font-size: 1.45rem; }} }}
.empty {{ color: {MUTED}; font-size: 0.9rem; padding: 18px 0; }}
</style>""", unsafe_allow_html=True)


# ---------------------------------------------------------------- data
DEMO = os.environ.get('DASHBOARD_DEMO') == '1' or st.query_params.get('demo') == '1'


@st.cache_resource
def engine():
    return create_engine(M.DB_URL, pool_pre_ping=True)


@st.cache_data(ttl=10, show_spinner=False)
def load(demo):
    audit, clean, quarantine = M.load_live(engine())
    if demo:
        audit = demo_audit(quarantine)
    return audit, clean, quarantine, datetime.now()


audit, clean, quarantine, loaded_at = load(DEMO)
records = M.record_outcomes(audit, quarantine)
k = M.kpis(records, clean)


def esc(x):
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return ''
    return html.escape(str(x))


def fmt(field, v):
    """Display value for the record inspector (IDs read back from CSV as floats: 16321.0 -> 16321)."""
    s = esc(v)
    if field == 'Customer ID' and s.endswith('.0') and s[:-2].isdigit():
        s = s[:-2]
    return s


def badge(outcome):
    c = STATUS[outcome]
    return (f'<span class="badge" style="color:{INK};border-color:{c};background:{c}22">'
            f'{ICON[outcome]}&nbsp; {esc(outcome)}</span>')


# ---------------------------------------------------------------- header
left, right = st.columns([4, 1], vertical_alignment='center')
with left:
    st.markdown('<div class="app-title">Data Quality Remediation Console</div>'
                '<div class="app-sub">Agentic repair of quarantined records · Airflow · Great Expectations · '
                'PostgreSQL</div>', unsafe_allow_html=True)
with right:
    if DEMO:
        pill = f'<span class="pill"><span class="dot" style="background:{STATUS[M.ESCALATED]}"></span>Demo data</span>'
    else:
        pill = f'<span class="pill"><span class="dot" style="background:{STATUS[M.RESOLVED]}"></span>Live · PostgreSQL</span>'
    c1, c2 = st.columns([4, 1], vertical_alignment='center')
    c1.markdown(f'<div style="text-align:right">{pill}<div class="meta">Updated {loaded_at:%H:%M:%S}</div></div>',
                unsafe_allow_html=True)
    if c2.button('', icon=':material/refresh:', help='Refresh data', key='refresh'):
        load.clear()
        st.rerun()

if DEMO:
    st.markdown('<div class="banner"><b>Demo mode.</b> The remediation activity shown is scripted sample data built '
                'from the real quarantine file, for previewing the interface. It is not an experimental result. '
                'Warehouse figures are live.</div>', unsafe_allow_html=True)

st.write('')

# ---------------------------------------------------------------- KPI row
rate = (k['resolved'] / k['processed'] * 100) if k['processed'] else None
needs_engineer = k['escalated'] + k['unresolved']
cards = [
    ('Warehouse records', f"{k['warehouse']:,}", f"{k['auto_loaded']:,} loaded after automated repair"),
    ('Quarantined records', f"{k['quarantined']:,}", f"{k['awaiting']:,} awaiting remediation"),
    ('Auto-resolution rate', '–' if rate is None else f'{rate:.1f}%',
     (f"{k['resolved']:,} of {k['processed']:,} processed · {k['first_attempt']:,} on first attempt"
      if k['processed'] else 'No records processed yet')),
    ('Escalated to engineer', f'{needs_engineer:,}',
     f"{k['escalated']:,} declined by agent · {k['unresolved']:,} after 3 attempts"),
]
for col, (label, value, cap) in zip(st.columns(4), cards):
    col.markdown(f'<div class="kpi"><div class="label">{label}</div><div class="value">{value}</div>'
                 f'<div class="cap">{cap}</div></div>', unsafe_allow_html=True)

st.write('')

# ---------------------------------------------------------------- outcome bar
with st.container(border=True, key='panel_outcomes'):
    st.markdown('<div class="panel-title">Remediation outcomes</div>'
                '<div class="panel-sub">Every quarantined record by its current state</div>', unsafe_allow_html=True)
    total = len(records)
    if total == 0:
        st.markdown('<div class="empty">No quarantined records. Run the Airflow DAG to validate a batch.</div>',
                    unsafe_allow_html=True)
    else:
        counts = records['outcome'].value_counts()
        segs, items = [], []
        for o in M.OUTCOMES:
            n = int(counts.get(o, 0))
            if n:
                segs.append(f'<div title="{o}: {n}" style="flex:{n};background:{STATUS[o]}"></div>')
            items.append(f'<div class="item"><span class="sw" style="background:{STATUS[o]}"></span>'
                         f'{ICON[o]} {o} <b>{n:,}</b><span class="pct">{n / total:.0%}</span></div>')
        st.markdown(f'<div class="seg">{"".join(segs)}</div><div class="legend">{"".join(items)}</div>',
                    unsafe_allow_html=True)

st.write('')


# ---------------------------------------------------------------- two bar charts
def hbar(df, cat, val, title_val):
    n = len(df)
    base = alt.Chart(df).encode(
        y=alt.Y(f'{cat}:N', sort='-x', title=None,
                axis=alt.Axis(labelColor=INK2, labelFontSize=12.5, ticks=False, domain=False, labelPadding=10,
                              labelLimit=170, labelFont=FONT)),
        x=alt.X(f'{val}:Q', title=None, scale=alt.Scale(nice=True),
                axis=alt.Axis(grid=True, gridColor=GRID, domain=False, ticks=False, labelColor=MUTED,
                              tickMinStep=1, format='d', labelFont=FONT, labelFontSize=11.5)),
        tooltip=[alt.Tooltip(f'{cat}:N', title=title_val), alt.Tooltip(f'{val}:Q', title='Records')])
    bars = base.mark_bar(color=ACCENT, cornerRadiusEnd=4, size=16)
    labels = base.mark_text(align='left', dx=6, color=INK2, font=FONT, fontSize=12).encode(text=f'{val}:Q')
    return (bars + labels).properties(height=max(90, 38 * n), background='transparent') \
        .configure_view(stroke=None).configure(font=FONT)


left, right = st.columns(2, gap='medium')
with left:
    with st.container(border=True, key='panel_faults'):
        st.markdown('<div class="panel-title">Faults by column</div>'
                    '<div class="panel-sub">Quarantined records per failing column (a record can fail several)</div>',
                    unsafe_allow_html=True)
        fc = M.faults_by_column(records)
        if fc.empty:
            st.markdown('<div class="empty">No faults recorded.</div>', unsafe_allow_html=True)
        else:
            st.altair_chart(hbar(fc, 'column', 'records', 'Column'), use_container_width=True)
with right:
    with st.container(border=True, key='panel_repairs'):
        st.markdown('<div class="panel-title">Repairs applied</div>'
                    '<div class="panel-sub">Records resolved by each library function, after re-validation</div>',
                    unsafe_allow_html=True)
        rf = M.repairs_by_function(audit)
        if rf.empty:
            st.markdown('<div class="empty">No repairs have passed re-validation yet.</div>', unsafe_allow_html=True)
        else:
            st.altair_chart(hbar(rf, 'function', 'records', 'Function'), use_container_width=True)

st.write('')

# ---------------------------------------------------------------- tabs
tab_audit, tab_wh = st.tabs(['Audit trail', 'Warehouse'])

RESULT_LABEL = {'pass': '✓ Passed', 'fail': '✕ Failed', 'escalate': '↗ Escalated'}


def compact_params(p):
    try:
        d = json.loads(p) if isinstance(p, str) else (p or {})
    except ValueError:
        return str(p)
    return ', '.join(f'{k}={v}' for k, v in d.items() if v not in (None, '')) or '–'


with tab_audit:
    if audit.empty:
        st.markdown('<div class="empty">No remediation activity yet. Start the remediation loop to process the '
                    f'{k["awaiting"]:,} quarantined records; every attempt will appear here.</div>',
                    unsafe_allow_html=True)
    else:
        a = audit.merge(records[['record_id', 'outcome']], on='record_id', how='left')
        a['result'] = a.apply(lambda r: RESULT_LABEL['escalate'] if r['function_selected'] == 'escalate'
                              else RESULT_LABEL['pass' if r['passed_validation'] else 'fail'], axis=1)
        f1, f2 = st.columns([2, 1], vertical_alignment='bottom')
        choice = f1.segmented_control('Record outcome', ['All'] + M.OUTCOMES[:3], default='All',
                                      key='flt_outcome')
        query = f2.text_input('Search', placeholder='Record, column or function', label_visibility='collapsed')
        view = a if choice in (None, 'All') else a[a['outcome'] == choice]
        if query:
            q = query.lower()
            view = view[view[['record_id', 'target_column', 'function_selected']].astype(str)
                        .apply(lambda s: s.str.lower().str.contains(q, regex=False)).any(axis=1)]
        view = view.sort_values(['created_at', 'attempt_number'], ascending=[False, False])
        table = pd.DataFrame({
            'Time': pd.to_datetime(view['created_at']),
            'Record': view['record_id'],
            'Attempt': view['attempt_number'].map(lambda n: f'{int(n)} of 3'),
            'Column': view['target_column'].replace({'_record': 'Whole record'}).fillna('–'),
            'Action': view['function_selected'],
            'Parameters': view['parameters'].map(compact_params),
            'Result': view['result'],
        })
        event = st.dataframe(
            table, hide_index=True, use_container_width=True, height=360,
            on_select='rerun', selection_mode='single-row', key='audit_table',
            column_config={
                'Time': st.column_config.DatetimeColumn(format='DD MMM HH:mm:ss', width='medium'),
                'Record': st.column_config.TextColumn(width='medium'),
                'Attempt': st.column_config.TextColumn(width='small'),
                'Parameters': st.column_config.TextColumn(width='medium'),
                'Result': st.column_config.TextColumn(width='small'),
            })
        st.caption(f'{len(table):,} attempts across {view["record_id"].nunique():,} records. '
                   'Select a row to inspect the record.')

        rows = event.selection.rows if event and event.selection else []
        if rows:
            rid = table.iloc[rows[0]]['Record']
            steps = audit[audit['record_id'] == rid].sort_values('attempt_number')
            outcome = records.loc[records['record_id'] == rid, 'outcome'].iloc[0]
            with st.container(border=True, key='panel_record'):
                st.markdown(f'<div class="panel-title">Record {esc(rid)} &nbsp;{badge(outcome)}</div>',
                            unsafe_allow_html=True)
                st.write('')
                original = quarantine[quarantine['record_key'] == rid] if not quarantine.empty else pd.DataFrame()
                after = clean[clean['record_key'] == rid] if 'record_key' in clean else pd.DataFrame()
                bad_cols = set(M.fault_columns(steps.iloc[0]['fault_trace'] if not original.empty else None))
                if not original.empty:
                    bad_cols = set(M.fault_columns(original.iloc[0]['error_trace']))
                c_before, c_after, c_steps = st.columns([1, 1, 1.4], gap='medium')
                fields = ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Price',
                          'Customer ID', 'Country']
                db_cols = {'Invoice': 'invoice', 'StockCode': 'stockcode', 'Description': 'description',
                           'Quantity': 'quantity', 'InvoiceDate': 'invoicedate', 'Price': 'price',
                           'Customer ID': 'customer_id', 'Country': 'country'}
                with c_before:
                    st.markdown('<div class="section">QUARANTINED VALUES</div>',
                                unsafe_allow_html=True)
                    if original.empty:
                        st.markdown('<div class="empty">Not in the current quarantine file.</div>',
                                    unsafe_allow_html=True)
                    else:
                        o = original.iloc[0]
                        try:
                            errs = json.loads(o['error_trace'])
                            msg = '<br>'.join(f'<b>{esc("Duplicate record" if c == "_record" else c)}</b>: {esc(e)}'
                                              for c, e in errs.items())
                        except (ValueError, TypeError, AttributeError):
                            msg = esc(o.get('error_trace'))
                        st.markdown(f'<div class="fault">{msg}</div>', unsafe_allow_html=True)
                        trs = ''.join(f'<tr><td>{f}</td><td class="{"bad" if f in bad_cols else ""}">'
                                      f'{fmt(f, o.get(f)) or "<i>empty</i>"}</td></tr>' for f in fields)
                        st.markdown(f'<table class="kv">{trs}</table>', unsafe_allow_html=True)
                with c_after:
                    st.markdown('<div class="section">AFTER REMEDIATION</div>',
                                unsafe_allow_html=True)
                    if not after.empty:
                        r = after.iloc[0]
                        trs = ''.join(f'<tr><td>{f}</td><td class="{"fixed" if f in bad_cols else ""}">'
                                      f'{fmt(f, r.get(db_cols[f]))}</td></tr>' for f in fields)
                        st.markdown(f'<table class="kv">{trs}</table>', unsafe_allow_html=True)
                    else:
                        msg = {M.RESOLVED: 'Removed from the batch as an exact duplicate.',
                               M.ESCALATED: 'Not loaded. The agent declined to repair it and left it for a data '
                                            'engineer.',
                               M.UNRESOLVED: 'Not loaded. No fix passed re-validation within three attempts.'}
                        st.markdown(f'<div class="empty">{msg.get(outcome, "Not loaded.")}</div>',
                                    unsafe_allow_html=True)
                with c_steps:
                    st.markdown('<div class="section">AGENT ATTEMPTS</div>',
                                unsafe_allow_html=True)
                    out = ''
                    for s in steps.itertuples(index=False):
                        res = RESULT_LABEL['escalate'] if s.function_selected == 'escalate' else \
                            RESULT_LABEL['pass' if s.passed_validation else 'fail']
                        col = (' on whole record' if s.target_column == '_record' else f' on {esc(s.target_column)}') \
                            if isinstance(s.target_column, str) else ''
                        prm = compact_params(s.parameters)
                        prm = f'<div class="why"><code>{esc(prm)}</code></div>' if prm != '–' else ''
                        why = f'<div class="why">{esc(s.reasoning)}</div>' if isinstance(s.reasoning, str) else ''
                        out += (f'<div class="step"><div class="head">Attempt {s.attempt_number} · '
                                f'{esc(s.function_selected)}{col} &nbsp;<span style="color:{MUTED};font-weight:400">'
                                f'{res}</span></div>{prm}{why}</div>')
                    st.markdown(out, unsafe_allow_html=True)

with tab_wh:
    if clean.empty:
        st.markdown('<div class="empty">The warehouse table clean_data is empty.</div>', unsafe_allow_html=True)
    else:
        only = st.toggle('Only records loaded after automated repair', value=False)
        wh = (clean[clean['is_auto_resolved'].fillna(False)] if only else clean).copy()
        # display only: IDs were stored as text such as "17804.0"; empty repair times stay blank
        wh['customer_id'] = wh['customer_id'].astype(str).str.replace(r'\.0$', '', regex=True).replace('None', '')
        wh['resolved_at'] = pd.to_datetime(wh['resolved_at'], errors='coerce')
        wh['invoicedate'] = pd.to_datetime(wh['invoicedate'], errors='coerce')
        cols = ['record_key', 'invoice', 'stockcode', 'description', 'quantity', 'invoicedate', 'price',
                'customer_id', 'country', 'is_auto_resolved'] + (['resolved_at'] if only else [])
        st.dataframe(wh[[c for c in cols if c in wh]].head(500), hide_index=True, use_container_width=True,
                     height=420, column_config={
                         'record_key': 'Record', 'invoice': 'Invoice', 'stockcode': 'Stock code',
                         'description': 'Description', 'quantity': 'Qty',
                         'invoicedate': st.column_config.DatetimeColumn('Invoice date', format='DD MMM YYYY, HH:mm'),
                         'price': st.column_config.NumberColumn('Price (£)', format='%.2f'),
                         'customer_id': 'Customer', 'country': 'Country',
                         'is_auto_resolved': st.column_config.CheckboxColumn('Auto-repaired'),
                         'resolved_at': st.column_config.DatetimeColumn('Repaired at', format='DD MMM, HH:mm')})
        st.caption(f'Showing the latest {min(500, len(wh)):,} of {len(wh):,} rows in clean_data.')
