import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
import time

st.set_page_config(page_title="Agentic Data Remediation", layout="wide")

# CSS removed, handled natively by .streamlit/config.toml

# Database Connection
@st.cache_resource
def init_connection():
    # Connect to the local dockerized postgres
    return create_engine('postgresql+psycopg2://airflow:airflow@localhost:5432/airflow')

engine = init_connection()

@st.cache_data(ttl=5) # Cache for 5 seconds for live feel
def get_data():
    try:
        clean_df = pd.read_sql("SELECT * FROM clean_data", engine)
        audit_df = pd.read_sql("SELECT * FROM audit_log ORDER BY created_at DESC", engine)
        return clean_df, audit_df
    except Exception as e:
        # Return empty dataframes if tables don't exist yet
        return pd.DataFrame(), pd.DataFrame()

# Header
st.markdown("<h1 style='text-align: center; margin-bottom: 2rem;'>Agentic AI Data Remediation Dashboard</h1>", unsafe_allow_html=True)

# Fetch Data
with st.spinner("Connecting to PostgreSQL Warehouse..."):
    clean_df, audit_df = get_data()

# Top KPIs
col1, col2, col3, col4 = st.columns(4)

total_clean = len(clean_df) if not clean_df.empty else 0
total_attempts = len(audit_df) if not audit_df.empty else 0

# Auto-resolution rate is a per-RECORD metric (interim report, Table 4.1):
#   records with at least one passing fix / distinct records the agent attempted.
# Dividing by attempts would under-count: a record fixed on attempt 3 is one
# success, not one-in-three.
if not audit_df.empty:
    records_attempted = audit_df['record_id'].nunique()
    records_resolved = audit_df.loc[audit_df['passed_validation'] == True, 'record_id'].nunique()
else:
    records_attempted = records_resolved = 0

with col1:
    st.metric("Clean Records (Warehouse)", total_clean)
with col2:
    st.metric("Total AI Interventions", total_attempts,
              help="Every agent attempt, including retries")
with col3:
    st.metric("Successfully Auto-Resolved", records_resolved,
              help=f"Distinct records fixed, out of {records_attempted} attempted")
with col4:
    res_rate = f"{(records_resolved / records_attempted * 100):.1f}%" if records_attempted > 0 else "0%"
    st.metric("Auto-Resolution Rate", res_rate,
              help="Resolved records / distinct records attempted")

st.markdown("---")

# Main Content
tab1, tab2 = st.tabs(["🛡️ AI Repair Audit Trail", "💾 Clean Data Warehouse"])

with tab1:
    st.subheader("Autonomous Remediation Log")
    if not audit_df.empty:
        # Format for display
        display_audit = audit_df[['created_at', 'record_id', 'fault_trace', 'function_selected', 'parameters', 'passed_validation', 'attempt_number']]
        
        # Color coding for pass/fail
        def highlight_status(val):
            color = 'rgba(74, 222, 128, 0.2)' if val else 'rgba(248, 113, 113, 0.2)'
            return f'background-color: {color}'
            
        st.dataframe(
            display_audit.style.map(highlight_status, subset=['passed_validation']),
            use_container_width=True,
            height=500
        )
    else:
        st.info("No audit logs found. Run the remediation loop to populate this table.")

with tab2:
    st.subheader("PostgreSQL 'clean_data' Table")
    if not clean_df.empty:
        st.dataframe(clean_df, use_container_width=True, height=500)
    else:
        st.info("No clean data found in warehouse.")
