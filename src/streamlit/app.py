"""CRAN Polish Mirror: demand and release pulse dashboard (draft).

Run: streamlit run app.py
Reads Cassandra when CASSANDRA_HOSTS is set (e.g. CASSANDRA_HOSTS=localhost); otherwise it runs on
the sample log example_data/cran_logs_1h.txt and labels every synthesised number as demo data.
"""

import os
from datetime import timedelta

import streamlit as st

import data

st.set_page_config(page_title="CRAN mirror analytics", page_icon=":material/monitoring:", layout="wide")

st.markdown(
    """
    <style>
      .block-container {padding-top: 2rem; max-width: 1400px;}
      [data-testid="stMetric"] {background: #ffffff; border: 1px solid rgba(11,11,11,0.10);
                                border-radius: 8px; padding: 12px 16px;}
      [data-testid="stMetricLabel"] p {color: #666666;}
      h1 {font-size: 1.8rem !important;}
      h3 {font-size: 1.1rem !important; margin-top: 0.8rem;}
    </style>
    """,
    unsafe_allow_html=True,
)

source = data.get_source()

with st.sidebar:
    st.markdown("### CRAN mirror analytics")
    st.caption("cran.mi2.ai · Polish CRAN mirror")
    lo, hi = source.date_bounds()
    preset = st.segmented_control("Period", ["7 days", "30 days", "All"], default="30 days")
    span = {"7 days": 7, "30 days": 30}.get(preset or "30 days")
    start = max(lo, hi - timedelta(days=span - 1)) if span else lo
    st.session_state["range"] = (start, hi)
    st.caption(f"{start:%d %b %Y} – {hi:%d %b %Y} (UTC)")
    st.divider()
    fresh = source.freshness()
    st.caption(f"**Source:** {source.name}")
    if os.environ.get("DASHBOARD_NOW", "").strip():
        st.caption(f":material/history: **Clock pinned** to {data.now():%d %b %Y %H:%M} UTC (old or replayed data)")
    if fresh is not None:
        st.caption(f"**Batch data as of:** {fresh:%d %b %Y %H:%M} UTC")
    if data.CASSANDRA_ERROR:
        st.warning(f"Cassandra unreachable, showing sample data. ({data.CASSANDRA_ERROR[:120]})")

if source.is_demo:
    st.warning(
        "**Draft on sample data.** Request mix, packages, platforms, status codes, live minute counts and the "
        "heavy-client rule come from the real one-hour sample log. Multi-day history, geography, networks and "
        "the forecast are synthesised from it and marked *Demo*.",
        icon=":material/science:",
    )

pages = [
    st.Page("views/overview.py", title="Overview", icon=":material/dashboard:", default=True),
    st.Page("views/realtime.py", title="Real-time demand", icon=":material/bolt:"),
    st.Page("views/geography.py", title="Geography & networks", icon=":material/public:"),
    st.Page("views/health.py", title="Mirror health", icon=":material/monitor_heart:"),
    st.Page("views/adoption.py", title="Version adoption", icon=":material/new_releases:"),
]
st.navigation(pages).run()
