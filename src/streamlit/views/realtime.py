from datetime import datetime, timezone

import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

src = data.get_source()

t.header("Real-time demand", "What is happening on the mirror right now? Refreshes every 10 seconds.")
if src.is_demo:
    t.demo_badge("replays the real sample hour minute by minute, so the newest minute is always 'now'. "
                 "In production these come from the Flink rt_* tables (SL-1).")


@st.fragment(run_every="10s")
def live():
    mins = src.rt_minute()
    if mins is None or mins.empty:
        t.empty_state("Live counts", "rt_mirror_minute", "SL-1 speed layer")
        return
    last5, last60 = mins.tail(5), mins
    err5 = (last5["errors_4xx"].sum() + last5["errors_5xx"].sum()) / max(last5["requests"].sum(), 1)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Requests / min (last 5 min)", f"{last5['requests'].mean():,.0f}",
              f"{last5['requests'].mean() / max(last60['requests'].mean(), 1) - 1:+.0%} vs last hour", delta_color="off")
    c2.metric("Downloads / min (last 5 min)", f"{last5['downloads'].mean():,.0f}")
    c3.metric("Bandwidth (last 5 min)", t.fmt_bytes(last5["bytes_sent"].sum() / 300) + "/s")
    n_err = int(last5["errors_4xx"].sum() + last5["errors_5xx"].sum())
    c4.metric("Error rate (last 5 min)", f"{err5:.2%}", help=f"{n_err} failed requests in the last 5 minutes")
    st.caption(f"Updated {datetime.now(timezone.utc):%H:%M:%S} UTC")

    left, right = st.columns([3, 2])
    with left:
        t.section("Last 60 minutes", "Requests and package downloads per minute.")
        fig = go.Figure()
        fig.add_scatter(x=mins["minute"], y=mins["requests"], name="Requests", mode="lines",
                        line=dict(color=t.BLUE, width=2), hovertemplate="%{y}<extra>Requests</extra>")
        fig.add_scatter(x=mins["minute"], y=mins["downloads"], name="Downloads", mode="lines",
                        line=dict(color=t.ORANGE, width=2), hovertemplate="%{y}<extra>Downloads</extra>")
        fig.update_xaxes(tickformat="%H:%M")
        t.chart(fig, 330)
    with right:
        window = st.segmented_control("Window", ["15 min", "60 min"], default="15 min", key="rt_window")
        w = 60 if window == "60 min" else 15
        t.section(f"Top packages, last {w} min", "Ranked by distinct client IPs, which damps crawlers.")
        top = src.rt_top_packages(w)
        if top is None:
            t.empty_state("Live top packages", "rt_top_packages", "SL-1 speed layer")
        else:
            st.dataframe(top.head(12), hide_index=True, width="stretch", height=330,
                         column_config={"rank": st.column_config.NumberColumn("#", width="small"),
                                        "package_name": "Package",
                                        "downloads": st.column_config.NumberColumn("Downloads", format="%d"),
                                        "unique_ips": st.column_config.NumberColumn("IPs", format="%d")})


live()

st.divider()
a, b = st.columns(2)
with a:
    t.section("Surge alerts", "Packages whose current window is far above their rolling baseline (task D).")
    alerts = src.rt_surge_alerts()
    if alerts is None:
        t.empty_state("Surge alerts", "rt_surge_alerts", "SL-1 speed layer")
    elif alerts.empty:
        st.success("No surges right now.", icon=":material/check_circle:")
    else:
        st.dataframe(alerts, hide_index=True, width="stretch")
with b:
    t.section("Recent releases", "GitHub releases and tags on watched repositories, last 48 h.")
    rel = src.rt_github_releases()
    if rel is None:
        t.empty_state("Recent releases", "rt_github_releases", "SL-1 speed layer")
    else:
        st.dataframe(rel, hide_index=True, width="stretch")

t.section("Live model scores", "Heavy-client share per minute from the model loaded out of the MLflow registry.")
t.empty_state("Heavy-client share per minute", "rt_heavy_share_minute", "ML-B model + Flink inference")
