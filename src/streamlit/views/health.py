import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

src = data.get_source()
start, end = st.session_state["range"]

t.header("Mirror health", "Is the mirror healthy, who generates the load, and what load is coming?")

# --- Requests by status and type -------------------------------------------------------------
req = src.mirror_daily_requests(start, end)
if req is None or req.empty:
    t.empty_state("Requests by status and type", "batch_mirror_daily_requests", "new Spark job (Phase 2)")
else:
    if src.is_demo:
        t.demo_badge("status and request-type mix measured in the sample hour, scaled over synthesised days.")
    tot = req["requests"].sum()
    errs = req.loc[req["status_class"].isin(["404", "Other 4xx", "5xx"]), "requests"].sum()
    e5 = req.loc[req["status_class"] == "5xx", "requests"].sum()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Requests in period", t.fmt_int(tot))
    c2.metric("Data served", t.fmt_bytes(req["bytes_sent"].sum()))
    c3.metric("Client errors (4xx)", f"{(errs - e5) / max(tot, 1):.2%}")
    c4.metric("Server errors (5xx)", f"{e5 / max(tot, 1):.2%}")

    left, right = st.columns(2)
    with left:
        t.section("Errors per day", "404 and other failed requests; server errors would appear in red.")
        err = (req[req["status_class"].isin(["404", "Other 4xx", "5xx"])]
               .groupby(["day", "status_class"])["requests"].sum().unstack(fill_value=0))
        err.index = pd.to_datetime(err.index)
        fig = go.Figure()
        for cls, color in [("404", t.STATUS["serious"]), ("Other 4xx", t.STATUS["warning"]), ("5xx", t.STATUS["critical"])]:
            if cls in err:
                fig.add_bar(x=err.index, y=err[cls], name=cls, marker_color=color,
                            hovertemplate="%{y:,}<extra>" + cls + "</extra>")
        fig.update_layout(barmode="stack", bargap=0.25)
        t.chart(fig, 300)
    with right:
        t.section("What is requested", "Share of all requests by type over the period.")
        mix = req.groupby("request_type")["requests"].sum().sort_values()
        fig = go.Figure(go.Bar(x=mix / mix.sum(), y=mix.index, orientation="h", marker_color=t.BLUE,
                               text=[f"{v:.1%}" for v in mix / mix.sum()], textposition="outside",
                               textfont_color=t.INK_2, hovertemplate="%{y}: %{x:.1%}<extra></extra>"))
        fig.update_xaxes(tickformat=".0%", range=[0, (mix / mix.sum()).max() * 1.2])
        fig.update_layout(hovermode="closest", bargap=0.35)
        t.chart(fig, 300, legend=False)

# --- Load and forecast -------------------------------------------------------------------------
st.divider()
t.section("Hourly load and 7-day forecast",
          "Downloads per hour: last 7 days of actuals, then the forecast with a 90% band (task A).")
fc = src.load_forecast()
if fc is None or fc.empty:
    t.empty_state("Load forecast", "batch_load_forecast", "BL-A forecast model")
else:
    if src.is_demo:
        t.demo_badge("seasonal-naive baseline (mean of the same hour 1 and 2 weeks back) on synthesised history; "
                     "the BL-A model replaces it.")
    fig = go.Figure()
    fut = fc.dropna(subset=["predicted"])
    fig.add_scatter(x=pd.concat([fut["hour"], fut["hour"][::-1]]),
                    y=pd.concat([fut["upper"], fut["lower"][::-1]]),
                    fill="toself", fillcolor="rgba(37,125,224,0.15)", line=dict(width=0),
                    name="90% band", hoverinfo="skip")
    act = fc.dropna(subset=["actual"])
    fig.add_scatter(x=act["hour"], y=act["actual"], name="Actual", mode="lines",
                    line=dict(color=t.INK, width=1.5), hovertemplate="%{y:,.0f}<extra>Actual</extra>")
    fig.add_scatter(x=fut["hour"], y=fut["predicted"], name="Forecast", mode="lines",
                    line=dict(color=t.BLUE, width=2, dash="dot"), hovertemplate="%{y:,.0f}<extra>Forecast</extra>")
    t.chart(fig, 330)
    daily_min = (fut.assign(h=fut["hour"].dt.hour).groupby("h")["predicted"].mean())
    quiet = daily_min.nsmallest(3).index.sort_values()
    st.caption(f"Suggested maintenance window: **{quiet.min():02d}:00–{quiet.max() + 1:02d}:00 UTC**, "
               f"the lowest forecast hours of the next 7 days.")

# --- Heavy clients -----------------------------------------------------------------------------
st.divider()
t.section("Heavy clients and bots", "Sessions with sustained traffic (task B). Used to tune the mirror's rate limiter, not to block.")
hc = src.heavy_clients()
if hc is None or hc.empty:
    t.empty_state("Heavy-client share", "batch_heavy_clients_daily", "ML-B model on real data")
else:
    if src.is_demo:
        t.demo_badge("real sample hour, labelled with the rule from heavy_clients.py "
                     "(≥10 requests in ≥3 five-minute windows). The ML-B model replaces the rule.")
    heavy = hc[hc["is_heavy"]]
    c1, c2, c3 = st.columns(3)
    c1.metric("Clients flagged heavy", f"{len(heavy):,} of {len(hc):,}")
    c2.metric("Share of requests from heavy clients", f"{heavy['requests'].sum() / hc['requests'].sum():.1%}")
    c3.metric("Busiest client", f"{int(hc['requests'].max()):,} requests")
    left, right = st.columns([2, 3])
    with left:
        bins = pd.cut(hc["requests"], [0, 1, 2, 5, 10, 50, 10_000], labels=["1", "2", "3–5", "6–10", "11–50", "50+"])
        dist = bins.value_counts(sort=False)
        fig = go.Figure(go.Bar(x=dist.index.astype(str), y=dist.values, marker_color=t.BLUE,
                               hovertemplate="%{x} requests: %{y:,} clients<extra></extra>"))
        fig.update_layout(hovermode="closest", bargap=0.3)
        fig.update_xaxes(title_text="Requests per client in the hour", type="category")
        fig.update_yaxes(type="log", dtick=1, title_text="Clients (log scale)")
        t.chart(fig, 300, legend=False)
    with right:
        st.dataframe(heavy.head(15), hide_index=True, width="stretch", height=300,
                     column_config={"ip": "Client IP",
                                    "requests": st.column_config.NumberColumn("Requests", format="%d"),
                                    "windows_5min": st.column_config.NumberColumn("5-min windows", format="%d"),
                                    "packages": st.column_config.NumberColumn("Packages", format="%d"),
                                    "client_errors": st.column_config.NumberColumn("4xx", format="%d"),
                                    "rate_per_min": st.column_config.NumberColumn("Req/min", format="%.1f"),
                                    "is_heavy": None})

# --- Data quality and models -------------------------------------------------------------------
st.divider()
a, b = st.columns(2)
with a:
    t.section("Data quality", "Rejected records per day by reason, and poller duplicates.")
    dq = src.data_quality()
    if dq is None:
        t.empty_state("Data quality", "batch_data_quality", "new Spark job (Phase 2)")
    else:
        st.dataframe(dq, hide_index=True, width="stretch")
with b:
    t.section("Models in use", "Registered model, last training and its validation score.")
    mr = src.model_runs()
    if mr is None:
        t.empty_state("Model runs", "batch_model_runs", "ML-B / BL-A training jobs")
    else:
        st.dataframe(mr, hide_index=True, width="stretch")
