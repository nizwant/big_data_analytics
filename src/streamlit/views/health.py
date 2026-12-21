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
    t.empty_state("Requests by status and type", "batch_mirror_daily_requests", "Spark job mirror_aggregates")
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

# --- Bandwidth ---------------------------------------------------------------------------------
st.divider()
t.section("Bandwidth", "Data served per day, and the average by hour of the day (UTC).")
hourly = src.mirror_hourly(start, end)
if hourly is None or hourly.empty:
    t.empty_state("Bandwidth", "batch_mirror_hourly", "Spark job mirror_aggregates")
else:
    if src.is_demo:
        t.demo_badge("mean response size of the sample hour, scaled over synthesised hours.")
    hourly = hourly.assign(day=hourly["hour"].dt.date, hod=hourly["hour"].dt.hour)
    per_day = hourly.groupby("day")["bytes_sent"].sum()
    by_hod = hourly.groupby("hod")["bytes_sent"].mean()
    peak = hourly.loc[hourly["bytes_sent"].idxmax()]
    c1, c2, c3 = st.columns(3)
    c1.metric("Data served in period", t.fmt_bytes(per_day.sum()))
    c2.metric("Busiest day", t.fmt_bytes(per_day.max()), str(per_day.idxmax()), delta_color="off")
    c3.metric("Peak hour", t.fmt_bytes(peak["bytes_sent"]), f"{peak['hour']:%Y-%m-%d %H}:00 UTC", delta_color="off")
    left, right = st.columns(2)
    with left:
        fig = go.Figure(go.Bar(x=pd.to_datetime(per_day.index), y=per_day.values / 1e9, marker_color=t.BLUE,
                               hovertemplate="%{y:,.1f} GB<extra></extra>"))
        fig.update_yaxes(title_text="GB per day")
        fig.update_layout(bargap=0.25)
        t.chart(fig, 280, legend=False)
    with right:
        fig = go.Figure(go.Bar(x=by_hod.index, y=by_hod.values / 1e9, marker_color=t.BLUE,
                               hovertemplate="%{x}:00 UTC: %{y:,.2f} GB<extra></extra>"))
        fig.update_yaxes(title_text="GB per hour, mean")
        fig.update_xaxes(dtick=3, title_text="Hour of the day (UTC)")
        fig.update_layout(bargap=0.2, hovermode="closest")
        t.chart(fig, 280, legend=False)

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
    t.section("Data quality", "Records the ingest jobs rejected, by reason, and the share of all records.")
    dq = src.data_quality(start, end)
    if dq is None:
        t.empty_state("Data quality", "batch_data_quality", "Spark job data_quality")
    elif dq.empty:
        st.info("No records counted in this period.", icon=":material/hourglass_empty:")
    else:
        first_day = src.first_day("github_repo_updates")
        dq, backlog = data.drop_backlog_day(dq, first_day)
        if backlog:
            st.caption(f"GitHub's first day, {first_day:%d %b %Y}, is left out: the poller read months of history "
                       f"and {backlog:,} old events were dropped on purpose.")
        is_ok = dq["reason"] == "accepted"
        ok, bad = dq[is_ok], dq[~is_ok]
        for source in sorted(dq["source"].unique()):
            n_ok = int(ok.loc[ok["source"] == source, "records"].sum())
            n_bad = int(bad.loc[bad["source"] == source, "records"].sum())
            st.metric(source.replace("_", " "), f"{n_bad / max(n_ok + n_bad, 1):.3%} rejected",
                      f"{n_bad:,} of {n_ok + n_bad:,} records", delta_color="off")
        if bad.empty:
            st.success("No records were rejected in this period.", icon=":material/check_circle:")
        else:
            bad = bad.assign(day=pd.to_datetime(bad["day"]), kind=bad["source"] + " · " + bad["reason"])
            daily = bad.pivot_table(index="day", columns="kind", values="records", aggfunc="sum", fill_value=0)
            fig = go.Figure()
            for kind, color in zip(daily.columns, [t.BLUE, t.ORANGE, t.AQUA, *t.SEQ]):
                fig.add_bar(x=daily.index, y=daily[kind], name=kind, marker_color=color,
                            hovertemplate="%{y:,}<extra>" + kind + "</extra>")
            fig.update_layout(barmode="stack", bargap=0.25)
            t.chart(fig, 260)
            totals = (bad.groupby(["source", "reason"], as_index=False)["records"].sum()
                      .sort_values("records", ascending=False))
            st.dataframe(totals, hide_index=True, width="stretch",
                         column_config={"records": st.column_config.NumberColumn("Records", format="%d")})
with b:
    t.section("Models in use", "Registered model, last training and its validation score.")
    mr = src.model_runs()
    if mr is None:
        t.empty_state("Model runs", "batch_model_runs", "ML-B / BL-A training jobs")
    else:
        st.dataframe(mr, hide_index=True, width="stretch")
