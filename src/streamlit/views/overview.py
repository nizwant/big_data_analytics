import math

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

src = data.get_source()
start, end = st.session_state["range"]

t.header("Overview", "How busy is the mirror, and what do people download?")
if src.is_demo:
    t.demo_badge("daily history synthesised from the sample hour's package mix and platform split.")

totals = src.daily_totals(start, end)
if totals is None or totals.empty:
    t.empty_state("Daily downloads", "batch_package_daily_downloads", "run of the Spark job package_daily_downloads")
    st.stop()
totals = data.complete_days(totals)
if totals.empty:
    st.info("No complete day yet: the figures appear after the first daily run that follows a full day of data.",
            icon=":material/hourglass_empty:")
    st.stop()

daily = totals.set_index("day").sort_index()
daily.index = pd.to_datetime(daily.index)
last = daily.iloc[-1]
last_day = f"{daily.index[-1]:%d %b}"
prev7 = daily["downloads"].iloc[-8:-1].mean() if len(daily) > 7 else daily["downloads"].mean()

c1, c2, c3, c4 = st.columns(4)
c1.metric(f"Downloads, {last_day}", t.fmt_int(last["downloads"]),
          f"{(last['downloads'] / prev7 - 1):+.1%} vs 7-day avg")
c2.metric(f"Client IPs, {last_day}", t.fmt_int(last["unique_ips"]))
c3.metric(f"Active packages, {last_day}", t.fmt_int(last["active_packages"]))
c4.metric(f"Failed requests, {last_day}", t.fmt_int(last["failed_requests"]),
          f"{last['failed_requests'] / max(last['downloads'], 1):.2%} of downloads", delta_color="off", delta_arrow="off")
st.caption("Figures and charts cover complete days (UTC); today is on the Real-time demand page.")

left, right = st.columns([3, 2])
with left:
    t.section("Downloads per day", "Successful package file downloads; line = 7-day rolling mean.")
    fig = go.Figure()
    fig.add_bar(x=daily.index, y=daily["downloads"], name="Downloads", marker_color=t.SEQ[1],
                hovertemplate="%{y:,.0f}<extra>Downloads</extra>")
    fig.add_scatter(x=daily.index, y=daily["downloads"].rolling(7, min_periods=1).mean(), name="7-day mean",
                    line=dict(color=t.BLUE, width=2), hovertemplate="%{y:,.0f}<extra>7-day mean</extra>")
    t.chart(fig, 320)

with right:
    t.section("Platform split", "Share of downloads by target system.")
    shares = daily[["source_downloads", "windows_downloads", "macos_downloads"]]
    shares = shares.div(shares.sum(axis=1), axis=0)
    fig = go.Figure()
    for col, name in [("source_downloads", "Source"), ("windows_downloads", "Windows"), ("macos_downloads", "macOS")]:
        fig.add_scatter(x=shares.index, y=shares[col], name=name, stackgroup="one", mode="lines",
                        line=dict(width=0.5, color=t.PLATFORM_COLORS[name]),
                        hovertemplate="%{y:.1%}<extra>" + name + "</extra>")
    fig.update_yaxes(tickformat=".0%", range=[0, 1])
    t.chart(fig, 320)

WINDOWS = {1: "Last day", 7: "7 days", 30: "30 days", 90: "90 days"}
t.section("Top packages", "Ranked by downloads over the last day, 7, 30 or 90 days (batch_top_packages).")
window = st.radio("Period", list(WINDOWS), index=2, format_func=WINDOWS.get, horizontal=True,
                  label_visibility="collapsed", key="top_window")
ranking = src.top_packages(window)
if ranking is None or ranking.empty:
    # Until the Spark job package_aggregates has run: rank the sidebar period from the daily table.
    st.caption("`batch_top_packages` is not filled yet (Spark job `package_aggregates`): ranking the period "
               "selected in the sidebar from `batch_package_daily_downloads` instead. Client IPs are the sum of the "
               "daily counts, so an address counts once per day.")
    pkg = src.package_daily(start, end)
    ranking = (pkg.groupby("package_name", as_index=False)
               .agg(downloads=("downloads", "sum"), unique_ips=("unique_ips", "sum"))
               .sort_values("downloads", ascending=False))
    ranking.insert(0, "rank", range(1, len(ranking) + 1))
else:
    st.caption(f"The {WINDOWS[window].lower()} up to and including {ranking.attrs['as_of']}; "
               "client IPs are distinct over the whole period.")

top = ranking.head(25).copy()
top.attrs = {}  # as_of is not serialisable for the table
trend = src.package_trend(top["package_name"].tolist(), ranking.attrs.get("as_of", end), 30)
if trend is not None and not trend.empty:
    wide = trend.pivot_table(index="package_name", columns="day", values="downloads", aggfunc="sum").fillna(0)
    top["trend"] = [wide.loc[p].tolist() if p in wide.index else [] for p in top["package_name"]]
top["downloads_per_ip"] = top["downloads"] / top["unique_ips"].clip(lower=1)

col_tbl, col_conc = st.columns([3, 2])
with col_tbl:
    st.dataframe(
        top, hide_index=True, width="stretch", height=420,
        column_config={
            "rank": st.column_config.NumberColumn("Rank", width="small"),
            "package_name": st.column_config.TextColumn("Package"),
            "downloads": st.column_config.NumberColumn("Downloads", format="%d"),
            "unique_ips": st.column_config.NumberColumn("Client IPs", format="%d"),
            "downloads_per_ip": st.column_config.NumberColumn("Per IP", format="%.2f"),
            "trend": st.column_config.LineChartColumn("Last 30 days", y_min=0),
        },
    )
with col_conc:
    t.section("Concentration", "Cumulative share of downloads held by the top N packages.")
    cum = ranking["downloads"].cumsum() / ranking["downloads"].sum()
    ranks = data.curve_ranks(len(cum))
    fig = go.Figure(go.Scatter(x=ranks, y=cum.values[ranks - 1], mode="lines",
                               line=dict(color=t.BLUE, width=2),
                               hovertemplate="Top %{x} packages: %{y:.1%}<extra></extra>"))
    for n, rise in ((10, 30), (100, 60)):  # labels above the curve, at two heights so they do not collide
        if n <= len(cum):
            fig.add_annotation(x=math.log10(n), y=cum.iloc[n - 1], text=f"top {n}: {cum.iloc[n - 1]:.1%}",
                               showarrow=True, arrowhead=0, ax=0, ay=-rise, font_color=t.INK_2)
    fig.update_xaxes(type="log", title_text="Packages (log scale)")
    fig.update_yaxes(tickformat=".0%", range=[0, 1.02])
    fig.update_layout(hovermode="closest")
    t.chart(fig, 380, legend=False)

st.divider()
t.section("Package drill-down")
names = src.top_packages(90)
if names is None or names.empty:
    names = ranking
choice = st.selectbox("Package", names["package_name"].head(data.PACKAGE_CHOICES).tolist(), index=0,
                      label_visibility="collapsed", placeholder="Search a package", accept_new_options=True)
st.caption(f"The list holds the {data.PACKAGE_CHOICES:,} most downloaded packages; type the exact name of any other.")
one = src.package_days(choice, start, end)
if not one.empty:
    one = data.complete_days(one)
if one.empty:
    st.info(f"No downloads of `{choice}` in the complete days of this period.", icon=":material/search_off:")
    st.stop()
one = one.assign(day=pd.to_datetime(one["day"])).sort_values("day")
d1, d2, d3 = st.columns(3)
d1.metric("Downloads in period", t.fmt_int(one["downloads"].sum()))
d2.metric("Client IPs (daily sum)", t.fmt_int(one["unique_ips"].sum()))
d3.metric("Failed requests", t.fmt_int(one["failed_requests"].sum()))
fig = go.Figure()
for col, name in [("source_downloads", "Source"), ("windows_downloads", "Windows"), ("macos_downloads", "macOS")]:
    fig.add_bar(x=one["day"], y=one[col], name=name, marker_color=t.PLATFORM_COLORS[name],
                hovertemplate="%{y}<extra>" + name + "</extra>")
fig.update_layout(barmode="stack", bargap=0.25)
t.chart(fig, 280)
