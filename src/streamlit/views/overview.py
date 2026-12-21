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

pkg = src.package_daily(start, end)
if pkg is None or pkg.empty:
    t.empty_state("Daily downloads", "batch_package_daily_downloads", "run of the Spark job package_daily_downloads")
    st.stop()

daily = pkg.groupby("day")[["downloads", "unique_ips", "failed_requests", "source_downloads",
                             "windows_downloads", "macos_downloads"]].sum().sort_index()
daily.index = pd.to_datetime(daily.index)
last = daily.iloc[-1]
prev7 = daily["downloads"].iloc[-8:-1].mean() if len(daily) > 7 else daily["downloads"].mean()
active = int((pkg[pkg["day"] == pkg["day"].max()]["downloads"] > 0).sum())

c1, c2, c3, c4 = st.columns(4)
c1.metric("Downloads, last day", t.fmt_int(last["downloads"]),
          f"{(last['downloads'] / prev7 - 1):+.1%} vs 7-day avg")
c2.metric("Client IPs, last day", t.fmt_int(last["unique_ips"]))
c3.metric("Active packages, last day", t.fmt_int(active))
c4.metric("Failed requests, last day",
          f"{t.fmt_int(last['failed_requests'])} ({last['failed_requests'] / max(last['downloads'], 1):.2%})")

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

by_pkg = (pkg.groupby("package_name").agg(downloads=("downloads", "sum"), unique_ips=("unique_ips", "sum"))
          .sort_values("downloads", ascending=False))

WINDOWS = {1: "Last day", 7: "7 days", 30: "30 days", 90: "90 days"}
t.section("Top packages", "Ranked by downloads over the last day, 7, 30 or 90 days (batch_top_packages).")
window = st.radio("Period", list(WINDOWS), index=2, format_func=WINDOWS.get, horizontal=True,
                  label_visibility="collapsed", key="top_window")
ranking = src.top_packages(window)
if ranking is None or ranking.empty:
    # Until the Spark job package_aggregates has run: rank the sidebar period from the daily table.
    st.caption("`batch_top_packages` is not filled yet (Spark job `package_aggregates`): ranking the period "
               "selected in the sidebar from `batch_package_daily_downloads` instead.")
    ranking = by_pkg.reset_index()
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
    fig = go.Figure(go.Scatter(x=list(range(1, len(cum) + 1)), y=cum.values, mode="lines",
                               line=dict(color=t.BLUE, width=2),
                               hovertemplate="Top %{x} packages: %{y:.1%}<extra></extra>"))
    for n in (10, 100):
        if n <= len(cum):
            fig.add_annotation(x=math.log10(n), y=cum.iloc[n - 1], text=f"top {n}: {cum.iloc[n - 1]:.0%}",
                               showarrow=True, arrowhead=0, ax=40, ay=20, font_color=t.INK_2)
    fig.update_xaxes(type="log", title_text="Packages (log scale)")
    fig.update_yaxes(tickformat=".0%", range=[0, 1.02])
    fig.update_layout(hovermode="closest")
    t.chart(fig, 380, legend=False)

st.divider()
t.section("Package drill-down")
choice = st.selectbox("Package", by_pkg.index.tolist(), index=0, label_visibility="collapsed",
                      placeholder="Search a package")
one = pkg[pkg["package_name"] == choice].sort_values("day")
one = one.assign(day=pd.to_datetime(one["day"]))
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
