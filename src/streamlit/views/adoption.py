import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

src = data.get_source()

t.header("Version adoption", "How fast is a new release picked up by users of the Polish mirror?")

lag = src.release_lag()

t.section("Release-to-download lag", "Hours from a GitHub release tag to the download peak (task C).")
if lag is None or lag.empty:
    t.empty_state("Lag per release and its distribution", "batch_release_lag", "BL-C release-to-download lag")
else:
    c1, c2, c3 = st.columns(3)
    c1.metric("Releases measured", t.fmt_int(len(lag)))
    c2.metric("Median lag", f"{lag['lag_hours'].median():.0f} h")
    c3.metric("90th percentile", f"{lag['lag_hours'].quantile(0.9):.0f} h")
    fig = go.Figure(go.Histogram(x=lag["lag_hours"], marker_color=t.BLUE, nbinsx=40))
    fig.update_xaxes(title_text="Lag (hours)")
    t.chart(fig, 300, legend=False)

left, right = st.columns([3, 2])
with left:
    t.section("Version migration", "Share of a package's downloads per version, day by day after a release.")
    t.empty_state("Version migration curves", "batch_package_version_daily", "new Spark job (Phase 2)")
with right:
    t.section("Old versions still in use", "Downloads of the current release vs files from Archive/.")
    arch = src.archive_share()
    if arch is None or arch.empty:
        t.empty_state("Archive share", "batch_mirror_daily_requests", "new Spark job (Phase 2)")
    else:
        if src.is_demo:
            t.demo_badge("measured in the real sample hour.")
        share = arch["downloads"] / arch["downloads"].sum()
        fig = go.Figure(go.Bar(x=share, y=arch["kind"], orientation="h", marker_color=[t.BLUE, t.ORANGE],
                               text=[f"{s:.0%}  ({n:,})" for s, n in zip(share, arch["downloads"])],
                               textposition="outside", textfont_color=t.INK_2,
                               hovertemplate="%{y}: %{x:.1%}<extra></extra>"))
        fig.update_xaxes(tickformat=".0%", range=[0, 1.35])
        fig.update_layout(hovermode="closest", bargap=0.4)
        t.chart(fig, 200, legend=False)

t.section("Release timeline per package", "GitHub releases overlaid on the package's hourly downloads.")
t.empty_state("Release timeline", "batch_release_lag + batch_package_version_daily", "BL-C")
