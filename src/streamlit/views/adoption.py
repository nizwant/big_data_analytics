import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

src = data.get_source()

t.header("Version adoption", "How fast is a new release picked up by users of the Polish mirror?")

lag = src.release_lag()

t.section("Release-to-download lag", "Hours from a release on GitHub to the hour with the most downloads of that version.")
SOURCES = {"upstream": ("Upstream releases", t.BLUE), "cran": ("CRAN publications (github.com/cran)", t.ORANGE)}
if lag is None:
    t.empty_state("Lag per release and its distribution", "batch_release_lag", "Spark job release_lag")
elif lag.empty:
    st.info("`batch_release_lag` has no release yet: a release needs its full 14-day window observed and at least 10 "
            "downloads of its version on the mirror.", icon=":material/hourglass_empty:")
else:
    cols = st.columns(len(SOURCES))
    for col, (source, (label, _)) in zip(cols, SOURCES.items()):
        sub = lag[lag["source"] == source]["lag_hours"]
        col.metric(label, f"{len(sub):,} measured",
                   f"median {sub.median():.0f} h, 90th percentile {sub.quantile(0.9):.0f} h" if len(sub) else "none yet",
                   delta_color="off")
    fig = go.Figure()
    for source, (label, color) in SOURCES.items():
        fig.add_histogram(x=lag[lag["source"] == source]["lag_hours"], name=label, marker_color=color, nbinsx=40,
                          opacity=0.75)
    fig.update_layout(barmode="overlay", hovermode="closest")
    fig.update_xaxes(title_text="Lag (hours)")
    t.chart(fig, 300)
    st.caption("An upstream lag includes CRAN's review of the version; a CRAN lag starts at its publication. "
               "Only versions with enough downloads are measured.")

left, right = st.columns([3, 2])
with left:
    t.section("Version migration", "Share of a package's downloads per version, day by day after a release.")
    names = src.top_packages(90)
    if names is not None and not names.empty:
        package = st.selectbox("Package", names["package_name"].head(data.PACKAGE_CHOICES).tolist(), index=0,
                               key="migration_package", label_visibility="collapsed",
                               placeholder="Search a package", accept_new_options=True)
        st.caption(f"The list holds the {data.PACKAGE_CHOICES:,} most downloaded packages; "
                   "type the exact name of any other.")
    else:
        package = st.text_input("Package", value="ggplot2", key="migration_package", label_visibility="collapsed")
    versions = src.package_version_daily(package) if package else None
    if versions is None:
        t.empty_state("Version migration curves", "batch_package_version_daily", "Spark job package_aggregates")
    elif versions.empty:
        st.info(f"No downloads of `{package}` recorded yet.", icon=":material/search_off:")
    else:
        versions = versions.assign(day=pd.to_datetime(versions["day"]))
        by_version = versions.pivot_table(index="day", columns="version", values="downloads", aggfunc="sum", fill_value=0)
        # The ten most downloaded versions get a line each; the rest are summed as "other".
        keep = by_version.sum().nlargest(10).index
        shares = by_version[keep].assign(other=by_version.drop(columns=keep).sum(axis=1))
        shares = shares.loc[:, shares.sum() > 0].div(by_version.sum(axis=1), axis=0).sort_index()
        fig = go.Figure()
        for version in shares.columns:
            fig.add_scatter(x=shares.index, y=shares[version], name=str(version), stackgroup="one", mode="lines",
                            line=dict(width=0.5), hovertemplate="%{y:.1%}<extra>" + str(version) + "</extra>")
        fig.update_yaxes(tickformat=".0%", range=[0, 1])
        t.chart(fig, 300)
with right:
    t.section("Old versions still in use", "Downloads of the current release vs files from Archive/.")
    arch = src.archive_share()
    if arch is None or arch.empty:
        t.empty_state("Archive share", "batch_mirror_daily_requests", "Spark job mirror_aggregates")
    else:
        if src.is_demo:
            t.demo_badge("measured in the real sample hour.")
        share = arch["downloads"] / arch["downloads"].sum()
        # The counts sit under the names: beside the bar they do not fit this column.
        kinds = [f"{k}<br>{n:,}" for k, n in zip(arch["kind"], arch["downloads"])]
        fig = go.Figure(go.Bar(x=share, y=kinds, orientation="h", marker_color=[t.BLUE, t.ORANGE],
                               text=[f"{s:.1%}" for s in share],
                               textposition="outside", textfont_color=t.INK_2,
                               hovertemplate="%{y}: %{x:.1%}<extra></extra>"))
        fig.update_xaxes(tickformat=".0%", range=[0, 1.3])
        fig.update_layout(hovermode="closest", bargap=0.4)
        t.chart(fig, 200, legend=False)

st.divider()
t.section("Release timeline per package", "GitHub releases of the package selected above, over its daily downloads.")
releases = src.package_releases(package) if package else None
if releases is None:
    t.empty_state("Release timeline", "batch_release_lag", "Spark job release_lag")
else:
    end = st.session_state["range"][1]
    daily = src.package_trend([package], end, 90)
    fig = go.Figure()
    if daily is not None and not daily.empty:
        daily = daily.sort_values("day")
        fig.add_scatter(x=pd.to_datetime(daily["day"]), y=daily["downloads"], name="Downloads per day",
                        line=dict(color=t.INK, width=1.5), hovertemplate="%{y:,.0f}<extra>Downloads</extra>")
    top = float(daily["downloads"].max()) if daily is not None and not daily.empty else 1.0
    for source, (label, color) in SOURCES.items():
        sub = releases[releases["source"] == source]
        if sub.empty:
            continue
        for ts in sub["release_ts"]:
            fig.add_shape(type="line", x0=ts, x1=ts, y0=0, y1=1, yref="paper", line=dict(color=color, width=1, dash="dot"))
        fig.add_scatter(x=sub["release_ts"], y=[top] * len(sub), mode="markers", name=label,
                        marker=dict(color=color, size=9, symbol="diamond"), customdata=sub[["version", "lag_hours"]],
                        hovertemplate="%{customdata[0]}: peak after %{customdata[1]:.0f} h<extra>" + label + "</extra>")
    t.chart(fig, 300)
    if releases.empty:
        st.caption(f"No measured release of `{package}` yet.")
    else:
        table = releases.sort_values("release_ts", ascending=False)[
            ["version", "source", "release_ts", "peak_ts", "lag_hours", "downloads_7d"]]
        st.dataframe(table, hide_index=True, width="stretch", column_config={
            "version": "Version", "source": "Source",
            "release_ts": st.column_config.DatetimeColumn("Released", format="YYYY-MM-DD HH:mm"),
            "peak_ts": st.column_config.DatetimeColumn("Download peak", format="YYYY-MM-DD HH:mm"),
            "lag_hours": st.column_config.NumberColumn("Lag (h)", format="%.0f"),
            "downloads_7d": st.column_config.NumberColumn("Downloads, 7 days", format="%d")})
