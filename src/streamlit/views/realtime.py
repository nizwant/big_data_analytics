from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

src = data.get_source()

t.header("Real-time demand", "What is happening on the mirror right now? Refreshes every 5 seconds.")
if src.is_demo:
    t.demo_badge("replays the real sample hour minute by minute, so the newest minute is always 'now'. "
                 "In production these come from the Flink rt_* tables (SL-1).")


@st.cache_data(ttl=600, show_spinner=False)
def complete_days(_src, today):
    """Downloads per day of the batch view, up to yesterday."""
    hours = _src.mirror_hourly(today - timedelta(days=13), today - timedelta(days=1))
    if hours is None or hours.empty:
        return None
    hours = data.complete_days(hours)
    if hours.empty:
        return None
    return hours.assign(day=hours["hour"].dt.date).groupby("day", as_index=False)["downloads"].sum()


def since_last_refresh(key: str, value: int) -> str | None:
    """The growth of a counter since this browser session last drew it (nothing at midnight, when it starts again)."""
    before = st.session_state.get(key)
    st.session_state[key] = value
    return f"{value - before:+,}" if before is not None and value > before else None


def counters(mins: pd.DataFrame, today: dict | None) -> None:
    """The numbers that move while the page is open: today's totals and the current minute."""
    at = data.now().replace(tzinfo=None)
    current = mins[mins["minute"] == at.replace(second=0, microsecond=0)]
    c1, c2, c3, c4 = st.columns(4)
    for col, name in ((c1, "requests"), (c2, "downloads")):
        col.metric(f"{name.capitalize()} today", "–" if today is None else f"{today[name]:,}",
                   None if today is None else since_last_refresh(f"rt_{name}_today", today[name]),
                   help="Since midnight UTC, counted by the speed layer. The change is since the last refresh.")
    c3.metric("This minute so far", f"{int(current['requests'].sum()):,} requests",
              help=f"{int(current['downloads'].sum()):,} of them package downloads. Starts again every minute.")
    newest = None if today is None else today["newest"]
    c4.metric("Latest request counted", "–" if newest is None else age((at - newest).total_seconds()),
              help="How far the live counts are behind the mirror.")


def age(seconds: float) -> str:
    seconds = max(int(seconds), 0)
    return f"{seconds} s ago" if seconds < 120 else f"{seconds // 60:,} min ago"


def kpis(mins: pd.DataFrame) -> None:
    last5 = mins.tail(5)
    err5 = (last5["errors_4xx"].sum() + last5["errors_5xx"].sum()) / max(last5["requests"].sum(), 1)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Requests / min (last 5 min)", f"{last5['requests'].mean():,.0f}",
              f"{last5['requests'].mean() / max(mins['requests'].mean(), 1) - 1:+.0%} vs last hour", delta_color="off")
    c2.metric("Downloads / min (last 5 min)", f"{last5['downloads'].mean():,.0f}")
    c3.metric("Bandwidth (last 5 min)", t.fmt_bytes(last5["bytes_sent"].sum() / 300) + "/s")
    n_err = int(last5["errors_4xx"].sum() + last5["errors_5xx"].sum())
    c4.metric("Error rate (last 5 min)", f"{err5:.2%}", help=f"{n_err} failed requests in the last 5 minutes")


def last_hour(mins: pd.DataFrame, counting: pd.DataFrame) -> None:
    """Lines for the complete minutes. The minute still being counted is a dot that climbs: a line would always dip."""
    fig = go.Figure()
    for col, color in (("requests", t.BLUE), ("downloads", t.ORANGE)):
        fig.add_scatter(x=counting["minute"], y=counting[col], mode="markers", showlegend=False,
                        marker=dict(color=color, size=9, symbol="circle-open", line=dict(width=2)),
                        hovertemplate=f"%{{y:,}} so far<extra>{col.capitalize()}</extra>")
    fig.add_scatter(x=mins["minute"], y=mins["requests"], name="Requests", mode="lines",
                    line=dict(color=t.BLUE, width=2), hovertemplate="%{y:,}<extra>Requests</extra>")
    fig.add_scatter(x=mins["minute"], y=mins["downloads"], name="Downloads", mode="lines",
                    line=dict(color=t.ORANGE, width=2), hovertemplate="%{y:,}<extra>Downloads</extra>")
    fig.update_xaxes(tickformat="%H:%M")
    t.chart(fig, 330)


def today_so_far() -> None:
    today = data.now().date()
    live_day = src.rt_today()
    history = complete_days(src, today)
    if history is None and live_day is None:
        t.empty_state("Today so far", "batch_mirror_hourly", "batch job mirror_aggregates")
        return
    fig = go.Figure()
    if history is not None:
        fig.add_bar(x=[f"{d:%d %b}" for d in history["day"]], y=history["downloads"], name="Batch view, complete days",
                    marker=dict(color=t.BLUE, cornerradius=4), hovertemplate="%{y:,}<extra>Batch</extra>")
    if live_day is not None:
        fig.add_bar(x=[f"{live_day['day']:%d %b}"], y=[live_day["downloads"]], name="Speed layer, today so far",
                    marker=dict(color=t.ORANGE, cornerradius=4), text=[f"{live_day['downloads']:,}"],
                    textposition="outside", cliponaxis=False,
                    hovertemplate=f"%{{y:,}} until {live_day['until']:%H:%M}<extra>Live</extra>")
    fig.update_layout(bargap=0.25, barmode="overlay")
    # Day labels, not a date axis: the single bar of today would fall outside a date axis' range.
    fig.update_xaxes(type="category")
    t.chart(fig, 300)


@st.fragment(run_every="5s")
def live():
    mins = src.rt_minute()
    if mins is None:
        t.empty_state("Live counts", "rt_mirror_minute", "SL-1 speed layer")
        return
    if mins.empty:
        st.info("No requests in the last 60 minutes.", icon=":material/hourglass_empty:")
    else:
        complete, counting = data.split_minutes(mins)
        counters(mins, src.rt_today())
        if not complete.empty:
            kpis(complete)
            st.caption(f"Newest complete minute {complete['minute'].max():%d %b %H:%M} UTC")

    left, right = st.columns([3, 2])
    with left:
        t.section("Last 60 minutes", "Requests and package downloads per minute; the circles are the minute still being "
                                     "counted. After a restart of the ingest jobs some records can count twice "
                                     "here; the batch views are exact.")
        if not mins.empty:
            last_hour(complete, counting)
    with right:
        window = st.segmented_control("Window", ["15 min", "60 min"], default="15 min", key="rt_window")
        w = 60 if window == "60 min" else 15
        t.section(f"Top packages, last {w} min", "Ranked by distinct client IPs, which damps crawlers.")
        top = src.rt_top_packages(w)
        if top is None:
            t.empty_state("Live top packages", "rt_top_packages", "SL-1 speed layer")
        else:
            st.dataframe(top.head(20), hide_index=True, width="stretch", height=330,
                         column_order=["rank", "package_name", "downloads", "unique_ips"],
                         column_config={"rank": st.column_config.NumberColumn("#", width="small"),
                                        "package_name": "Package",
                                        "downloads": st.column_config.NumberColumn("Downloads", format="%d"),
                                        "unique_ips": st.column_config.NumberColumn("IPs", format="%d")})

    t.section("Downloads per day, with today so far",
              "History from the batch view, today's count from the speed layer (Lambda: both on one chart).")
    today_so_far()


live()


def release_cell(alert) -> str:
    if pd.isna(alert["release_checked_at"]):
        return "check pending"
    if pd.isna(alert["release_tag"]):
        return "no release in 7 days"
    return f"{alert['release_tag']}, {alert['hours_since_release']:.0f} h before"


def surges() -> None:
    t.section("Surge alerts", "Hours with at least 20 client IPs for a package, 3 times its 24 h average or more. "
                              "The release behind a surge is filled in about 6 hours later. Last 7 days.")
    alerts = src.rt_surge_alerts()
    if alerts is None:
        t.empty_state("Surge alerts", "rt_surge_alerts", "SL-1 speed layer")
    elif alerts.empty:
        st.success("No surges in the last 7 days.", icon=":material/check_circle:")
    else:
        st.dataframe(alerts.assign(release=alerts.apply(release_cell, axis=1)), hide_index=True, width="stretch",
                     column_order=["detected_at", "package_name", "window_count", "baseline", "factor", "release"],
                     column_config={"detected_at": st.column_config.DatetimeColumn("Hour ending", format="DD MMM HH:mm"),
                                    "package_name": "Package",
                                    "window_count": st.column_config.NumberColumn("IPs in the hour", format="%d"),
                                    "baseline": st.column_config.NumberColumn("24 h average", format="%.1f"),
                                    "factor": st.column_config.NumberColumn("Times usual", format="%.1f×"),
                                    "release": "Release behind it"})


def release_pulse() -> None:
    t.section("Release pulse", "Downloads of each package since its latest GitHub release of the last 7 days "
                               "(temporal join of the two streams, about 6 hours behind).")
    pulse = src.rt_release_pulse()
    if pulse is None:
        t.empty_state("Release pulse", "rt_release_pulse", "SL-1 speed layer")
        return
    if pulse.empty:
        st.info("No downloads after a recent release yet.", icon=":material/hourglass_empty:")
        return
    a, b, c = st.columns(3)
    a.metric("Releases being downloaded", f"{len(pulse):,}")
    b.metric("Downloads since release", f"{pulse['downloads_since'].sum():,}")
    c.metric("Of the released version", f"{pulse['new_version_downloads'].sum() / pulse['downloads_since'].sum():.0%}",
             help="The rest are older versions: the release has not reached CRAN or the mirror yet.")

    top = pulse.head(12).iloc[::-1]
    label = top["package_name"] + " " + top["release_tag"]
    fig = go.Figure()
    gap = dict(color="#ffffff", width=2)
    fig.add_bar(y=label, x=top["new_version_downloads"], name="Released version", orientation="h",
                marker=dict(color=t.BLUE, line=gap), hovertemplate="%{x:,}<extra>Released version</extra>")
    fig.add_bar(y=label, x=top["downloads_since"] - top["new_version_downloads"], name="Other versions",
                orientation="h", marker=dict(color=t.ORANGE, line=gap),
                hovertemplate="%{x:,}<extra>Other versions</extra>")
    t.style(fig, 390)
    fig.update_layout(barmode="stack", hovermode="y unified", legend_traceorder="normal")
    fig.update_xaxes(showgrid=True, gridcolor=t.GRID)
    fig.update_yaxes(showgrid=False)
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})
    st.caption(f"Counted up to {pulse['updated_at'].max():%d %b %H:%M} UTC.")
    st.dataframe(pulse, hide_index=True, width="stretch", height=300,
                 column_order=["package_name", "release_tag", "release_ts", "downloads_since", "unique_ips_since",
                               "new_version_downloads", "repo_name"],
                 column_config={"package_name": "Package", "release_tag": "Tag",
                                "release_ts": st.column_config.DatetimeColumn("Released", format="DD MMM HH:mm"),
                                "downloads_since": st.column_config.NumberColumn("Downloads since", format="%d"),
                                "unique_ips_since": st.column_config.NumberColumn("IPs", format="%d"),
                                "new_version_downloads": st.column_config.NumberColumn("Released version", format="%d"),
                                "repo_name": "Repository"})


def recent_releases() -> None:
    t.section("Recent releases", "GitHub releases on watched upstream repositories, last 48 h.")
    rel = src.rt_github_releases()
    if rel is None:
        t.empty_state("Recent releases", "rt_github_releases", "SL-1 speed layer")
    elif rel.empty:
        st.info("No releases in the last 48 hours.", icon=":material/hourglass_empty:")
    else:
        shown = rel.assign(packages=rel["packages"].map(lambda p: ", ".join(x for x in (p or []) if x)))
        st.dataframe(shown, hide_index=True, width="stretch", height=300,
                     column_order=["event_ts", "repo_name", "release_tag", "packages"],
                     column_config={"event_ts": st.column_config.DatetimeColumn("Released", format="DD MMM HH:mm"),
                                    "repo_name": "Repository", "release_tag": "Tag", "packages": "CRAN package"})


@st.fragment(run_every="60s")
def settled():
    surges()
    release_pulse()
    recent_releases()


st.divider()
settled()

t.section("Live model scores", "Heavy-client share per minute from the model loaded out of the MLflow registry.")
t.empty_state("Heavy-client share per minute", "rt_heavy_share_minute", "ML-B model + Flink inference")
