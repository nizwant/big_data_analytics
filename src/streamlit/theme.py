"""Colours, chart styling and small UI helpers shared by every page."""

import plotly.graph_objects as go
import streamlit as st

# Categorical slots, always assigned in this order (validated palette; first three are
# safe together on any chart form).
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, INK_2 = "#191919", "#666666"
GRID, AXIS = "#e7e7e7", "#c2c2c2"
SEQ = ["#cce3fd", "#84b9f3", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]

STATUS = {"good": "#0aac23", "warning": "#fbb315", "serious": "#f18a59", "critical": "#dc3c3d"}

PLATFORM_COLORS = {"Source": BLUE, "Windows": ORANGE, "macOS": AQUA}


def style(fig: go.Figure, height: int = 320, legend: bool = True) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=8, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="#ffffff",
        font=dict(family='system-ui, -apple-system, "Segoe UI", sans-serif', color=INK, size=13),
        hovermode="x unified",
        hoverlabel=dict(bgcolor="#ffffff", bordercolor=AXIS, font_color=INK),
        showlegend=legend,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, font_color=INK_2, title_text=""),
    )
    fig.update_xaxes(showgrid=False, linecolor=AXIS, tickfont_color=INK_2, title_font_color=INK_2, title_text="")
    fig.update_yaxes(gridcolor=GRID, zeroline=False, linecolor=AXIS, tickfont_color=INK_2,
                     title_font_color=INK_2, rangemode="tozero")
    return fig


def chart(fig: go.Figure, height: int = 320, legend: bool = True) -> None:
    # topojsonURL: world map served from static/, so maps work without internet access.
    base = st.get_option("server.baseUrlPath").strip("/")
    static = f"/{base}/app/static/" if base else "/app/static/"
    st.plotly_chart(style(fig, height, legend), width="stretch",
                    config={"displayModeBar": False, "topojsonURL": static})


def header(title: str, question: str) -> None:
    st.title(title)
    st.caption(question)


def section(title: str, note: str | None = None) -> None:
    st.subheader(title)
    if note:
        st.caption(note)


def empty_state(what: str, table: str, task: str) -> None:
    """Shown where the source table does not exist yet; never fake numbers."""
    st.info(f"**{what}** appears here once `{table}` is filled. Waiting on: **{task}**.", icon=":material/hourglass_empty:")


def demo_badge(text: str) -> None:
    st.caption(f":material/science: Demo: {text}")


def fmt_int(n: float) -> str:
    return f"{n:,.0f}"


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1000:
            return f"{n:,.1f} {unit}"
        n /= 1000
    return f"{n:,.1f} PB"
