import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import data
import theme as t

# The tables count distinct addresses per day, so a sum over the period counts an address once per day it was seen.
IP_SUM_LABEL = "Client IPs (daily sum)"
IP_SUM_HELP = "Distinct addresses of each day, added up: an address seen on 14 days counts 14 times."

src = data.get_source()
start, end = st.session_state["range"]

t.header("Geography & networks",
         "Where do downloads come from, and how much of it is cloud or CI rather than people?")
if src.is_demo:
    t.demo_badge("countries, cities and networks are synthesised; the sample log has no GeoIP lookup. "
                 "Real values come from batch_location_daily_downloads and batch_network_daily_downloads.")

loc = src.location_daily(start, end)
net = src.network_daily(start, end)
if loc is None or loc.empty:
    t.empty_state("Downloads by location", "batch_location_daily_downloads",
                  "run of the Spark job geo_daily_downloads")
    st.stop()

# Unknown countries ("ZZ") have no name, and a grouping would drop their rows.
loc = loc.assign(country_name=loc["country_name"].fillna("Unknown"))
country = (loc.groupby(["country_iso", "country_name"])
           .agg(downloads=("downloads", "sum"), unique_ips=("unique_ips", "sum"),
                failed=("failed_requests", "sum"))
           .reset_index().sort_values("downloads", ascending=False))
total = country["downloads"].sum()
pl = country.loc[country["country_iso"] == "PL", "downloads"].sum()
known = country[country["country_iso"] != "ZZ"]

cloud_share = None
if net is not None and not net.empty:
    net["is_cloud"] = net["asn"].isin(data.CLOUD_ASNS)
    cloud_share = net.loc[net["is_cloud"], "downloads"].sum() / max(net["downloads"].sum(), 1)

c1, c2, c3, c4 = st.columns(4)
c1.metric("Downloads in period", t.fmt_int(total))
c2.metric("From Poland", f"{pl / max(total, 1):.1%}")
c3.metric("Countries", t.fmt_int(len(known)))
c4.metric("From cloud / hosting networks", "–" if cloud_share is None else f"{cloud_share:.1%}")

left, right = st.columns([3, 2])
with left:
    t.section("Downloads by city", f"Bubble area = downloads in the period. Cities in the same {data.MAP_CELL_DEG}° "
                                   "square of the map share a bubble.")
    bubbles = data.map_bubbles(loc)
    fig = go.Figure(go.Scattergeo(
        lon=bubbles["longitude"], lat=bubbles["latitude"], text=bubbles["label"], customdata=bubbles["downloads"],
        marker=dict(size=bubbles["downloads"], sizemode="area",
                    sizeref=2 * bubbles["downloads"].max() / 45 ** 2, sizemin=3,
                    color=t.BLUE, opacity=0.7, line=dict(color="#ffffff", width=1)),
        hovertemplate="%{text}<br>%{customdata:,} downloads<extra></extra>"))
    fig.update_geos(projection_type="natural earth", showcountries=True, countrycolor="#d9d9d9",
                    showcoastlines=False, landcolor="#f2f2f2", showocean=False, showframe=False,
                    lataxis_range=[-50, 75])
    fig.update_layout(hovermode="closest")
    t.chart(fig, 400, legend=False)
with right:
    t.section("Top countries")
    top_c = known.head(12).iloc[::-1]
    fig = go.Figure(go.Bar(x=top_c["downloads"], y=top_c["country_name"], orientation="h",
                           marker_color=[t.ORANGE if c == "PL" else t.BLUE for c in top_c["country_iso"]],
                           hovertemplate="%{y}: %{x:,}<extra></extra>"))
    fig.update_layout(hovermode="closest", bargap=0.35)
    t.chart(fig, 400, legend=False)
    st.caption("Poland highlighted in orange.")

a, b = st.columns(2)
with a:
    t.section("Poland by city")
    plc = (loc[loc["country_iso"] == "PL"].groupby(["region", "city"])
           .agg(downloads=("downloads", "sum"), unique_ips=("unique_ips", "sum"))
           .reset_index().sort_values("downloads", ascending=False))
    plc["share_of_pl"] = plc["downloads"] / max(plc["downloads"].sum(), 1)
    st.dataframe(plc, hide_index=True, width="stretch",
                 column_config={"region": "Region", "city": "City",
                                "downloads": st.column_config.NumberColumn("Downloads", format="%d"),
                                "unique_ips": st.column_config.NumberColumn(IP_SUM_LABEL, format="%d", help=IP_SUM_HELP),
                                "share_of_pl": st.column_config.ProgressColumn("Share of PL", format="percent",
                                                                               min_value=0, max_value=1)})
with b:
    t.section("Cloud vs consumer networks per day",
              "Share of downloads from cloud and hosting ASNs (CI runners, crawlers) vs ISPs.")
    if net is None or net.empty:
        t.empty_state("Network split", "batch_network_daily_downloads", "run of geo_daily_downloads")
    else:
        split = (net.assign(kind=net["is_cloud"].map({True: "Cloud / hosting", False: "ISP / other"}))
                 .groupby(["day", "kind"])["downloads"].sum().unstack(fill_value=0))
        split = split.div(split.sum(axis=1), axis=0)
        split.index = pd.to_datetime(split.index)
        fig = go.Figure()
        for kind, color in [("Cloud / hosting", t.ORANGE), ("ISP / other", t.BLUE)]:
            fig.add_scatter(x=split.index, y=split[kind], name=kind, stackgroup="one", mode="lines",
                            line=dict(width=0.5, color=color), hovertemplate="%{y:.1%}<extra>" + kind + "</extra>")
        fig.update_yaxes(tickformat=".0%", range=[0, 1])
        t.chart(fig, 300)

if net is not None and not net.empty:
    t.section("Top networks (ASN)", "Many downloads per IP and day point to heavy clients, not to many people.")
    by_net = (net.groupby(["asn", "as_org", "is_cloud"])
              .agg(downloads=("downloads", "sum"), unique_ips=("unique_ips", "sum"))
              .reset_index().sort_values("downloads", ascending=False).head(15))
    by_net["per_ip_day"] = by_net["downloads"] / by_net["unique_ips"].clip(lower=1)
    by_net["share"] = by_net["downloads"] / max(net["downloads"].sum(), 1)
    by_net["is_cloud"] = by_net["is_cloud"].map({True: "Cloud / hosting", False: "ISP / other"})
    st.dataframe(by_net, hide_index=True, width="stretch",
                 column_config={"asn": st.column_config.NumberColumn("ASN", format="AS%d"),
                                "as_org": "Organisation", "is_cloud": "Type",
                                "downloads": st.column_config.NumberColumn("Downloads", format="%d"),
                                "unique_ips": st.column_config.NumberColumn(IP_SUM_LABEL, format="%d", help=IP_SUM_HELP),
                                "per_ip_day": st.column_config.NumberColumn("Per IP and day", format="%.1f"),
                                "share": st.column_config.ProgressColumn("Share", format="percent",
                                                                         min_value=0, max_value=float(by_net["share"].max()))})

st.caption("IP geolocation by [DB-IP](https://db-ip.com), licensed under CC BY 4.0.")
