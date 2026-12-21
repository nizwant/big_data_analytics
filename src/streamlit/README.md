# Dashboard (Streamlit)

The user-facing view of the project: the three deliverables of Milestone 1 (real-time demand, version
adoption and lag, mirror health) plus a page on geography and networks. It reads **only Cassandra**
(keyspace `cran_analytics`) and keeps no state. Every element reads one table; an element whose table
does not exist yet shows which task fills it instead of a number.

| Page | Question | Tables |
|---|---|---|
| Overview | How busy is the mirror, what is downloaded? Complete days only | `batch_daily_downloads`, `batch_top_packages`, `batch_package_daily_downloads` (one package at a time) |
| Real-time demand | What is happening right now? (refresh 10 s) | `rt_mirror_minute`, `rt_top_packages`, `rt_surge_alerts`, `rt_release_pulse`, `rt_github_releases`, `rt_heavy_share_minute` |
| Geography & networks | Where from; cloud or consumer networks? | `batch_location_daily_downloads`, `batch_network_daily_downloads` |
| Mirror health | Errors, load forecast, heavy clients, data quality | `batch_mirror_daily_requests`, `batch_mirror_hourly`, `batch_load_forecast`, `batch_heavy_clients_daily`, `batch_data_quality`, `batch_model_runs` |
| Version adoption | How fast is a release picked up? | `batch_release_lag`, `batch_package_version_daily`, `batch_package_daily_downloads` |

To stay responsive the pages send the browser a summary, not every row: the map draws one bubble per 2° square
(all downloads kept), the package selectors list the 1,000 most downloaded (any other name can be typed), and the
concentration curve is drawn at about 300 ranks.

Tables that exist (`deploy/cassandra_init.sh`): nine `batch_*` tables filled daily by Spark and five `rt_*` tables
filled by the Flink speed layer. Still missing, with their elements showing which task fills them:
`batch_heavy_clients_daily`, `batch_model_runs`, `rt_client_scores` and `rt_heavy_share_minute` (ML-B),
`batch_load_forecast` (BL-A) and `batch_package_activity` (BL-F), see `BACKLOG.md`.
Requirements, analytics per page, and the keys and columns of every table: [REQUIREMENTS.md](REQUIREMENTS.md).

## Run

In the stack (port 8501, `BIND_ADDRESS` like the other UIs):

```bash
docker compose up -d dashboard
```

`DASHBOARD_BASE_PATH` serves it under a path prefix (empty: at the root). The env files of the VMs set it,
because the k8s ingress publishes them as `https://bigcran.mi2.ai/main/dashboard` (main) and
`https://bigcran.mi2.ai/stage/dashboard` (stage). The login is added by the ingress; the app has none of its own
([deploy/README.md](../../deploy/README.md), "Public addresses"). The compose healthcheck and the health service
follow the prefix. In the app, a URL must not start at the root without the prefix: see `chart()` in `theme.py`.

Locally, from this folder:

```bash
pip install -r requirements.txt
streamlit run app.py                              # sample data
CASSANDRA_HOSTS=localhost streamlit run app.py    # the dev stack's Cassandra
```

| Variable | Default | Meaning |
|---|---|---|
| `CASSANDRA_HOSTS` | (empty) | Comma-separated hosts; empty means sample data |
| `CASSANDRA_PORT` | `9042` | |
| `CASSANDRA_KEYSPACE` | `cran_analytics` | |
| `DASHBOARD_SOURCE` | (empty) | `sample` forces the sample data even with Cassandra |
| `DASHBOARD_NOW` | (empty) | ISO time (UTC) the dashboard treats as now, to view replayed or old data as if it were live |
| `SAMPLE_LOG` | `example_data/cran_logs_1h.txt` | Sample log for the sample source |

## Sample data

Without Cassandra (or when it is unreachable) the app runs on `example_data/cran_logs_1h.txt`. Real
values of that hour: request mix, packages, platforms, status codes, per-minute counts (replayed on the
real-time page so the newest minute is "now"), the heavy-client label of `src/spark/jobs/heavy_clients.py`,
and the share of archived versions. Synthesised from it, and marked *Demo* on the page: multi-day history,
countries, cities, networks and the forecast (a seasonal-naive baseline).

## Files

- `app.py`: navigation, sidebar (period, source, freshness), demo banner
- `data.py`: data access, `CassandraSource` and `SampleSource` with the same methods
- `theme.py`: colours, chart style, empty states
- `views/`: one file per page
- `static/world_110m.json`: world map for Plotly (from `sane-topojson`), so maps work without internet access
- `tests/`: `pytest` (from this folder)

IP geolocation by [DB-IP](https://db-ip.com), CC BY 4.0: the attribution is shown on the geography page.
