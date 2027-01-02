# Monitoring stack

`deploy/` has the configs for monitoring, and compose's `monitoring` profile brings them all up with one command:

```bash
cd deploy/compose
docker compose --profile monitoring up -d
```

Grafana is at `http://<host>:3000`, user `admin`, with the password from `GRAFANA_PASSWORD`, `admin` by default. The boards are in the hustsync folder and show data straight away.

```mermaid
flowchart LR
    manager -- "/metrics/<group>" --> prometheus[Prometheus]
    worker -- "/metrics/<group>" --> prometheus
    manager -- "/metrics/<group>" --> telegraf[Telegraf]
    worker -- "/metrics/<group>" --> telegraf
    telegraf --> influxdb[InfluxDB]
    manager -- "program logs" --> alloy[Alloy]
    worker -- "program logs" --> alloy
    logs[(sync logs)] --> alloy
    alloy --> loki[Loki]
    prometheus --> grafana[Grafana]
    loki --> grafana
    influxdb --> grafana
%%  manager, worker --/metrics/<group>--> Prometheus -------------+
%%  manager, worker --/metrics/<group>--> Telegraf --> InfluxDB --+
%%  manager, worker --program logs--> Alloy --> Loki -------------+--> Grafana
%%  sync log files -----------------> Alloy
```

## Components

| Component | Config | Role |
|:--:|:--:|:--:|
| Prometheus 3.15 | `deploy/prometheus/prometheus.yml` | Scrapes each group on its own interval: mirror state every 15 s, sync counts every 30 s, workers and processes every minute |
| Alert rules | `deploy/prometheus/rules.yml` | See below |
| Alloy 1.20 | `deploy/alloy/config.alloy` | Takes program logs pushed by serlog on port 3100; tails the sync logs under each mirror's `log_dir`, taking the mirror name from the file name; takes OTLP metrics on port 4318 and forwards them to Prometheus; reads the nginx access log and counts visitors by location |
| GeoIP database | compose's `housekeeper` service | Downloads db-ip.com's free city database on startup (non-fatal) and refreshes it monthly, CC BY 4.0 |
| Loki 3.7 | The image's own config | Stores logs |
| Telegraf 1.40 | `deploy/telegraf/telegraf.conf` | Scrapes the groups, takes pushes on port 8186 and writes to InfluxDB |
| Grafana 13.2 | `deploy/grafana/` | Data sources and boards load with the container |
| InfluxDB 3 Core | compose | Reachable only inside the compose network; one query reads at most 432 Parquet files, about five days of data, so longer ranges need `--query-file-limit` |

The manager's and the worker's `[log]` already push to Alloy with `on_fail = "ignore"`: without the `monitoring` profile, logs still go to the console and failed pushes are dropped quietly.

## Alert rules

| Rule | Condition |
|:--:|:--:|
| `HustsyncManagerDown` | Scraping the manager fails for 5 minutes |
| `HustsyncWorkerDown` | A worker does not answer for 10 minutes |
| `HustsyncMirrorFailing` | 3 failed rounds in a row |
| `HustsyncMirrorStale` | No success for two days, paused and disabled mirrors excepted, for 30 minutes |
| `HustsyncMirrorNeverSucceeded` | Never succeeded for 48 hours while active (paused and disabled mirrors excepted) |
| `HustsyncMirrorOverdue` | Not started an hour after its scheduled time, for 15 minutes |
| `HustsyncMirrorStuck` | Syncing for more than a day |

The rules have unit tests:

```bash
promtool test rules deploy/prometheus/rules.test.yml
```

To use Alertmanager, add an `alerting` section to `prometheus.yml`. For hustsync's own alert mails, see [alert.md](alert.md).

## Boards

The boards load with Grafana into the hustsync folder, refresh every 5 minutes by default and link to each other at the top.

| Board | File | Use |
|:--:|:--:|:--:|
| Overview | `hustsync.json` | The first screen shows everything; details follow below |
| Mirrors | `hustsync-mirrors.json` | Mirrors only: needs attention, overview, status, durations, sync logs |
| Operations | `hustsync-ops.json` | Operations only: alerts, workers, processes, program logs, raw `/jobs` |
| InfluxDB | `hustsync-influx.json` | For sites with only Telegraf and InfluxDB |

### Overview, first screen

Fits one 1920×1080 screen:

| Panel | Form |
|:--:|:--:|
| Title and clock | Ticks every second in the page |
| Mirrors, 24 h success rate, total size, failed, syncing, workers online | Numbers with recent trends, two rows of three |
| Status breakdown | Rounded ring with the mirror total in the middle |
| Synced in the last 24 h, concurrency in use | Two progress rings |
| Coming up | Countdown for the next 10 mirrors, ticking every second in the page; overdue ones turn red |

### Overview, further down

| Section | Panel | Form |
|:--:|:--:|:--:|
| Access | Requests, traffic, countries or regions, provinces in China | Numbers |
| | Where visitors come from | Map: provinces within China, countries or regions elsewhere; larger circles mean more visits |
| | Top sources | Bars of the top 12 places |
| | Request rate, send rate | Lines for the six places with the most requests |
| Sync activity | Syncs | One bar per 10 minutes, green for success and red for failure |
| | Size | Treemap grouped by worker; area is size |
| | Daily syncs, daily failures | Calendar heatmaps of the last 90 days |
| Mirrors | Needs attention | Table of mirrors not in success, with failures in a row and time since the last success |
| | All mirrors | Table of status, time since the last success, last success and next sync, last duration, failures in a row, size, worker, role and upstream; sortable and filterable |
| | Longest without success, most failures in 7 days | Bars |
| Status | What each mirror is doing | Timeline: grey idle, green syncing, red a failed round, yellow paused |
| Duration | Duration spread, slowest 10 | Heatmap and bars; clicking a mirror opens the mirrors board |
| | Longest 8, hourly syncs over 24 h | Lines and bars |
| Topology | Manager, workers and mirrors | Radial tree; mirrors coloured by status, offline workers red |
| Workers | Online, running, queued | State history and lines |
| Processes | CPU, memory, threads, file descriptors | Lines |
| Alerts | Firing alerts, scrapes | Table and timeline |
| Logs | Program log volume, program logs, alert events, sync logs | Bars and logs |

Program logs are pushed by hustsync through the loki sink in `[log]`; sync logs are the files hustsync writes in `log_dir`, read by Alloy.

Access data comes from the mirror site's nginx access log in `combined` format. The log goes to its own `access` volume, as the nginx image's `/var/log/nginx/access.log` is a link to stdout that Alloy cannot read. Alloy takes the visitor IP and bytes sent from each line, looks up country and province in the GeoIP database, and counts them as `hustsync_access_requests_total` and `hustsync_access_sent_bytes_total`, labelled `country`, `region` (provinces in China only) and `place` (a Chinese place name); provinces also carry their capital's `lat` and `lon` for the map. The lines themselves stay out of Loki, as a busy site writes millions a day.

### InfluxDB

Data comes from what Telegraf writes to InfluxDB, queried with InfluxQL: overview numbers, all mirrors, status, status breakdown, syncs, the largest mirrors and concurrency.

### Plugins

| Plugin | Used for |
|:--:|:--:|
| `marcusolsson-treemap-panel` | Size |
| `volkovlabs-echarts-panel` | Status breakdown, progress rings, topology |
| `marcusolsson-dynamictext-panel` | Title clock, coming up |
| `tim012432-calendarheatmap-panel` | Daily syncs, daily failures |
| `yesoreyeram-infinity-datasource` | Raw `/jobs` on the operations board |

Compose installs them through `GF_PLUGINS_PREINSTALL_SYNC`; every other panel is built in. When importing into another Grafana, install the plugins first, then pick your own Prometheus, Loki or InfluxDB at the top.

## Without compose

| Component | What to do |
|:--:|:--:|
| Prometheus | Change the `targets` in `prometheus.yml` |
| Grafana | Import the JSON in `deploy/grafana/dashboards/` and install the plugins above |
| Alloy | Replace `/var/log/hustsync` in `config.alloy` with the worker's `log_dir` and `/var/log/access/access.log` with the site's access log; put the GeoIP database in `/etc/alloy/geoip/`, have Prometheus scrape Alloy on port 12345, and set `PROMETHEUS_REMOTE_WRITE_URL` / `LOKI_PUSH_URL` (or edit the endpoints in `config.alloy`) |
| Telegraf | Change `urls` and the output |
