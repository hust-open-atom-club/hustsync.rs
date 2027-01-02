# Manager metrics contract

`GET /metrics` (and `/metrics/all`) on the manager port returns the Prometheus
text format (`text/plain; version=0.0.4`). Unauthenticated, like every other
manager path. Metrics are split into groups served at `/metrics/<group>`
(`mirrors`, `workers`, `syncs`, `process`); each group can be cached via
`[metrics].cache` TTLs in seconds. Counters stay in memory, while gauges are
gathered from the database and live worker probes when a group's cache expires.

Optional `[[metrics.push]]` targets (configured under `[metrics]`) push
selected groups on an interval as InfluxDB line protocol (`influx`, enabled by
default) or OTLP/HTTP protobuf (`otlp`, behind the `otlp` Cargo feature).
Blank `[metrics].instance` values are trimmed and treated as unset on both
manager and worker.

## Families

| Metric | Group | Type | Labels | Meaning |
| --- | --- | --- | --- | --- |
| `hustsync_syncs_total` | `syncs` | counter | `mirror`, `worker`, `result` | Finished sync attempts by result (`success` / `failed`). |
| `hustsync_sync_duration_seconds` | `syncs` | histogram | `worker`, `result` | Durations of finished sync attempts (1 s to 1 d buckets). |
| `hustsync_mirrors` | `mirrors` | gauge | `status` | Mirrors in the database by current status. |
| `hustsync_mirror_status` | `mirrors` | gauge | `mirror`, `worker`, `status` | 1 while this mirror on this worker is in `status`; no zero series for other statuses. |
| `hustsync_mirror_state` | `mirrors` | gauge | `mirror`, `worker` | Current status as the `SyncStatus` index: `none=0 failed=1 success=2 syncing=3 pre-syncing=4 paused=5 disabled=6`. |
| `hustsync_mirror_sync_duration_seconds` | `mirrors` | gauge | `mirror`, `worker` | Duration of the last finished sync. |
| `hustsync_mirror_last_success_timestamp_seconds` | `mirrors` | gauge | `mirror`, `worker` | Unix time of the last successful sync; absent until the first success. |
| `hustsync_mirror_next_sync_timestamp_seconds` | `mirrors` | gauge | `mirror`, `worker` | Unix time of the next scheduled sync; preserved across status reports that omit `next_scheduled`. |
| `hustsync_mirror_size_bytes` | `mirrors` | gauge | `mirror`, `worker` | Parsed mirror size in bytes when known. |
| `hustsync_mirror_failures` | `mirrors` | gauge | `mirror`, `worker` | Consecutive failed sync runs (retries within a run count once). |
| `hustsync_worker_up` | `workers` | gauge | `worker` | 1 if the worker answered the probe, 0 otherwise. |
| `hustsync_workers` | `workers` | gauge | — | Registered workers. |
| `hustsync_workers_online` | `workers` | gauge | — | Workers answering the probe. |

## Semantics and lifecycle

- `hustsync_syncs_total` counts **attempts**, not jobs: with `retry = 2` one
  failed sync increments `result="failed"` twice, and one success that needed
  retries contributes one `failed` and one `success`. Counters reset to zero
  when the manager restarts (Prometheus `increase()`/`rate()` handle the reset).
- `hustsync_sync_duration_seconds` and `hustsync_mirror_sync_duration_seconds`
  both measure from the first attempt start (`pre-syncing`, falling back to
  stored `last_started` if missing) to `last_ended`. After a manager restart
  the gauge is recovered from `last_ended - last_started` in the database.
- `hustsync_mirror_last_success_timestamp_seconds` is the database `last_update`,
  which only `Success` reports advance. Failed or interrupted runs do not
  refresh it.
- `hustsync_mirror_next_sync_timestamp_seconds` keeps the stored schedule when
  an incoming worker status report sends `ZERO_TIME`.
- A worker that dies mid-sync leaves its mirrors in their last reported status
  (often `syncing`); only `hustsync_worker_up` / `hustsync_workers_online`
  notice the outage. Alerts should include `hustsync_worker_up == 0`.
- Removing a mirror or worker drops its gauge series on the next scrape and
  prunes `attempt_starts`, `last_durations`, failure streaks, and uncounted
  `known` pairs on `flush` / `delete_worker`; `hustsync_syncs_total` and
  `hustsync_sync_duration_seconds` stay until restart and remain charged to
  their series caps.
- Series caps: tracked `(mirror, worker)` pairs across `known` (including
  retained `hustsync_syncs_total` series), `attempt_starts`, `last_durations`,
  and failure streaks are capped at 4096, and distinct `worker` labels on
  `hustsync_sync_duration_seconds` are independently capped at 4096; beyond a
  cap, new keys are ignored with a warning while already-admitted pairs and
  workers continue recording observations.

## Worker probe

Per scrape the manager contacts every registered worker URL:

- The URL must be `http`/`https` with no userinfo, query, or fragment, and a
  path of "" or "/". Resolved addresses must be neither unspecified, multicast,
  broadcast, link-local (incl. `fe80::/10`), nor the manager itself; when the
  port equals the manager's port, loopback and the manager's own address are
  also rejected.
- Hostnames resolve with a 2-second budget; **every resolved address is tried**
  (up to 4, 8 workers in flight, 6 seconds per worker), so `localhost` does not
  false-negative when the first resolved address is `::1` but the worker only
  binds `127.0.0.1`. Any HTTP response — regardless of status code — counts as
  up; no response within the timeout counts as down.
- This makes the manager an active scanner of the URLs registered through the
  unauthenticated `POST /workers`; the caps above bound the fan-out per scrape.

## Scrape example

```yaml
scrape_configs:
  - job_name: hustsync
    static_configs:
      - targets: ["manager.example:14242"]
```

Grafana dashboard 25940 ("hustsync mirror site overview") builds on these
families; `hustsync_mirror_state` is the per-mirror series its panels filter
and map to states 0–6.
