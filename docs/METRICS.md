# Manager metrics contract

`GET /metrics` on the manager port returns the Prometheus text format
(`text/plain; version=0.0.4`). Unauthenticated, like every other manager path.
The endpoint is rebuilt on every scrape: counters stay in memory, gauges are
recomputed from the database and from live worker probes.

## Families

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `hustsync_syncs_total` | counter | `mirror`, `worker`, `result` | Finished sync attempts by result (`success` / `failed`). |
| `hustsync_mirrors` | gauge | `status` | Mirrors in the database by current status. |
| `hustsync_mirror_status` | gauge | `mirror`, `worker`, `status` | 1 while this mirror on this worker is in `status`; no zero series for other statuses. |
| `hustsync_mirror_state` | gauge | `mirror`, `worker` | Current status as the `SyncStatus` index: `none=0 failed=1 success=2 syncing=3 pre-syncing=4 paused=5 disabled=6`. |
| `hustsync_mirror_sync_duration_seconds` | gauge | `mirror`, `worker` | Duration of the last finished sync. |
| `hustsync_mirror_last_success_timestamp_seconds` | gauge | `mirror`, `worker` | Unix time of the last successful sync; absent until the first success. |
| `hustsync_worker_up` | gauge | `worker` | 1 if the worker answered the probe, 0 otherwise. |
| `hustsync_workers` | gauge | — | Registered workers. |
| `hustsync_workers_online` | gauge | — | Workers answering the probe. |

## Semantics and lifecycle

- `hustsync_syncs_total` counts **attempts**, not jobs: with `retry = 2` one
  failed sync increments `result="failed"` twice, and one success that needed
  retries contributes one `failed` and one `success`. Counters reset to zero
  when the manager restarts (Prometheus `increase()`/`rate()` handle the reset).
- `hustsync_mirror_sync_duration_seconds` comes from the last completed report;
  while a sync is running it keeps the previous value. After a manager restart
  the value is recovered from `last_ended - last_started` in the database.
- `hustsync_mirror_last_success_timestamp_seconds` is the database `last_update`,
  which only `Success` reports advance. Failed or interrupted runs do not
  refresh it.
- A worker that dies mid-sync leaves its mirrors in their last reported status
  (often `syncing`); only `hustsync_worker_up` / `hustsync_workers_online`
  notice the outage. Alerts should include `hustsync_worker_up == 0`.
- Removing a mirror or worker drops its gauge series on the next scrape, but
  its `hustsync_syncs_total` series stays until the manager restarts.
- Series caps: new `(mirror, worker)` pairs are counted up to 4096; beyond that
  the counter ignores new pairs and logs a warning until the manager restarts.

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
