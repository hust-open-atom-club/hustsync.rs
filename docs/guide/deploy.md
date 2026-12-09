# Deployment

```mermaid
flowchart LR
    user["browser"] --> nginx
    nginx -- "/status.json" --> manager["manager :14242"]
    nginx -- "other pages" --> web["hust-mirrors"]
    worker["worker :6000"] -- "register, report status" --> manager
    manager -- "start, stop and other commands" --> worker
    ctl["hustsynctl"] --> manager
%%  browser -> nginx -+- /status.json -> manager :14242 <- hustsynctl
%%                    +- other pages --> hust-mirrors
%%  worker :6000 --register, report status--> manager
%%  manager --start, stop and other commands--> worker
```

## systemd

`deploy/systemd/` has unit files for the manager and the worker: the binary goes in `/usr/bin/hustsync`, configs in `/etc/hustsync/`, and both run as the `hustsync` user.

```bash
useradd --system --user-group hustsync
install -m 755 target/release/hustsync target/release/hustsynctl /usr/bin/
install -d -m 755 /etc/hustsync
install -d -o hustsync -g hustsync /var/lib/hustsync /srv/mirror /var/log/hustsync
install -m 644 docs/example/manager.conf docs/example/worker.conf /etc/hustsync/
install -m 644 deploy/systemd/hustsync-*.service /etc/systemd/system/
```

Edit `/etc/hustsync/worker.conf` before starting the service: set a non-empty `[global] name` and `[[mirrors]] name` (the example leaves them empty; empty mirror names are rejected by the manager, empty `[global] name` breaks per-worker status/control routes, and an empty rsync `upstream` is rejected at startup), set a real `upstream` (must end with `/` for `rsync`), and verify `mirror_dir` and `log_dir` (which default to `/srv/mirror` and `/var/log/hustsync` in the example) point to paths owned by `hustsync`. Then enable both units:

```bash
systemctl enable --now hustsync-manager hustsync-worker
```

`systemctl reload hustsync-worker` rereads the mirror list, as `hustsynctl reload -w <worker>` does.

## docker compose

`deploy/compose/` brings up the whole set: manager, worker, the mirror site front end and nginx.

```bash
cd deploy/compose
docker compose up -d --build
```

Open `http://<host>:8080/syncing-status/` to see the mirrors in `worker.toml`. After editing `worker.toml`, run `docker compose restart worker`. Mirror data lives in the `data` volume and nginx serves it directly; the manager database lives in the `db` volume. Change the port with `HTTP_PORT=18080 docker compose up -d`.

`web` is built from source fetched from GitHub. If git cannot reach it, download the source archive, unpack it locally and point `build.context` at it in an override file.

## Front end

The mirror site front end, [hust-mirrors](https://github.com/hust-open-atom-club/hust-mirrors), reads status from `/status.json`, which nginx forwards to the manager's `/jobs`:

```nginx
location = /status.json {
    proxy_pass http://127.0.0.1:14242/jobs;
}
```

A mirror that has never synced reports `last_update` as `0001-01-01`, shown as N/A, as with tunasync.

## Keeping tunasync scripts

`hustsynctl` accepts flags before or after the subcommand and covers the core `tunasynctl` control commands, though CLI flags, JSON fields, and `--format` templates have documented differences (see [Compatibility](../COMPATIBILITY.md)). For scripts that only rely on compatible subcommands and lowercase Tera template keys (such as `{{name}}` rather than `{{.Name}}`), a link is enough:

```bash
ln -s /usr/bin/hustsynctl /usr/bin/tunasynctl
```

The compose image already has this link.

## Migrating from tunasync

| Item | What to do |
|:--:|:--:|
| Manager | Set `files.db_type` to `redb` and point `files.db_file` at a new writable file (keep the old Bolt file; Bolt data is not migrated and status fills in on the workers' next reports) |
| Worker config | Reuse the supported keys listed in [configs.md](configs.md); disable or remove `[cgroup] enable = true` (rejected by startup validation until cgroup support lands) and remove any unknown or unsupported keys (rejected by strict loading). Parsed-but-unused fields (such as `memory_limit` without cgroup support) have no runtime effect |
| Sync scripts | `TUNASYNC_*` variables are still provided |

During parallel migration on the same host, give the hustsync manager a distinct `server.addr`/`server.port`, point the hustsync worker's `manager.api_base`/`api_base_list` at it, and set distinct `global.mirror_dir` (plus any per-mirror `mirror_dir`), `global.log_dir`, and `server.listen_port` so the two stacks never share ports or mirror trees. Compare both `/jobs` before switching.
