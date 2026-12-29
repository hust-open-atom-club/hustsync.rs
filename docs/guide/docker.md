# Running mirrors in containers

Sync scripts with heavy dependencies can run in a container; the host only needs Docker.

## Enabling

```toml
[docker]
enable = true
volumes = ["/etc/hustsync/scripts:/scripts:ro"]
options = ["--init"]

[[mirrors]]
name = "crates"
provider = "command"
upstream = "https://crates.io/api/v1/crates"
command = "/usr/local/bin/panamax sync /mirror"
docker_image = "panamaxrs/panamax"
docker_volumes = ["/srv/mirror/crates:/mirror"]
docker_options = ["--entrypoint="]
memory_limit = "2G"
```

A mirror runs in a container only when `[docker] enable` is true and it sets `docker_image`; other mirrors run on the host as usual. Docker takes precedence over cgroups.

## How it runs

Each sync runs once as:

```text
docker run --rm -a STDOUT -a STDERR --name hustsync-job-<worker>__<mirror> -w <mirror dir> -u <uid>:<gid>
  -v <volume>... --env-file <temp env file> [-m <bytes>] <option>... <image> <command>
```

| Aspect | Detail |
|:--:|:--:|
| Volumes | `[docker] volumes`, `docker_volumes`, `exclude_file` read-only, the log directory, the log file and the mirror directory; relative paths are resolved to absolute paths and the last three use the same path on the host and in the container |
| Environment | Written to a temporary `0600` `--env-file` deleted when the run ends, so mirror secrets such as `RSYNC_PASSWORD` are neither inherited by the host `docker` CLI nor placed in its `argv`; only values with newlines (`\n` or `\r`) or trailing whitespace, or keys that are empty, start with `#`, or contain `=`, newlines, or leading/trailing whitespace fall back to `-e <KEY>=<VALUE>` (which appears in `docker run` CLI arguments) |
| User | The worker's uid and gid |
| Memory | `memory_limit` in bytes, passed to `-m` |
| Stop | `docker stop -t 2`, then the Docker client is terminated |
| Cleanup | Waits up to 10 s for `--rm` to remove the container, falling back to `docker rm -f` on timeout or active-container cancellation |

## Permissions

The worker user needs access to Docker, usually through the `docker` group. That amounts to root on the host, so enable it only on trusted workers.
