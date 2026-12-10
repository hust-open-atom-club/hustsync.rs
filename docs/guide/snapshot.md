# ZFS

Linux only. Accepts the `[zfs]` keys `enable` and `zpool`. Enabling `[zfs]` on non-Linux targets is rejected by worker config validation.

Each mirror's working directory must be a mounted ZFS dataset of its own. If the directory is missing, not a dataset root mount point, or not on ZFS, the sync does not run and the error gives the `zfs create` / `zfs set mountpoint` commands to prepare the dataset.

```toml
[zfs]
enable = true
zpool = "tank/mirrors"
```

`zpool` is the pool or parent dataset shown in operator help messages for the mirrors' datasets. With the config above, mirror `debian` expects its own ZFS dataset mounted at its working directory, such as:

```sh
zfs create tank/mirrors/debian
zfs set mountpoint=/srv/mirror/debian tank/mirrors/debian
chown hustsync /srv/mirror/debian
```

hustsync only verifies the dataset before syncing; it never creates datasets.
