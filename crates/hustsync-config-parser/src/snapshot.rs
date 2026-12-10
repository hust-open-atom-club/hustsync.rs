//! `[zfs]` and `[btrfs_snapshot]`, with the same keys as tunasync.

use std::{
    collections::HashMap,
    path::{Component, Path, PathBuf},
};

use serde::Deserialize;

use crate::{ConfigError, MirrorConfig, WorkerConfig};

/// `[zfs]`: every mirror's working directory must be a ZFS dataset of its own.
#[derive(Debug, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct WorkerZfsConfig {
    pub enable: Option<bool>,
    /// The pool or parent dataset the mirrors' datasets live under.
    pub zpool: Option<String>,
}

/// `[btrfs_snapshot]`: working directories are Btrfs subvolumes, snapshotted after each successful sync.
#[derive(Debug, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct WorkerBtrfsSnapshotConfig {
    pub enable: Option<bool>,
    /// The directory holding one snapshot per mirror, named after it, unless the mirror sets `snapshot_path`.
    pub snapshot_path: Option<String>,
}

impl WorkerConfig {
    /// The pool named by an enabled `[zfs]`.
    pub fn zpool(&self) -> Option<&str> {
        self.zfs
            .as_ref()
            .filter(|z| z.enable == Some(true))
            .and_then(|z| z.zpool.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Where an enabled `[btrfs_snapshot]` puts this mirror's snapshot.
    pub fn snapshot_path(&self, mirror: &MirrorConfig) -> Option<PathBuf> {
        let btrfs = self
            .btrfs_snapshot
            .as_ref()
            .filter(|b| b.enable == Some(true))?;
        mirror
            .snapshot_path
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                let dir = btrfs
                    .snapshot_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|p| !p.is_empty())?;
                let name = mirror
                    .name
                    .as_deref()
                    .map(str::trim)
                    .filter(|n| !n.is_empty())?;
                Some(PathBuf::from(dir).join(name))
            })
    }
}

/// Returns the hidden sibling subvolume path used to stage an atomic Btrfs swap for `snapshot`.
pub fn btrfs_staging_path(snapshot: &Path) -> Option<PathBuf> {
    let norm = normalize_snapshot_path(snapshot);
    let Some(Component::Normal(name)) = norm.components().next_back() else {
        return None;
    };
    if name.is_empty() {
        return None;
    }
    let mut staged = std::ffi::OsString::with_capacity(name.len() + 5);
    staged.push(".");
    staged.push(name);
    staged.push(".new");
    Some(norm.with_file_name(staged))
}

fn is_reserved_btrfs_staging_name(name: &std::ffi::OsStr) -> bool {
    let bytes = name.as_encoded_bytes();
    bytes.starts_with(b".") && bytes.ends_with(b".new")
}

fn normalize_snapshot_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !matches!(out.components().next_back(), Some(Component::Normal(_))) {
                    out.push(comp);
                } else {
                    out.pop();
                }
            }
            other => out.push(other),
        }
    }
    out
}

pub(crate) fn validate(cfg: &WorkerConfig) -> Result<(), ConfigError> {
    validate_for_target(cfg, cfg!(target_os = "linux"))
}

fn validate_for_target(cfg: &WorkerConfig, is_linux: bool) -> Result<(), ConfigError> {
    let zfs_on = cfg.zfs.as_ref().is_some_and(|z| z.enable == Some(true));
    let btrfs_on = cfg
        .btrfs_snapshot
        .as_ref()
        .is_some_and(|b| b.enable == Some(true));
    if zfs_on && btrfs_on {
        return Err(ConfigError::InvalidValue {
            field: "btrfs_snapshot.enable".into(),
            reason: "cannot enable both `[zfs]` and `[btrfs_snapshot]`".into(),
        });
    }
    if zfs_on {
        if !is_linux {
            return Err(ConfigError::UnsupportedField {
                field: "zfs.enable".into(),
                tracked_in: "Linux-only ZFS dataset verification hook",
            });
        }
        if cfg.zpool().is_none() {
            return Err(ConfigError::InvalidValue {
                field: "zfs.zpool".into(),
                reason: "name the pool or parent dataset the mirrors' datasets go under".into(),
            });
        }
    }
    if btrfs_on {
        if !is_linux {
            return Err(ConfigError::UnsupportedField {
                field: "btrfs_snapshot.enable".into(),
                tracked_in: "Linux-only Btrfs snapshot verification and publishing hook",
            });
        }
        let mut seen: HashMap<PathBuf, (String, bool)> = HashMap::new();
        for (idx, m) in cfg.mirrors.iter().flatten().enumerate() {
            let label = m.name.clone().unwrap_or_else(|| format!("mirrors[{idx}]"));
            let Some(snap) = cfg.snapshot_path(m) else {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.snapshot_path"),
                    reason: "set it here or under `[btrfs_snapshot]`".into(),
                });
            };
            let norm = normalize_snapshot_path(&snap);
            let Some(staging) = btrfs_staging_path(&norm) else {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.snapshot_path"),
                    reason: format!(
                        "snapshot_path `{}` must name a snapshot entry",
                        snap.display()
                    ),
                });
            };
            if norm.file_name().is_some_and(is_reserved_btrfs_staging_name) {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.snapshot_path"),
                    reason: format!(
                        "snapshot_path `{}` uses reserved Btrfs staging pattern `.<name>.new`",
                        snap.display()
                    ),
                });
            }
            if let Some((prev, is_staging)) = seen.get(&norm) {
                let reason = if *is_staging {
                    format!(
                        "snapshot_path `{}` collides with staging path for `{prev}`",
                        snap.display()
                    )
                } else {
                    format!(
                        "duplicate snapshot_path `{}` already used by `{prev}`",
                        snap.display()
                    )
                };
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.snapshot_path"),
                    reason,
                });
            }
            if let Some((prev, _)) = seen.get(&staging) {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.snapshot_path"),
                    reason: format!(
                        "staging path `{}` for snapshot_path `{}` conflicts with `{prev}`",
                        staging.display(),
                        snap.display()
                    ),
                });
            }
            seen.insert(norm, (label.clone(), false));
            seen.insert(staging, (label, true));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::validate_for_target;
    use crate::{ConfigError, WorkerConfig, flatten_mirrors, validate_worker_config};

    type Res = Result<(), Box<dyn std::error::Error>>;

    fn parse(text: &str) -> Result<WorkerConfig, toml::de::Error> {
        let mut cfg: WorkerConfig = toml::from_str(text)?;
        cfg.mirrors = cfg.mirrors.map(flatten_mirrors);
        Ok(cfg)
    }

    const BTRFS: &str = r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"

[[mirrors]]
name = "elvish"
snapshot_path = "/data/publish/elvish"
"#;

    #[test]
    fn snapshots_go_under_the_global_path_unless_a_mirror_names_its_own() -> Res {
        let cfg = parse(BTRFS)?;
        validate_for_target(&cfg, true)?;
        #[cfg(target_os = "linux")]
        validate_worker_config(&cfg)?;
        let m = cfg.mirrors.as_deref().ok_or("no mirrors")?;
        assert_eq!(
            cfg.snapshot_path(&m[0]).as_deref(),
            Some(Path::new("/srv/publish/debian"))
        );
        assert_eq!(
            cfg.snapshot_path(&m[1]).as_deref(),
            Some(Path::new("/data/publish/elvish"))
        );
        Ok(())
    }

    #[test]
    fn disabled_means_no_snapshot() -> Res {
        let cfg = parse(&BTRFS.replace("enable = true", "enable = false"))?;
        validate_worker_config(&cfg)?;
        let m = cfg.mirrors.as_deref().ok_or("no mirrors")?;
        assert_eq!(cfg.snapshot_path(&m[1]), None);
        Ok(())
    }

    #[test]
    fn every_mirror_needs_somewhere_to_snapshot() -> Res {
        let cfg = parse(&BTRFS.replace("snapshot_path = \"/srv/publish\"\n", ""))?;
        let err = validate_for_target(&cfg, true).err().ok_or("must fail")?;
        assert!(
            err.to_string().contains("mirrors.debian.snapshot_path"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn rejects_duplicate_effective_snapshot_paths() -> Res {
        let explicit = parse(
            r#"
[btrfs_snapshot]
enable = true

[[mirrors]]
name = "m1"
snapshot_path = "/srv/publish/shared"

[[mirrors]]
name = "m2"
snapshot_path = "/srv/publish/./shared/"
"#,
        )?;
        let err = validate_for_target(&explicit, true)
            .err()
            .ok_or("duplicate explicit snapshot_path must fail")?;
        assert!(
            err.to_string().contains("mirrors.m2.snapshot_path"),
            "{err}"
        );

        let collided = parse(
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"

[[mirrors]]
name = "debian-mirror"
snapshot_path = "/srv/publish/debian"
"#,
        )?;
        let err = validate_for_target(&collided, true)
            .err()
            .ok_or("collision with default global snapshot_path must fail")?;
        assert!(
            err.to_string()
                .contains("mirrors.debian-mirror.snapshot_path"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn rejects_reserved_btrfs_staging_paths_and_nameless_roots() -> Res {
        let dot_new_name = parse(
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"

[[mirrors]]
name = ".debian.new"
"#,
        )?;
        let err = validate_for_target(&dot_new_name, true)
            .err()
            .ok_or("mirror named .debian.new must fail")?;
        assert!(
            err.to_string()
                .contains("mirrors..debian.new.snapshot_path"),
            "{err}"
        );

        let before_debian = parse(
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "hijack"
snapshot_path = "/srv/publish/.debian.new/"

[[mirrors]]
name = "debian"
"#,
        )?;
        let err = validate_for_target(&before_debian, true)
            .err()
            .ok_or("staging path declared before target mirror must fail")?;
        assert!(
            err.to_string().contains("mirrors.hijack.snapshot_path"),
            "{err}"
        );

        let root_path = parse(
            r#"
[btrfs_snapshot]
enable = true

[[mirrors]]
name = "root"
snapshot_path = "/"
"#,
        )?;
        assert!(validate_for_target(&root_path, true).is_err());

        let allowed = parse(
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "foo.new"
"#,
        )?;
        validate_for_target(&allowed, true)?;
        Ok(())
    }

    #[test]
    fn btrfs_rejected_on_non_linux() -> Res {
        let cfg = parse(BTRFS)?;
        let err = validate_for_target(&cfg, false)
            .err()
            .ok_or("non-linux must fail")?;
        assert!(
            matches!(err, ConfigError::UnsupportedField { ref field, .. } if field == "btrfs_snapshot.enable"),
            "{err}"
        );
        #[cfg(not(target_os = "linux"))]
        {
            let host_err = validate_worker_config(&cfg)
                .err()
                .ok_or("host non-linux must fail")?;
            assert!(
                matches!(host_err, ConfigError::UnsupportedField { ref field, .. } if field == "btrfs_snapshot.enable"),
                "{host_err}"
            );
        }
        Ok(())
    }

    #[test]
    fn children_do_not_share_a_snapshot() -> Res {
        let cfg = parse(
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "pypi"
snapshot_path = "/srv/pypi"

[[mirrors.mirrors]]
name = "pypi-simple"
"#,
        )?;
        let child = &cfg.mirrors.as_deref().ok_or("no mirrors")?[0];
        assert_eq!(
            cfg.snapshot_path(child).as_deref(),
            Some(Path::new("/srv/publish/pypi-simple"))
        );
        Ok(())
    }

    #[test]
    fn zfs_needs_a_pool_on_linux() -> Res {
        for toml_str in [
            "[zfs]\nenable = true\n",
            "[zfs]\nenable = true\nzpool = \"\"\n",
            "[zfs]\nenable = true\nzpool = \"   \"\n",
        ] {
            let cfg: WorkerConfig = toml::from_str(toml_str)?;
            let err = validate_for_target(&cfg, true).err().ok_or("must fail")?;
            assert!(err.to_string().contains("zfs.zpool"), "{err}");
        }

        let cfg: WorkerConfig = toml::from_str("[zfs]\nenable = true\nzpool = \"tank/m\"\n")?;
        validate_for_target(&cfg, true)?;
        #[cfg(target_os = "linux")]
        validate_worker_config(&cfg)?;
        assert_eq!(cfg.zpool(), Some("tank/m"));
        Ok(())
    }

    #[test]
    fn zfs_rejected_on_non_linux() -> Res {
        let cfg: WorkerConfig = toml::from_str("[zfs]\nenable = true\nzpool = \"tank/m\"\n")?;
        let err = validate_for_target(&cfg, false)
            .err()
            .ok_or("non-linux must fail")?;
        assert!(
            matches!(err, ConfigError::UnsupportedField { ref field, .. } if field == "zfs.enable"),
            "{err}"
        );
        #[cfg(not(target_os = "linux"))]
        {
            let host_err = validate_worker_config(&cfg)
                .err()
                .ok_or("host non-linux must fail")?;
            assert!(
                matches!(host_err, ConfigError::UnsupportedField { ref field, .. } if field == "zfs.enable"),
                "{host_err}"
            );
        }
        Ok(())
    }

    #[test]
    fn disabled_zfs_allowed_everywhere() -> Res {
        for toml_str in [
            "[zfs]\nenable = false\n",
            "[zfs]\nzpool = \"tank\"\n",
            "[zfs]\nenable = false\nzpool = \"tank\"\n",
        ] {
            let cfg: WorkerConfig = toml::from_str(toml_str)?;
            validate_worker_config(&cfg)?;
            assert_eq!(cfg.zpool(), None);
        }
        Ok(())
    }

    #[test]
    fn rejects_simultaneous_zfs_and_btrfs() -> Res {
        let cfg: WorkerConfig = toml::from_str(
            "[zfs]\nenable = true\nzpool = \"tank/m\"\n[btrfs_snapshot]\nenable = true\nsnapshot_path = \"/srv/snap\"\n",
        )?;
        let err = validate_for_target(&cfg, true).err().ok_or("must fail")?;
        assert!(err.to_string().contains("btrfs_snapshot.enable"), "{err}");
        Ok(())
    }
}
