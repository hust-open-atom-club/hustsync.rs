//! `[zfs]` and `[btrfs_snapshot]`, with the same keys as tunasync.

use std::path::{Component, Path, PathBuf};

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

    /// Validates `mirrors` against this worker's active snapshot settings (used on mirror reloads).
    pub fn validate_snapshot_mirrors(&self, mirrors: &[MirrorConfig]) -> Result<(), ConfigError> {
        if self
            .btrfs_snapshot
            .as_ref()
            .is_some_and(|b| b.enable == Some(true))
        {
            let base_dir = std::env::current_dir().unwrap_or_default();
            validate_btrfs_mirrors(self, mirrors, &base_dir)?;
        }
        Ok(())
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
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                None | Some(Component::ParentDir | Component::CurDir) => {
                    out.push(comp);
                }
            },
            other => out.push(other),
        }
    }
    out
}

/// Resolves a Btrfs snapshot or working-directory path against `base_dir` and normalizes `.`/`..`.
pub fn resolve_btrfs_path(path: &Path, base_dir: &Path) -> PathBuf {
    if path.is_absolute() {
        normalize_snapshot_path(path)
    } else if !base_dir.as_os_str().is_empty() {
        normalize_snapshot_path(&base_dir.join(path))
    } else {
        normalize_snapshot_path(path)
    }
}

/// Returns whether two normalized paths are equal or one is an ancestor of the other.
pub fn btrfs_paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

fn expand_tilde(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return format!("{}/{}", home.trim_end_matches('/'), rest);
    }
    path.to_owned()
}

fn effective_working_dir(cfg: &WorkerConfig, mirror: &MirrorConfig, name: &str) -> PathBuf {
    if let Some(ref explicit) = mirror.mirror_dir {
        PathBuf::from(expand_tilde(&explicit.replace("{{.Name}}", name)))
    } else {
        let base_raw = cfg
            .global
            .as_ref()
            .and_then(|g| g.mirror_dir.as_deref())
            .unwrap_or("/tmp/hustsync");
        let mut p = PathBuf::from(expand_tilde(base_raw));
        let sub = mirror.mirror_subdir.as_deref().unwrap_or("");
        if !sub.is_empty() {
            p.push(sub);
        }
        p.push(name);
        p
    }
}

pub(crate) fn validate(cfg: &WorkerConfig) -> Result<(), ConfigError> {
    validate_for_target(cfg, cfg!(target_os = "linux"))
}

fn validate_for_target(cfg: &WorkerConfig, is_linux: bool) -> Result<(), ConfigError> {
    let base_dir = std::env::current_dir().unwrap_or_default();
    validate_for_target_with_base(cfg, is_linux, &base_dir)
}

fn validate_for_target_with_base(
    cfg: &WorkerConfig,
    is_linux: bool,
    base_dir: &Path,
) -> Result<(), ConfigError> {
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
        validate_btrfs(cfg, base_dir)?;
    }
    Ok(())
}

fn validate_btrfs(cfg: &WorkerConfig, base_dir: &Path) -> Result<(), ConfigError> {
    validate_btrfs_mirrors(cfg, cfg.mirrors.as_deref().unwrap_or(&[]), base_dir)
}

struct MirrorBtrfsPaths {
    label: String,
    snap: PathBuf,
    staging: PathBuf,
    working_dir: PathBuf,
}

fn validate_btrfs_mirrors(
    cfg: &WorkerConfig,
    mirrors: &[MirrorConfig],
    base_dir: &Path,
) -> Result<(), ConfigError> {
    let mut seen: Vec<(PathBuf, String, bool)> = Vec::new();
    let mut resolved: Vec<MirrorBtrfsPaths> = Vec::with_capacity(mirrors.len());
    for (idx, m) in mirrors.iter().enumerate() {
        let name = m.name.as_deref().unwrap_or("");
        let label = m.name.clone().unwrap_or_else(|| format!("mirrors[{idx}]"));
        let field = format!("mirrors.{label}.snapshot_path");
        let Some(snap) = cfg.snapshot_path(m) else {
            return Err(ConfigError::InvalidValue {
                field,
                reason: "set it here or under `[btrfs_snapshot]`".into(),
            });
        };
        let norm = resolve_btrfs_path(&snap, base_dir);
        let Some(staging) = btrfs_staging_path(&norm) else {
            return Err(ConfigError::InvalidValue {
                field,
                reason: format!(
                    "snapshot_path `{}` must name a snapshot entry",
                    snap.display()
                ),
            });
        };
        if norm.file_name().is_some_and(is_reserved_btrfs_staging_name) {
            return Err(ConfigError::InvalidValue {
                field,
                reason: format!(
                    "snapshot_path `{}` uses reserved Btrfs staging pattern `.<name>.new`",
                    snap.display()
                ),
            });
        }
        check_snapshot_collision(&field, &snap, &norm, &staging, &seen)?;
        seen.push((norm.clone(), label.clone(), false));
        seen.push((staging.clone(), label.clone(), true));
        let working_dir = resolve_btrfs_path(&effective_working_dir(cfg, m, name), base_dir);
        resolved.push(MirrorBtrfsPaths {
            label,
            snap: norm,
            staging,
            working_dir,
        });
    }
    check_working_dir_overlaps(&resolved)
}

fn check_snapshot_collision(
    field: &str,
    snap: &Path,
    norm: &Path,
    staging: &Path,
    seen: &[(PathBuf, String, bool)],
) -> Result<(), ConfigError> {
    for (prev_path, prev_label, prev_is_staging) in seen {
        let kind = if *prev_is_staging {
            "staging path"
        } else {
            "snapshot_path"
        };
        if norm == prev_path {
            let reason = if *prev_is_staging {
                format!(
                    "snapshot_path `{}` collides with staging path for `{prev_label}`",
                    snap.display()
                )
            } else {
                format!(
                    "duplicate snapshot_path `{}` already used by `{prev_label}`",
                    snap.display()
                )
            };
            return Err(ConfigError::InvalidValue {
                field: field.into(),
                reason,
            });
        }
        if btrfs_paths_overlap(norm, prev_path) {
            return Err(ConfigError::InvalidValue {
                field: field.into(),
                reason: format!(
                    "snapshot_path `{}` overlaps {kind} `{}` for `{prev_label}`",
                    snap.display(),
                    prev_path.display()
                ),
            });
        }
        if btrfs_paths_overlap(staging, prev_path) {
            return Err(ConfigError::InvalidValue {
                field: field.into(),
                reason: format!(
                    "staging path `{}` for snapshot_path `{}` overlaps {kind} `{}` for `{prev_label}`",
                    staging.display(),
                    snap.display(),
                    prev_path.display()
                ),
            });
        }
    }
    Ok(())
}

fn check_working_dir_overlaps(mirrors: &[MirrorBtrfsPaths]) -> Result<(), ConfigError> {
    for w in mirrors {
        for s in mirrors {
            if btrfs_paths_overlap(&w.working_dir, &s.snap) {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{}.mirror_dir", w.label),
                    reason: format!(
                        "working directory `{}` overlaps snapshot_path `{}` for `{}`",
                        w.working_dir.display(),
                        s.snap.display(),
                        s.label
                    ),
                });
            }
            if btrfs_paths_overlap(&w.working_dir, &s.staging) {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{}.mirror_dir", w.label),
                    reason: format!(
                        "working directory `{}` overlaps staging path `{}` for `{}`",
                        w.working_dir.display(),
                        s.staging.display(),
                        s.label
                    ),
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{validate_for_target, validate_for_target_with_base};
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

    #[test]
    fn rejects_relative_and_absolute_snapshot_collision() -> Res {
        let base = Path::new("/srv");
        for toml_str in [
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "publish"

[[mirrors]]
name = "a"

[[mirrors]]
name = "b"
snapshot_path = "/srv/publish/a"
"#,
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "publish/../publish"

[[mirrors]]
name = "a"

[[mirrors]]
name = "b"
snapshot_path = "/srv/publish/a"
"#,
        ] {
            let cfg = parse(toml_str)?;
            let err = validate_for_target_with_base(&cfg, true, base)
                .err()
                .ok_or("relative and absolute collision must fail")?;
            assert!(err.to_string().contains("duplicate snapshot_path"), "{err}");
        }
        Ok(())
    }

    #[test]
    fn rejects_nested_ancestor_and_descendant_snapshot_paths() -> Res {
        let base = Path::new("/srv");
        for toml_str in [
            r#"
[btrfs_snapshot]
enable = true

[[mirrors]]
name = "a"
snapshot_path = "/srv/publish/a"

[[mirrors]]
name = "b"
snapshot_path = "/srv/publish/a/b"
"#,
            r#"
[btrfs_snapshot]
enable = true

[[mirrors]]
name = "b"
snapshot_path = "/srv/publish/a/b"

[[mirrors]]
name = "a"
snapshot_path = "/srv/publish/a"
"#,
            r#"
[btrfs_snapshot]
enable = true

[[mirrors]]
name = "a"
snapshot_path = "/srv/publish/a"

[[mirrors]]
name = "b"
snapshot_path = "/srv/publish/.a.new/b"
"#,
        ] {
            let cfg = parse(toml_str)?;
            let err = validate_for_target_with_base(&cfg, true, base)
                .err()
                .ok_or("nested snapshot paths must fail")?;
            assert!(err.to_string().contains("overlaps"), "{err}");
        }

        let sibling = parse(
            r#"
[btrfs_snapshot]
enable = true

[[mirrors]]
name = "a"
snapshot_path = "/srv/publish/a"

[[mirrors]]
name = "ab"
snapshot_path = "/srv/publish/ab"
"#,
        )?;
        validate_for_target_with_base(&sibling, true, base)?;
        Ok(())
    }

    #[test]
    fn rejects_working_dir_overlapping_snapshot_or_staging() -> Res {
        let base = Path::new("/srv");
        for toml_str in [
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "/srv/publish/.debian.new"
"#,
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "/srv/publish/debian"
"#,
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "/srv/publish"
"#,
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "/srv/sync/debian"

[[mirrors]]
name = "other"
mirror_dir = "/srv/publish/.debian.new"
"#,
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "/srv/sync/debian"

[[mirrors]]
name = "other"
mirror_dir = "/srv/publish/debian/sub"
"#,
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "publish/.debian.new"
"#,
        ] {
            let cfg = parse(toml_str)?;
            let err = validate_for_target_with_base(&cfg, true, base)
                .err()
                .ok_or("overlapping working directory must fail")?;
            assert!(err.to_string().contains("overlaps"), "{err}");
        }

        let disjoint = parse(
            r#"
[btrfs_snapshot]
enable = true
snapshot_path = "/srv/publish"

[[mirrors]]
name = "debian"
mirror_dir = "/srv/sync/debian"
"#,
        )?;
        validate_for_target_with_base(&disjoint, true, base)?;
        Ok(())
    }
}
