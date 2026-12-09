#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use serde::{Deserialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
};
use thiserror::Error;
use tracing::warn;

mod alert;
mod mem;
mod snapshot;

pub use alert::AlertConfig;
pub use croner::Cron;
pub use mem::MemBytes;
pub use snapshot::{
    WorkerBtrfsSnapshotConfig, WorkerZfsConfig, btrfs_paths_overlap, btrfs_staging_path,
    resolve_btrfs_path,
};
/// Typed error returned by every public entry-point in this crate.
///
/// Variants carry enough context for callers to produce actionable
/// diagnostics without inspecting the inner message string.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Low-level I/O failure (missing file, permission denied, …).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// TOML deserialisation error (syntax / schema mismatch).
    #[error("TOML parse error: {0}")]
    Toml(#[from] toml::de::Error),

    /// A field present in Track-B (Go tunasynctl) but not yet supported.
    /// `tracked_in` names the issue / spec section where support is planned.
    #[error("unsupported field `{field}` (tracked in: {tracked_in})")]
    UnsupportedField {
        field: String,
        tracked_in: &'static str,
    },

    /// A field was present but its value is semantically invalid.
    #[error("invalid value for `{field}`: {reason}")]
    InvalidValue { field: String, reason: String },

    /// A required field was absent from the config file.
    #[error("missing required field: {0}")]
    MissingRequired(String),

    /// An I/O error tied to a specific path (used by the semantic-validation
    /// pass when it must stat or open a referenced path).
    #[error("could not read path `{path}`: {source}")]
    PathRead {
        path: PathBuf,
        source: std::io::Error,
    },
}

// ─── Load options ─────────────────────────────────────────────────────────────

/// Options controlling how a config file is loaded.
///
/// Callers (CLI / daemon startup) construct this and pass it into
/// [`parse_config_with_options`]. The parser never reads env or argv.
#[derive(Debug, Default)]
pub struct ConfigLoadOptions {
    /// When `true`, unknown fields produce a `WARN` log and are ignored
    /// rather than causing a hard parse error.  This is useful for
    /// operators who run a mixed fleet where some workers carry Track-B
    /// fields not yet supported by this build.
    pub allow_unsupported_fields: bool,
}

// ─── Structs ──────────────────────────────────────────────────────────────────

#[derive(Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ManagerConfig {
    pub server: ManagerServerConfig,
    pub files: ManagerFileConfig,
    pub debug: bool,
    /// More log sinks for serlog, beside the console or `--log-file` one.
    #[serde(default)]
    pub log: Option<toml::Table>,
    /// `[metrics]` as written, for the metrics code to read.
    #[serde(default)]
    pub metrics: Option<toml::Table>,
    #[serde(default)]
    pub alert: Option<AlertConfig>,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ManagerServerConfig {
    pub addr: String,
    pub port: u16,
    pub ssl_cert: String,
    pub ssl_key: String,
}

impl Default for ManagerServerConfig {
    fn default() -> Self {
        ManagerServerConfig {
            addr: "127.0.0.1".into(),
            port: 14242,
            ssl_cert: "".into(),
            ssl_key: "".into(),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ManagerFileConfig {
    #[serde(default)]
    pub status_file: String,
    pub db_type: String,
    pub db_file: String,
    pub ca_cert: String,
}

impl Default for ManagerFileConfig {
    fn default() -> Self {
        ManagerFileConfig {
            status_file: "".into(),
            db_type: "redb".into(),
            db_file: "/var/lib/hustsync/manager.db".into(),
            ca_cert: "".into(),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    pub global: Option<WorkerGlobalConfig>,
    pub manager: Option<WorkerManagerConfig>,
    pub cgroup: Option<WorkerCgroupConfig>,
    pub docker: Option<WorkerDockerConfig>,
    pub zfs: Option<WorkerZfsConfig>,
    pub btrfs_snapshot: Option<WorkerBtrfsSnapshotConfig>,
    pub server: Option<WorkerServerConfig>,
    pub mirrors: Option<Vec<MirrorConfig>>,
    pub include: Option<IncludeConfig>,
    /// More log sinks for serlog, beside the console or `--log-file` one.
    pub log: Option<toml::Table>,
    /// `[metrics]` as written, for the metrics code to read.
    pub metrics: Option<toml::Table>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig {
            global: Some(WorkerGlobalConfig::default()),
            manager: Some(WorkerManagerConfig::default()),
            cgroup: Some(WorkerCgroupConfig::default()),
            docker: None,
            zfs: None,
            btrfs_snapshot: None,
            server: Some(WorkerServerConfig::default()),
            mirrors: Some(vec![MirrorConfig::default()]),
            include: None,
            log: None,
            metrics: None,
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkerGlobalConfig {
    #[serde(flatten)]
    pub retry: Option<RetryStrategy>,
    #[serde(flatten)]
    pub exec_on_status: Option<ExecOnStatus>,
    pub name: Option<String>,
    pub log_dir: Option<String>,
    pub mirror_dir: Option<String>,
    pub concurrent: Option<u32>,
    pub log_retention: Option<usize>,
    pub log_gzip: Option<bool>,
    pub rsync_options: Option<Vec<String>>,
    pub dangerous_global_success_exit_codes: Option<Vec<i32>>,
    pub dangerous_global_rsync_success_exit_codes: Option<Vec<i32>>,
}

impl Default for WorkerGlobalConfig {
    fn default() -> Self {
        WorkerGlobalConfig {
            retry: Some(RetryStrategy {
                retry: None,
                timeout: None,
                interval: Some(120),
            }),
            exec_on_status: Some(ExecOnStatus {
                exec_on_success: None,
                exec_on_failure: None,
            }),
            name: Some("".into()),
            log_dir: Some("/var/log/hustsync/{{.Name}}".into()),
            mirror_dir: Some("/srv/mirror".into()),
            concurrent: Some(10),
            log_retention: Some(10),
            log_gzip: None,
            rsync_options: None,
            dangerous_global_success_exit_codes: None,
            dangerous_global_rsync_success_exit_codes: None,
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkerManagerConfig {
    pub api_base: Option<String>,
    /// List of manager API base URLs for HA deployments. When set and
    /// non-empty, this takes precedence over `api_base`. Write operations
    /// (register, status push, schedule push) broadcast to every entry;
    /// read operations use only the first entry.
    pub api_base_list: Option<Vec<String>>,
    pub token: Option<String>,
    pub ca_cert: Option<String>,
    /// Seconds between re-registrations, so the manager and the worker's alerts notice a lost link; 0 or unset sends none.
    pub heartbeat: Option<u64>,
}

impl Default for WorkerManagerConfig {
    fn default() -> Self {
        WorkerManagerConfig {
            api_base: Some("http://localhost:14242".into()),
            api_base_list: None,
            token: Some("".into()),
            ca_cert: Some("".into()),
            heartbeat: None,
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkerCgroupConfig {
    pub enable: Option<bool>,
    pub base_path: Option<String>,
    pub group: Option<String>,
}

impl Default for WorkerCgroupConfig {
    fn default() -> Self {
        WorkerCgroupConfig {
            enable: Some(false),
            base_path: Some("/sys/fs/cgroup".into()),
            group: None,
        }
    }
}

/// `[docker]`: runs mirrors that set `docker_image` inside containers.
#[derive(Debug, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct WorkerDockerConfig {
    pub enable: Option<bool>,
    pub volumes: Option<Vec<String>>,
    pub options: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkerServerConfig {
    pub hostname: Option<String>,
    pub listen_addr: Option<String>,
    pub listen_port: Option<u16>,
    pub ssl_cert: Option<String>,
    pub ssl_key: Option<String>,
}

impl Default for WorkerServerConfig {
    fn default() -> Self {
        WorkerServerConfig {
            hostname: Some("localhost".into()),
            listen_addr: Some("127.0.0.1".into()),
            listen_port: Some(6000),
            ssl_cert: Some("".into()),
            ssl_key: Some("".into()),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
#[serde(deny_unknown_fields)]
pub struct MirrorConfig {
    #[serde(flatten)]
    pub retry: Option<RetryStrategy>,
    #[serde(flatten)]
    pub exec_on_status: Option<ExecOnStatus>,
    #[serde(flatten)]
    pub exec_on_status_extra: Option<ExecOnStatusExtra>,
    pub name: Option<String>,
    pub provider: Option<String>,
    pub upstream: Option<String>,
    pub use_ipv6: Option<bool>,
    pub use_ipv4: Option<bool>,
    pub mirror_dir: Option<String>,
    pub mirror_subdir: Option<String>,
    pub mirror_type: Option<String>,
    pub log_dir: Option<String>,
    pub log_retention: Option<usize>,
    pub log_gzip: Option<bool>,
    pub env: Option<HashMap<String, String>>,
    pub role: Option<String>,
    pub command: Option<String>,
    pub fail_on_match: Option<String>,
    pub size_pattern: Option<String>,
    pub exclude_file: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub rsync_no_timeout: Option<bool>,
    pub rsync_timeout: Option<u32>,
    pub rsync_options: Option<Vec<String>>,
    pub rsync_override: Option<Vec<String>>,
    pub rsync_override_only: Option<bool>,
    pub stage1_profile: Option<String>,
    pub cron: Option<Cron>,
    pub memory_limit: Option<MemBytes>,
    pub docker_image: Option<String>,
    pub docker_volumes: Option<Vec<String>>,
    pub docker_options: Option<Vec<String>>,
    /// Where `[btrfs_snapshot]` puts this mirror's snapshot; not inherited, as children sharing it would overwrite each other.
    pub snapshot_path: Option<String>,
    pub fpsync_options: Option<Vec<String>>,
    pub lsyncd_options: Option<Vec<String>>,
    pub ftpsync_conf: Option<Vec<String>>,
    pub success_exit_codes: Option<Vec<i32>>,
    pub rsync_success_exit_codes: Option<Vec<i32>>,
    /// Nested child mirrors. Children inherit unset fields from this parent.
    /// After loading, `flatten_mirrors` converts the tree to a flat list and
    /// clears this field on every emitted mirror.
    #[serde(default)]
    pub mirrors: Option<Vec<MirrorConfig>>,
}

impl Default for MirrorConfig {
    fn default() -> Self {
        MirrorConfig {
            retry: Some(RetryStrategy {
                retry: None,
                timeout: None,
                interval: None,
            }),
            exec_on_status: Some(ExecOnStatus {
                exec_on_success: None,
                exec_on_failure: None,
            }),
            exec_on_status_extra: Some(ExecOnStatusExtra {
                exec_on_success_extra: None,
                exec_on_failure_extra: None,
            }),
            name: Some("".into()),
            provider: Some("rsync".into()),
            upstream: Some("".into()),
            use_ipv6: Some(false),
            use_ipv4: None,
            mirror_dir: None,
            mirror_subdir: None,
            mirror_type: None,
            log_dir: None,
            log_retention: None,
            log_gzip: None,
            env: None,
            role: None,
            command: None,
            fail_on_match: None,
            size_pattern: None,
            exclude_file: None,
            username: None,
            password: None,
            rsync_no_timeout: None,
            rsync_timeout: None,
            rsync_options: None,
            rsync_override: None,
            rsync_override_only: None,
            stage1_profile: None,
            cron: None,
            memory_limit: None,
            docker_image: None,
            docker_volumes: None,
            docker_options: None,
            snapshot_path: None,
            fpsync_options: None,
            lsyncd_options: None,
            ftpsync_conf: None,
            success_exit_codes: None,
            rsync_success_exit_codes: None,
            mirrors: None,
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
pub struct RetryStrategy {
    pub retry: Option<u32>,
    pub timeout: Option<u32>,
    pub interval: Option<u32>,
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
pub struct ExecOnStatus {
    pub exec_on_success: Option<Vec<String>>,
    pub exec_on_failure: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, PartialEq, Clone)]
pub struct ExecOnStatusExtra {
    pub exec_on_success_extra: Option<Vec<String>>,
    pub exec_on_failure_extra: Option<Vec<String>>,
}

/// Corresponds to the `[include]` section of a worker config file.
#[derive(Debug, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct IncludeConfig {
    /// Glob pattern for additional mirror fragment files to load.
    /// Each matched file must be valid TOML containing a `[[mirrors]]` array.
    pub include_mirrors: Option<String>,
}

// ─── Lenient (allow-unsupported) fallback structs ─────────────────────────────
//
// These mirror the strict public structs but drop `deny_unknown_fields` so
// they absorb unknown keys without error.  They are only used when
// `ConfigLoadOptions::allow_unsupported_fields` is set.  Each field is
// `Option<…>` so partial configs parse cleanly; conversion to the strict
// type copies the values verbatim.

#[derive(Deserialize)]
struct LenientZfsConfig {
    enable: Option<bool>,
    zpool: Option<String>,
}

impl From<LenientZfsConfig> for WorkerZfsConfig {
    fn from(l: LenientZfsConfig) -> Self {
        Self {
            enable: l.enable,
            zpool: l.zpool,
        }
    }
}

#[derive(Deserialize)]
struct LenientBtrfsSnapshotConfig {
    enable: Option<bool>,
    snapshot_path: Option<String>,
}

impl From<LenientBtrfsSnapshotConfig> for WorkerBtrfsSnapshotConfig {
    fn from(l: LenientBtrfsSnapshotConfig) -> Self {
        Self {
            enable: l.enable,
            snapshot_path: l.snapshot_path,
        }
    }
}

#[derive(Deserialize)]
struct LenientWorkerConfig {
    global: Option<WorkerGlobalConfig>,
    manager: Option<WorkerManagerConfig>,
    cgroup: Option<WorkerCgroupConfig>,
    docker: Option<WorkerDockerConfig>,
    zfs: Option<LenientZfsConfig>,
    btrfs_snapshot: Option<LenientBtrfsSnapshotConfig>,
    server: Option<WorkerServerConfig>,
    mirrors: Option<Vec<LenientMirrorConfig>>,
    include: Option<IncludeConfig>,
    log: Option<toml::Table>,
    metrics: Option<toml::Table>,
}

// Mirrors LenientWorkerConfig but without deny_unknown_fields so it absorbs
// operator-defined Track-B keys without erroring.
#[derive(Deserialize)]
struct LenientMirrorConfig {
    #[serde(flatten)]
    retry: Option<RetryStrategy>,
    #[serde(flatten)]
    exec_on_status: Option<ExecOnStatus>,
    #[serde(flatten)]
    exec_on_status_extra: Option<ExecOnStatusExtra>,
    name: Option<String>,
    provider: Option<String>,
    upstream: Option<String>,
    use_ipv6: Option<bool>,
    use_ipv4: Option<bool>,
    mirror_dir: Option<String>,
    mirror_subdir: Option<String>,
    mirror_type: Option<String>,
    log_dir: Option<String>,
    log_retention: Option<usize>,
    log_gzip: Option<bool>,
    env: Option<HashMap<String, String>>,
    role: Option<String>,
    command: Option<String>,
    fail_on_match: Option<String>,
    size_pattern: Option<String>,
    exclude_file: Option<String>,
    username: Option<String>,
    password: Option<String>,
    rsync_no_timeout: Option<bool>,
    rsync_timeout: Option<u32>,
    rsync_options: Option<Vec<String>>,
    rsync_override: Option<Vec<String>>,
    rsync_override_only: Option<bool>,
    stage1_profile: Option<String>,
    cron: Option<Cron>,
    memory_limit: Option<MemBytes>,
    docker_image: Option<String>,
    docker_volumes: Option<Vec<String>>,
    docker_options: Option<Vec<String>>,
    snapshot_path: Option<String>,
    fpsync_options: Option<Vec<String>>,
    lsyncd_options: Option<Vec<String>>,
    ftpsync_conf: Option<Vec<String>>,
    success_exit_codes: Option<Vec<i32>>,
    rsync_success_exit_codes: Option<Vec<i32>>,
    #[serde(default)]
    mirrors: Option<Vec<LenientMirrorConfig>>,
}

impl From<LenientMirrorConfig> for MirrorConfig {
    fn from(l: LenientMirrorConfig) -> Self {
        MirrorConfig {
            retry: l.retry,
            exec_on_status: l.exec_on_status,
            exec_on_status_extra: l.exec_on_status_extra,
            name: l.name,
            provider: l.provider,
            upstream: l.upstream,
            use_ipv6: l.use_ipv6,
            use_ipv4: l.use_ipv4,
            mirror_dir: l.mirror_dir,
            mirror_subdir: l.mirror_subdir,
            mirror_type: l.mirror_type,
            log_dir: l.log_dir,
            log_retention: l.log_retention,
            log_gzip: l.log_gzip,
            env: l.env,
            role: l.role,
            command: l.command,
            fail_on_match: l.fail_on_match,
            size_pattern: l.size_pattern,
            exclude_file: l.exclude_file,
            username: l.username,
            password: l.password,
            rsync_no_timeout: l.rsync_no_timeout,
            rsync_timeout: l.rsync_timeout,
            rsync_options: l.rsync_options,
            rsync_override: l.rsync_override,
            rsync_override_only: l.rsync_override_only,
            stage1_profile: l.stage1_profile,
            cron: l.cron,
            memory_limit: l.memory_limit,
            docker_image: l.docker_image,
            docker_volumes: l.docker_volumes,
            docker_options: l.docker_options,
            snapshot_path: l.snapshot_path,
            fpsync_options: l.fpsync_options,
            lsyncd_options: l.lsyncd_options,
            ftpsync_conf: l.ftpsync_conf,
            success_exit_codes: l.success_exit_codes,
            rsync_success_exit_codes: l.rsync_success_exit_codes,
            mirrors: l
                .mirrors
                .map(|mv| mv.into_iter().map(MirrorConfig::from).collect()),
        }
    }
}

impl From<LenientWorkerConfig> for WorkerConfig {
    fn from(l: LenientWorkerConfig) -> Self {
        WorkerConfig {
            global: l.global,
            manager: l.manager,
            cgroup: l.cgroup,
            docker: l.docker,
            zfs: l.zfs.map(WorkerZfsConfig::from),
            btrfs_snapshot: l.btrfs_snapshot.map(WorkerBtrfsSnapshotConfig::from),
            server: l.server,
            mirrors: l
                .mirrors
                .map(|mv| mv.into_iter().map(MirrorConfig::from).collect()),
            include: l.include,
            log: l.log,
            metrics: l.metrics,
        }
    }
}

/// Fragment format used when loading included mirror files via
/// `[include] include_mirrors`.  Each file must have a top-level
/// `[[mirrors]]` array.
#[derive(Deserialize)]
struct MirrorFragment {
    mirrors: Vec<MirrorConfig>,
}

// ─── Public API ───────────────────────────────────────────────────────────────

/// Read and deserialise a TOML config file from `path`.
///
/// Errors are typed — callers should match on `ConfigError` variants rather
/// than formatting the message for logic decisions.
pub fn parse_config<T>(path: impl AsRef<Path>) -> Result<T, ConfigError>
where
    T: DeserializeOwned,
{
    parse_config_with_options(path, &ConfigLoadOptions::default())
}

/// Like [`parse_config`], retaining a [`ConfigLoadOptions`] argument for API compatibility.
///
/// This generic entry-point currently ignores `opts` and always parses strictly.
/// Use [`load_worker_config`] for worker-specific leniency and include loading.
pub fn parse_config_with_options<T>(
    path: impl AsRef<Path>,
    opts: &ConfigLoadOptions,
) -> Result<T, ConfigError>
where
    T: DeserializeOwned,
{
    let canonical = fs::canonicalize(path.as_ref())?;
    let content = fs::read_to_string(&canonical)?;
    let config: T = toml::from_str(&content)?;
    let _ = opts; // strict path does not need opts; WorkerConfig uses its own entry-point
    Ok(config)
}

/// Load a [`WorkerConfig`] from `path`, optionally allowing unsupported
/// fields, and resolve any `[include] include_mirrors` glob pattern.
///
/// This is the preferred entry-point when loading worker configs at daemon
/// startup.  `parse_config`/`parse_config_with_options` remain available for
/// generic deserialization.
pub fn load_worker_config(
    path: impl AsRef<Path>,
    opts: &ConfigLoadOptions,
) -> Result<WorkerConfig, ConfigError> {
    let canonical = fs::canonicalize(path.as_ref())?;
    let content = fs::read_to_string(&canonical)?;

    let mut cfg: WorkerConfig = if opts.allow_unsupported_fields {
        match toml::from_str::<WorkerConfig>(&content) {
            Ok(c) => c,
            Err(strict_err) => {
                // Check whether it looks like an unknown-field error before
                // falling back — if it is something else (syntax error, type
                // mismatch) the lenient path won't help either and we should
                // surface the original error.
                let msg = strict_err.to_string();
                if msg.contains("unknown field") || msg.contains("unexpected key") {
                    warn!(
                        file = %canonical.display(),
                        "config contains unsupported fields — loading in lenient mode; \
                         unsupported keys are ignored"
                    );
                    let lenient: LenientWorkerConfig =
                        toml::from_str(&content).map_err(ConfigError::Toml)?;
                    WorkerConfig::from(lenient)
                } else {
                    return Err(ConfigError::Toml(strict_err));
                }
            }
        }
    } else {
        toml::from_str(&content)?
    };

    // Resolve include_mirrors if set.
    if let Some(include) = cfg.include.as_ref()
        && let Some(pattern) = include.include_mirrors.clone()
    {
        cfg.mirrors = Some(load_included_mirrors(
            &pattern,
            cfg.mirrors.unwrap_or_default(),
        )?);
        // Clear the include section so downstream callers do not need to
        // re-check it — the mirrors list is already fully materialised.
        cfg.include = None;
    }

    // Expand any nested [[mirrors.mirrors]] children into a flat list.
    // Leaf-only mirrors with no children pass through unchanged.
    if let Some(mirrors) = cfg.mirrors.take() {
        cfg.mirrors = Some(flatten_mirrors(mirrors));
    }

    Ok(cfg)
}

// ─── Mirror-tree flattening ───────────────────────────────────────────────────

/// Flatten a potentially-nested mirror list into a flat list of leaf mirrors.
///
/// Each mirror may contain a `[[mirrors.mirrors]]` array of children.
/// Children inherit every unset `Option` field from their parent (Go's
/// `mergo.Merge` with override semantics).  After flattening:
/// - Only leaf nodes (mirrors with no children) appear in the result.
/// - Every emitted mirror has `mirrors = None`.
/// - `name` is never inherited — each leaf keeps its own value.
pub fn flatten_mirrors(mirrors: Vec<MirrorConfig>) -> Vec<MirrorConfig> {
    let mut result = Vec::new();
    for mirror in mirrors {
        flatten_recursive(None, mirror, &mut result);
    }
    result
}

fn flatten_recursive(
    parent: Option<&MirrorConfig>,
    mut mirror: MirrorConfig,
    out: &mut Vec<MirrorConfig>,
) {
    // Take children out before merging so we don't inherit them downward.
    let children = mirror.mirrors.take();

    // Fill in any unset Option fields from the parent.
    if let Some(p) = parent {
        merge_from_parent(&mut mirror, p);
    }

    match children {
        Some(kids) if !kids.is_empty() => {
            // Interior node — recurse into children; this node is not emitted.
            for child in kids {
                flatten_recursive(Some(&mirror), child, out);
            }
        }
        _ => {
            // Leaf node — emit.
            mirror.mirrors = None;
            out.push(mirror);
        }
    }
}

macro_rules! inherit {
    ($child:expr, $parent:expr, $($field:ident),+ $(,)?) => {
        $(
            if $child.$field.is_none() {
                $child.$field = $parent.$field.clone();
            }
        )+
    };
}

fn merge_retry(child: &mut MirrorConfig, parent: &MirrorConfig) {
    if let Some(p) = &parent.retry {
        let c = child.retry.get_or_insert(RetryStrategy {
            retry: None,
            timeout: None,
            interval: None,
        });
        if c.retry.is_none() {
            c.retry = p.retry;
        }
        if c.timeout.is_none() {
            c.timeout = p.timeout;
        }
        if c.interval.is_none() {
            c.interval = p.interval;
        }
    }
}

fn merge_exec_on_status(child: &mut MirrorConfig, parent: &MirrorConfig) {
    if let Some(p) = &parent.exec_on_status {
        let c = child.exec_on_status.get_or_insert(ExecOnStatus {
            exec_on_success: None,
            exec_on_failure: None,
        });
        if c.exec_on_success.is_none() {
            c.exec_on_success = p.exec_on_success.clone();
        }
        if c.exec_on_failure.is_none() {
            c.exec_on_failure = p.exec_on_failure.clone();
        }
    }
}

fn merge_exec_on_status_extra(child: &mut MirrorConfig, parent: &MirrorConfig) {
    if let Some(p) = &parent.exec_on_status_extra {
        let c = child.exec_on_status_extra.get_or_insert(ExecOnStatusExtra {
            exec_on_success_extra: None,
            exec_on_failure_extra: None,
        });
        if c.exec_on_success_extra.is_none() {
            c.exec_on_success_extra = p.exec_on_success_extra.clone();
        }
        if c.exec_on_failure_extra.is_none() {
            c.exec_on_failure_extra = p.exec_on_failure_extra.clone();
        }
    }
}

/// Copy unset fields from `parent` into `child`.
///
/// `name` and `mirrors` are intentionally excluded: each mirror owns its name,
/// and `mirrors` (children) was already taken before this call.
///
/// The flattened sub-structs (`retry`, `exec_on_status`, `exec_on_status_extra`)
/// are handled field-by-field because serde's flatten deserialization always
/// produces `Some(T { all_none })` even when none of T's keys appear in the
/// TOML, so a simple `is_none()` guard would never fire on the child.
#[allow(clippy::cognitive_complexity)]
fn merge_from_parent(child: &mut MirrorConfig, parent: &MirrorConfig) {
    let child_set_interval = child.retry.as_ref().and_then(|r| r.interval).is_some();
    // Merge flattened sub-struct fields individually; see note in the doc
    // comment above for why a simple is_none() guard won't work here.
    merge_retry(child, parent);
    merge_exec_on_status(child, parent);
    merge_exec_on_status_extra(child, parent);

    inherit!(
        child,
        parent,
        provider,
        upstream,
        use_ipv6,
        use_ipv4,
        mirror_dir,
        mirror_subdir,
        mirror_type,
        log_dir,
        log_retention,
        log_gzip,
        env,
        role,
        command,
        fail_on_match,
        size_pattern,
        exclude_file,
        username,
        password,
        rsync_no_timeout,
        rsync_timeout,
        rsync_options,
        rsync_override,
        rsync_override_only,
        stage1_profile,
        memory_limit,
        docker_image,
        docker_volumes,
        docker_options,
        fpsync_options,
        lsyncd_options,
        ftpsync_conf,
        success_exit_codes,
        rsync_success_exit_codes,
    );
    if child.cron.is_none() && !child_set_interval {
        child.cron = parent.cron.clone();
    }
}

/// Expand `pattern` via glob, parse each matched file as a `MirrorFragment`,
/// and return `base_mirrors` extended with every mirror found.
fn load_included_mirrors(
    pattern: &str,
    mut base_mirrors: Vec<MirrorConfig>,
) -> Result<Vec<MirrorConfig>, ConfigError> {
    if pattern.is_empty() {
        return Ok(base_mirrors);
    }

    let paths = glob::glob(pattern).map_err(|e| ConfigError::InvalidValue {
        field: "include.include_mirrors".into(),
        reason: format!("invalid glob pattern `{pattern}`: {e}"),
    })?;

    for entry in paths {
        let path = entry.map_err(|e| ConfigError::PathRead {
            path: PathBuf::from(pattern),
            source: e.into_error(),
        })?;

        tracing::info!(file = %path.display(), "loading included mirror fragment");

        let content = fs::read_to_string(&path)?;
        let fragment: MirrorFragment = toml::from_str(&content)?;
        base_mirrors.extend(fragment.mirrors);
    }

    Ok(base_mirrors)
}

// ---------------------------------------------------------------------------
// Provider semantic validation
// ---------------------------------------------------------------------------

const VALID_STAGE1_PROFILES: &[&str] = &["debian", "debian-oldstyle"];

/// True when `upstream` begins `scheme://<host>...` and `<host>` contains a
/// colon without enclosing brackets (bare IPv6 literal).
fn contains_unbracketed_ipv6(upstream: &str) -> bool {
    let Some(pos) = upstream.find("://") else {
        return false;
    };
    let after_scheme = &upstream[pos + 3..];
    if after_scheme.starts_with('[') {
        return false;
    }
    let host_part = after_scheme.split('/').next().unwrap_or("");
    host_part.contains(':')
}

/// Run the semantic validation pass over every mirror declared in `cfg`.
///
/// Rules enforced (from the spec):
///
/// 1. `rsync`/`two-stage-rsync` upstream must end with `/`.
/// 2. `rsync_override_only = true` requires a non-empty `rsync_override`.
/// 3. Bare IPv6 literals in upstream must be bracketed (`[…]`).
/// 4. `size_pattern`, when set, must compile and have exactly one capture group.
/// 5. `stage1_profile`, when set, must be one of the known profiles.
pub fn validate_worker_config(cfg: &WorkerConfig) -> Result<(), ConfigError> {
    snapshot::validate(cfg)?;

    if cfg.global.as_ref().and_then(|g| g.log_retention) == Some(0) {
        return Err(ConfigError::InvalidValue {
            field: "global.log_retention".into(),
            reason: "keep at least one log file".into(),
        });
    }

    let Some(mirrors) = cfg.mirrors.as_deref() else {
        return Ok(());
    };
    for (idx, mirror) in mirrors.iter().enumerate() {
        let label = mirror
            .name
            .clone()
            .unwrap_or_else(|| format!("mirrors[{idx}]"));
        validate_mirror(mirror, &label)?;
    }
    Ok(())
}

fn validate_mirror(mirror: &MirrorConfig, label: &str) -> Result<(), ConfigError> {
    if mirror.log_retention == Some(0) {
        return Err(ConfigError::InvalidValue {
            field: format!("mirrors.{label}.log_retention"),
            reason: "keep at least one log file".into(),
        });
    }
    if let Some(cron) = &mirror.cron
        && let Err(e) = cron.find_next_occurrence(&chrono::Local::now(), false)
    {
        return Err(ConfigError::InvalidValue {
            field: format!("mirrors.{label}.cron"),
            reason: format!("cron expression has no future occurrence: {e}"),
        });
    }

    let provider = mirror.provider.as_deref().unwrap_or("rsync");
    let is_rsync_family = matches!(provider, "rsync" | "two-stage-rsync");

    if provider == "ftpsync" {
        let upstream = mirror.upstream.as_deref().unwrap_or_default();
        let remote = upstream
            .strip_prefix("rsync://")
            .map_or_else(|| upstream.split_once("::"), |r| r.split_once('/'));
        if !remote
            .is_some_and(|(host, path)| !host.is_empty() && !path.trim_matches('/').is_empty())
        {
            return Err(ConfigError::InvalidValue {
                field: format!("mirrors.{label}.upstream"),
                reason: format!(
                    "ftpsync needs `rsync://host/path/` or `host::path`, got `{upstream}`"
                ),
            });
        }
    }

    if matches!(provider, "fpsync" | "lsyncd")
        && mirror.upstream.as_deref().is_none_or(str::is_empty)
    {
        return Err(ConfigError::InvalidValue {
            field: format!("mirrors.{label}.upstream"),
            reason: format!(
                "{provider} needs an upstream: a local path to pull from, or a target to push to"
            ),
        });
    }

    if is_rsync_family {
        if let Some(upstream) = mirror.upstream.as_deref() {
            let has_sep = upstream.ends_with('/') || (cfg!(windows) && upstream.ends_with('\\'));
            if !has_sep {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.upstream"),
                    reason: format!("rsync upstream must end with `/`, e.g. `{upstream}/`"),
                });
            }
            if contains_unbracketed_ipv6(upstream) {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.upstream"),
                    reason: format!(
                        "IPv6 literal in upstream must be bracketed, \
                         e.g. `rsync://[fe80::1]/path/` (got `{upstream}`)"
                    ),
                });
            }
        }

        if mirror.rsync_override_only == Some(true) {
            let override_empty = mirror
                .rsync_override
                .as_ref()
                .map(|v| v.is_empty())
                .unwrap_or(true);
            if override_empty {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.rsync_override_only"),
                    reason: "`rsync_override_only = true` requires `rsync_override` to be \
                             a non-empty list of rsync arguments"
                        .into(),
                });
            }
        }

        if let Some(profile) = mirror.stage1_profile.as_deref()
            && !VALID_STAGE1_PROFILES.contains(&profile)
        {
            return Err(ConfigError::InvalidValue {
                field: format!("mirrors.{label}.stage1_profile"),
                reason: format!(
                    "unknown stage1_profile `{profile}`; valid values are: {}",
                    VALID_STAGE1_PROFILES.join(", ")
                ),
            });
        }
    }

    if let Some(pattern) = mirror.size_pattern.as_deref() {
        match regex::Regex::new(pattern) {
            Err(e) => {
                return Err(ConfigError::InvalidValue {
                    field: format!("mirrors.{label}.size_pattern"),
                    reason: format!("regex does not compile: {e}"),
                });
            }
            Ok(re) => {
                // captures_len() = 1 (whole match) + explicit groups; exactly
                // one capture group means captures_len() == 2.
                let groups = re.captures_len();
                if groups != 2 {
                    return Err(ConfigError::InvalidValue {
                        field: format!("mirrors.{label}.size_pattern"),
                        reason: format!(
                            "`size_pattern` must have exactly 1 capture group, \
                             but found {} (e.g. `([0-9]+[KMGTP]?)`)",
                            groups.saturating_sub(1)
                        ),
                    });
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod cron_inherit_tests {
    use super::*;

    #[test]
    fn child_inherits_cron_even_when_parent_also_sets_interval() {
        let parent = MirrorConfig {
            cron: "0 3 * * *".parse().ok(),
            retry: Some(RetryStrategy {
                retry: None,
                timeout: None,
                interval: Some(60),
            }),
            ..MirrorConfig::default()
        };
        let mut child = MirrorConfig::default();
        merge_from_parent(&mut child, &parent);
        assert!(child.cron.is_some());
    }
}

#[cfg(test)]
mod zfs_lenient_tests {
    use super::*;

    #[test]
    fn lenient_worker_config_keeps_known_zfs_fields_and_drops_unknown_ones()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("worker.conf");
        std::fs::write(
            &path,
            "[zfs]\nenable = true\nzpool = \"tank/m\"\nunknown_zfs_key = 42\n",
        )?;
        let cfg = load_worker_config(
            &path,
            &ConfigLoadOptions {
                allow_unsupported_fields: true,
            },
        )?;
        let zfs = cfg.zfs.ok_or("missing zfs config")?;
        assert_eq!(zfs.enable, Some(true));
        assert_eq!(zfs.zpool.as_deref(), Some("tank/m"));
        Ok(())
    }

    #[test]
    fn lenient_worker_config_keeps_known_btrfs_fields_and_drops_unknown_ones()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("worker.conf");
        std::fs::write(
            &path,
            "[btrfs_snapshot]\nenable = true\nsnapshot_path = \"/srv/snap\"\nunknown_btrfs_key = 99\n",
        )?;
        let cfg = load_worker_config(
            &path,
            &ConfigLoadOptions {
                allow_unsupported_fields: true,
            },
        )?;
        let btrfs = cfg.btrfs_snapshot.ok_or("missing btrfs_snapshot config")?;
        assert_eq!(btrfs.enable, Some(true));
        assert_eq!(btrfs.snapshot_path.as_deref(), Some("/srv/snap"));
        Ok(())
    }
}
