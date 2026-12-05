#![allow(clippy::unwrap_used)]
#![allow(clippy::panic)]

#[cfg(test)]
mod tests {
    use hustsync_config_parser::{ConfigLoadOptions, ManagerConfig, WorkerConfig};
    use std::io::Write;
    use std::path::PathBuf;
    use tempfile::{NamedTempFile, TempDir};

    #[test]
    fn test_parse_manager_config_with_defaults() {
        let mut manager_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        manager_path.pop();
        manager_path.pop();
        manager_path.push("docs/example/manager.conf");

        let manager_config: ManagerConfig =
            hustsync_config_parser::parse_config(&manager_path).unwrap();
        let default_manager_config = ManagerConfig::default();
        assert_eq!(manager_config, default_manager_config);
    }

    #[test]
    fn test_parse_worker_config_with_defaults() {
        let mut worker_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        worker_path.pop();
        worker_path.pop();
        worker_path.push("docs/example/worker.conf");

        let worker_config: hustsync_config_parser::WorkerConfig =
            hustsync_config_parser::parse_config(&worker_path).unwrap();
        let default_worker_config = hustsync_config_parser::WorkerConfig::default();
        assert_eq!(worker_config, default_worker_config);
    }

    /// 测试华科镜像实际使用的配置文件能否被正确解析
    /// 预期解析所有字段成功，且不报错
    #[test]
    fn test_parse_dot_local_manager_config() {
        let mut manager_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        manager_path.pop();
        manager_path.pop();
        manager_path.push(".local/manager.toml");
        if !manager_path.exists() {
            return;
        }
        hustsync_config_parser::parse_config::<ManagerConfig>(&manager_path).unwrap();
    }

    /// 测试华科镜像实际使用的配置文件能否被正确解析
    /// 预期解析所有字段成功，且不报错
    #[test]
    fn test_parse_dot_local_worker_config() {
        let mut worker_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        worker_path.pop();
        worker_path.pop();
        worker_path.push(".local/worker.toml");
        if !worker_path.exists() {
            return;
        }
        hustsync_config_parser::parse_config::<WorkerConfig>(&worker_path).unwrap();
    }

    /// `WorkerGlobalConfig` production-safe defaults.
    #[test]
    fn default_worker_global_config_values() {
        let cfg = hustsync_config_parser::WorkerGlobalConfig::default();
        assert_eq!(cfg.name.as_deref(), Some(""));
        assert_eq!(cfg.log_dir.as_deref(), Some("/var/log/hustsync/{{.Name}}"));
        assert_eq!(cfg.mirror_dir.as_deref(), Some("/srv/mirror"));
    }

    /// `MirrorConfig` name and upstream default to empty strings so no
    /// example host leaks into production configuration.
    #[test]
    fn default_mirror_config_name_and_upstream_are_empty() {
        let default_mirror = hustsync_config_parser::MirrorConfig::default();
        assert_eq!(default_mirror.name.as_deref(), Some(""));
        assert_eq!(default_mirror.upstream.as_deref(), Some(""));
    }

    /// `use_ipv4` defaults to `None` when absent from config.
    #[test]
    fn default_mirror_use_ipv4_is_none() {
        let default_mirror = hustsync_config_parser::MirrorConfig::default();
        assert_eq!(default_mirror.use_ipv4, None);
    }

    /// `use_ipv4 = true` round-trips through TOML correctly.
    #[test]
    fn parse_mirror_use_ipv4_true() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "archlinux"
use_ipv4 = true
"#
        )
        .unwrap();

        let cfg: hustsync_config_parser::WorkerConfig =
            hustsync_config_parser::parse_config(f.path()).unwrap();
        let mirror = &cfg.mirrors.unwrap()[0];
        assert_eq!(mirror.use_ipv4, Some(true));
    }

    /// track-B hooks (cgroup/docker/zfs/btrfs) must
    /// error at parse time, never silently accepted. `deny_unknown_fields`
    /// on `MirrorConfig` is what enforces this; the test pins the
    /// rejection so a future struct change that relaxes the guard
    /// breaks loudly.
    #[test]
    fn parse_rejects_track_b_unknown_field() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "m1"
provider = "rsync"
upstream = "rsync://example.test/m1/"
docker_image = "ghcr.io/example/rsync:latest"
"#
        )
        .unwrap();

        let res = hustsync_config_parser::parse_config::<WorkerConfig>(f.path());
        assert!(
            res.is_err(),
            "unknown track-B field must be rejected at parse, got Ok"
        );
    }

    // ── Feature 1: exit code allowlist fields ──────────────────────────────

    /// `success_exit_codes` defaults to `None` when absent.
    #[test]
    fn default_mirror_success_exit_codes_is_none() {
        let m = hustsync_config_parser::MirrorConfig::default();
        assert_eq!(m.success_exit_codes, None);
        assert_eq!(m.rsync_success_exit_codes, None);
    }

    /// `dangerous_global_rsync_success_exit_codes` defaults to `None`.
    #[test]
    fn default_global_rsync_success_exit_codes_is_none() {
        let g = hustsync_config_parser::WorkerGlobalConfig::default();
        assert_eq!(g.dangerous_global_rsync_success_exit_codes, None);
    }

    /// `success_exit_codes` round-trips through TOML.
    #[test]
    fn parse_mirror_success_exit_codes() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "archlinux"
success_exit_codes = [0, 23, 24]
rsync_success_exit_codes = [0, 6]
"#
        )
        .unwrap();

        let cfg: WorkerConfig = hustsync_config_parser::parse_config(f.path()).unwrap();
        let mirror = &cfg.mirrors.unwrap()[0];
        assert_eq!(mirror.success_exit_codes, Some(vec![0, 23, 24]));
        assert_eq!(mirror.rsync_success_exit_codes, Some(vec![0, 6]));
    }

    /// `dangerous_global_rsync_success_exit_codes` round-trips through TOML.
    #[test]
    fn parse_global_rsync_success_exit_codes() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            "
[global]
dangerous_global_rsync_success_exit_codes = [0, 1, 23]
"
        )
        .unwrap();

        let cfg: WorkerConfig = hustsync_config_parser::parse_config(f.path()).unwrap();
        let global = cfg.global.unwrap();
        assert_eq!(
            global.dangerous_global_rsync_success_exit_codes,
            Some(vec![0, 1, 23])
        );
    }

    // ── Feature 2: --allow-unsupported-fields ──────────────────────────────

    /// Without the flag, a Track-B field in `[[mirrors]]` causes a hard error.
    #[test]
    fn strict_mode_rejects_unknown_mirror_field() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "archlinux"
docker_image = "ghcr.io/example/rsync:latest"
"#
        )
        .unwrap();

        let res = hustsync_config_parser::load_worker_config(
            f.path(),
            &ConfigLoadOptions {
                allow_unsupported_fields: false,
            },
        );
        assert!(
            res.is_err(),
            "strict mode must reject unknown mirror fields"
        );
    }

    /// With the flag, the same Track-B mirror field is accepted with a WARN
    /// and the known fields parse correctly.
    #[test]
    fn lenient_mode_accepts_unknown_mirror_field_and_continues() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "archlinux"
docker_image = "ghcr.io/example/rsync:latest"
"#
        )
        .unwrap();

        let res = hustsync_config_parser::load_worker_config(
            f.path(),
            &ConfigLoadOptions {
                allow_unsupported_fields: true,
            },
        );
        assert!(
            res.is_ok(),
            "lenient mode must accept unknown mirror fields, got: {:?}",
            res.err()
        );
        let cfg = res.unwrap();
        assert_eq!(
            cfg.mirrors.unwrap()[0].name.as_deref(),
            Some("archlinux"),
            "known fields must be preserved in lenient mode"
        );
    }

    // ── Feature 3: include_mirrors ─────────────────────────────────────────

    /// `include.include_mirrors` defaults to `None` when absent.
    #[test]
    fn default_worker_include_is_none() {
        let cfg = WorkerConfig::default();
        assert_eq!(cfg.include, None);
    }

    /// `[include] include_mirrors` glob expands and appends mirrors from
    /// matched fragment files.
    #[test]
    fn include_mirrors_loads_fragment_files() {
        let dir = TempDir::new().unwrap();

        // Write a mirror fragment file.
        let frag_path = dir.path().join("extra.conf");
        std::fs::write(
            &frag_path,
            r#"
[[mirrors]]
name = "debian"
provider = "rsync"
upstream = "rsync://ftp.debian.org/debian/"
"#,
        )
        .unwrap();

        // Write the main config that references the fragment via glob.
        let pattern = format!("{}/*.conf", dir.path().display());
        let main_conf = NamedTempFile::new().unwrap();
        writeln!(
            main_conf.as_file(),
            "[include]\ninclude_mirrors = {pattern:?}"
        )
        .unwrap();

        let cfg = hustsync_config_parser::load_worker_config(
            main_conf.path(),
            &ConfigLoadOptions::default(),
        )
        .unwrap();

        let mirrors = cfg.mirrors.unwrap();
        assert_eq!(mirrors.len(), 1, "expected 1 mirror from fragment");
        assert_eq!(mirrors[0].name.as_deref(), Some("debian"));
        // include section is cleared after expansion.
        assert_eq!(cfg.include, None);
    }

    /// When the glob matches no files the mirrors list is unchanged (no error).
    #[test]
    fn include_mirrors_no_matches_is_noop() {
        let dir = TempDir::new().unwrap();
        let pattern = format!("{}/*.conf", dir.path().display());
        let main_conf = NamedTempFile::new().unwrap();
        writeln!(
            main_conf.as_file(),
            "[include]\ninclude_mirrors = {pattern:?}"
        )
        .unwrap();

        let cfg = hustsync_config_parser::load_worker_config(
            main_conf.path(),
            &ConfigLoadOptions::default(),
        )
        .unwrap();

        // No mirrors were added; mirrors key should be absent (None) because
        // the main config had no [[mirrors]] section.
        assert!(
            cfg.mirrors.is_none() || cfg.mirrors.as_ref().map(Vec::is_empty).unwrap_or(false),
            "expected empty or absent mirrors"
        );
    }

    /// An invalid TOML fragment produces an error.
    #[test]
    fn include_mirrors_invalid_toml_in_fragment_is_error() {
        let dir = TempDir::new().unwrap();

        let frag_path = dir.path().join("bad.conf");
        std::fs::write(&frag_path, "this is not valid toml [[[").unwrap();

        let pattern = format!("{}/*.conf", dir.path().display());
        let main_conf = NamedTempFile::new().unwrap();
        writeln!(
            main_conf.as_file(),
            "[include]\ninclude_mirrors = {pattern:?}"
        )
        .unwrap();

        let res = hustsync_config_parser::load_worker_config(
            main_conf.path(),
            &ConfigLoadOptions::default(),
        );
        assert!(res.is_err(), "invalid fragment TOML must produce error");
    }

    // ── Feature 4: nested mirror children ─────────────────────────────────

    /// A child with no explicit interval inherits the parent's interval.
    #[test]
    fn nested_mirror_child_inherits_parent_interval() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "parent"
interval = 360

[[mirrors.mirrors]]
name = "child"
upstream = "rsync://mirror.example.org/debian/"
"#
        )
        .unwrap();

        let cfg =
            hustsync_config_parser::load_worker_config(f.path(), &ConfigLoadOptions::default())
                .unwrap();

        let mirrors = cfg.mirrors.unwrap();
        assert_eq!(
            mirrors.len(),
            1,
            "parent must not appear, only the leaf child"
        );
        let child = &mirrors[0];
        assert_eq!(child.name.as_deref(), Some("child"));
        // interval is inside the flattened RetryStrategy
        let interval = child.retry.as_ref().and_then(|r| r.interval);
        assert_eq!(
            interval,
            Some(360),
            "child must inherit interval=360 from parent"
        );
    }

    /// A child with its own upstream overrides the parent's upstream.
    #[test]
    fn nested_mirror_child_overrides_parent_upstream() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "parent"
upstream = "rsync://parent.example.org/base/"
interval = 120

[[mirrors.mirrors]]
name = "child"
upstream = "rsync://child.example.org/override/"
"#
        )
        .unwrap();

        let cfg =
            hustsync_config_parser::load_worker_config(f.path(), &ConfigLoadOptions::default())
                .unwrap();

        let mirrors = cfg.mirrors.unwrap();
        assert_eq!(mirrors.len(), 1);
        let child = &mirrors[0];
        assert_eq!(
            child.upstream.as_deref(),
            Some("rsync://child.example.org/override/"),
            "child's explicit upstream must not be overwritten by parent"
        );
        // interval still inherited
        let interval = child.retry.as_ref().and_then(|r| r.interval);
        assert_eq!(interval, Some(120));
    }

    /// A grandchild inherits from intermediate parent which inherited from root.
    #[test]
    fn nested_mirror_three_levels_grandchild_inherits() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "root"
provider = "rsync"
interval = 720

[[mirrors.mirrors]]
name = "mid"

[[mirrors.mirrors.mirrors]]
name = "leaf"
upstream = "rsync://leaf.example.org/path/"
"#
        )
        .unwrap();

        let cfg =
            hustsync_config_parser::load_worker_config(f.path(), &ConfigLoadOptions::default())
                .unwrap();

        let mirrors = cfg.mirrors.unwrap();
        // Only the leaf should appear; root and mid are interior nodes.
        assert_eq!(mirrors.len(), 1, "only the leaf node must be emitted");
        let leaf = &mirrors[0];
        assert_eq!(leaf.name.as_deref(), Some("leaf"));
        assert_eq!(
            leaf.provider.as_deref(),
            Some("rsync"),
            "leaf must inherit provider from root via mid"
        );
        let interval = leaf.retry.as_ref().and_then(|r| r.interval);
        assert_eq!(
            interval,
            Some(720),
            "leaf must inherit interval from root via mid"
        );
    }

    /// After flattening, no emitted mirror has a non-empty `mirrors` field.
    #[test]
    fn flattened_output_has_no_children() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "p"

[[mirrors.mirrors]]
name = "c1"
upstream = "rsync://a.example.org/a/"

[[mirrors.mirrors]]
name = "c2"
upstream = "rsync://b.example.org/b/"
"#
        )
        .unwrap();

        let cfg =
            hustsync_config_parser::load_worker_config(f.path(), &ConfigLoadOptions::default())
                .unwrap();

        let mirrors = cfg.mirrors.unwrap();
        assert_eq!(mirrors.len(), 2, "two leaf children must be emitted");
        for m in &mirrors {
            assert!(
                m.mirrors.is_none() || m.mirrors.as_ref().map(Vec::is_empty).unwrap_or(false),
                "emitted mirror must not carry children"
            );
        }
    }

    /// `name` is not inherited — a child with no name keeps `None`.
    #[test]
    fn nested_mirror_name_not_inherited() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[[mirrors]]
name = "parent"
provider = "rsync"

[[mirrors.mirrors]]
upstream = "rsync://anon.example.org/repo/"
"#
        )
        .unwrap();

        let cfg =
            hustsync_config_parser::load_worker_config(f.path(), &ConfigLoadOptions::default())
                .unwrap();

        let mirrors = cfg.mirrors.unwrap();
        assert_eq!(mirrors.len(), 1);
        // name was not set on the child; the parent's name must not have leaked
        assert_ne!(
            mirrors[0].name.as_deref(),
            Some("parent"),
            "name must never be inherited from parent"
        );
    }

    /// A mirror with no children is passed through unchanged by `flatten_mirrors`.
    #[test]
    fn default_mirror_mirrors_field_is_none() {
        let m = hustsync_config_parser::MirrorConfig::default();
        assert!(m.mirrors.is_none(), "mirrors field must default to None");
    }

    // ── api_base_list field ────────────────────────────────────────────────────

    /// `api_base_list` defaults to `None` when absent from the manager section.
    #[test]
    fn default_worker_manager_api_base_list_is_none() {
        let cfg = hustsync_config_parser::WorkerManagerConfig::default();
        assert_eq!(cfg.api_base_list, None);
    }

    /// A `[manager]` section with `api_base_list` parses into a `Vec<String>`.
    #[test]
    fn parse_worker_manager_api_base_list() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[manager]
api_base_list = ["http://m1:14242", "http://m2:14242"]
"#
        )
        .unwrap();

        let cfg: hustsync_config_parser::WorkerConfig =
            hustsync_config_parser::parse_config(f.path()).unwrap();
        let manager = cfg.manager.unwrap();
        assert_eq!(
            manager.api_base_list,
            Some(vec![
                "http://m1:14242".to_string(),
                "http://m2:14242".to_string()
            ])
        );
    }

    /// `api_base` and `api_base_list` can coexist in the same section.
    #[test]
    fn parse_worker_manager_api_base_and_list_coexist() {
        let mut f = NamedTempFile::new().unwrap();
        writeln!(
            f,
            r#"
[manager]
api_base = "http://m1:14242"
api_base_list = ["http://m1:14242", "http://m2:14242"]
"#
        )
        .unwrap();

        let cfg: hustsync_config_parser::WorkerConfig =
            hustsync_config_parser::parse_config(f.path()).unwrap();
        let manager = cfg.manager.unwrap();
        assert_eq!(manager.api_base.as_deref(), Some("http://m1:14242"));
        assert_eq!(
            manager.api_base_list,
            Some(vec![
                "http://m1:14242".to_string(),
                "http://m2:14242".to_string()
            ])
        );
    }

    #[test]
    fn log_retention_parses_overrides_and_rejects_zero() -> Result<(), Box<dyn std::error::Error>> {
        let mut f = NamedTempFile::new()?;
        writeln!(
            f,
            r#"
[global]
log_retention = 5

[[mirrors]]
name = "a"
provider = "rsync"
upstream = "rsync://up.test/a/"

[[mirrors]]
name = "b"
provider = "rsync"
upstream = "rsync://up.test/b/"
log_retention = 2
"#
        )?;
        let cfg = hustsync_config_parser::load_worker_config(f.path(), &Default::default())?;
        assert_eq!(cfg.global.as_ref().and_then(|g| g.log_retention), Some(5));
        let mirrors = cfg.mirrors.as_ref().ok_or("missing mirrors")?;
        assert_eq!(mirrors[0].log_retention, None);
        assert_eq!(mirrors[1].log_retention, Some(2));
        hustsync_config_parser::validate_worker_config(&cfg)?;

        let mut bad_global = cfg;
        if let Some(g) = bad_global.global.as_mut() {
            g.log_retention = Some(0);
        }
        assert!(hustsync_config_parser::validate_worker_config(&bad_global).is_err());

        let mut f_bad = NamedTempFile::new()?;
        writeln!(
            f_bad,
            r#"
[[mirrors]]
name = "a"
provider = "rsync"
upstream = "rsync://up.test/a/"
log_retention = 0
"#
        )?;
        let bad_mirror =
            hustsync_config_parser::load_worker_config(f_bad.path(), &Default::default())?;
        assert!(hustsync_config_parser::validate_worker_config(&bad_mirror).is_err());
        Ok(())
    }

    #[test]
    fn cron_inheritance_and_impossible_schedule_validation()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut f = NamedTempFile::new()?;
        writeln!(
            f,
            r#"
[[mirrors]]
name = "parent"
provider = "rsync"
cron = "0 2 * * *"

[[mirrors.mirrors]]
name = "inherits_cron"
upstream = "rsync://up.test/a/"

[[mirrors.mirrors]]
name = "overrides_with_interval"
upstream = "rsync://up.test/b/"
interval = 30
"#
        )?;
        let cfg = hustsync_config_parser::load_worker_config(f.path(), &Default::default())?;
        hustsync_config_parser::validate_worker_config(&cfg)?;
        let mirrors = cfg.mirrors.as_ref().ok_or("missing mirrors")?;
        assert!(mirrors[0].cron.is_some());
        assert!(mirrors[1].cron.is_none());
        assert_eq!(mirrors[1].retry.as_ref().and_then(|r| r.interval), Some(30));

        let mut f_bad = NamedTempFile::new()?;
        writeln!(
            f_bad,
            r#"
[[mirrors]]
name = "never"
provider = "rsync"
upstream = "rsync://up.test/a/"
cron = "0 0 31 2 *"
"#
        )?;
        let bad = hustsync_config_parser::load_worker_config(f_bad.path(), &Default::default())?;
        assert!(hustsync_config_parser::validate_worker_config(&bad).is_err());
        Ok(())
    }

    #[test]
    fn log_gzip_parses_and_overrides() -> Result<(), Box<dyn std::error::Error>> {
        let mut f = NamedTempFile::new()?;
        writeln!(
            f,
            r#"
[global]
log_gzip = true

[[mirrors]]
name = "a"
provider = "rsync"
upstream = "rsync://up.test/a/"

[[mirrors]]
name = "b"
provider = "rsync"
upstream = "rsync://up.test/b/"
log_gzip = false
"#
        )?;
        let cfg = hustsync_config_parser::load_worker_config(f.path(), &Default::default())?;
        assert_eq!(cfg.global.as_ref().and_then(|g| g.log_gzip), Some(true));
        let mirrors = cfg.mirrors.as_ref().ok_or("missing mirrors")?;
        assert_eq!(mirrors[0].log_gzip, None);
        assert_eq!(mirrors[1].log_gzip, Some(false));
        Ok(())
    }
}
