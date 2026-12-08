use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use hustsync_internal::logger::{extend, init_logger};

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

const CASE_ENV: &str = "HUSTSYNC_LOGGER_TEST_CASE";
const FILE_ENV: &str = "HUSTSYNC_LOGGER_TEST_FILE";

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempLog(PathBuf);

impl TempLog {
    fn new(tag: &str) -> Self {
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let name = format!("hustsync-logger-init-{tag}-{}-{id}.log", std::process::id());
        Self(std::env::temp_dir().join(name))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempLog {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn run_case(case: &str, envs: &[(&str, Option<&str>)]) -> Res<(std::process::Output, String)> {
    let exe = std::env::current_exe()?;
    let log = TempLog::new(case);
    let mut cmd = Command::new(exe);
    cmd.args(["--exact", "subprocess_entry", "--nocapture"])
        .env(CASE_ENV, case)
        .env(FILE_ENV, log.path());
    for &(k, v) in envs {
        match v {
            Some(val) => {
                cmd.env(k, val);
            }
            None => {
                cmd.env_remove(k);
            }
        }
    }
    let out = cmd.output()?;
    let content = std::fs::read_to_string(log.path()).unwrap_or_default();
    Ok((out, content))
}

fn run_invalid_rust_log(path: &Path) -> Res {
    let guard = init_logger(false, false, false, Some(path))?;
    tracing::warn!("probe-warn");
    drop(guard);
    Ok(())
}

fn run_serlog_filter_vs_rust_log(path: &Path) -> Res {
    let guard = init_logger(false, false, false, Some(path))?;
    tracing::info!("probe-info");
    tracing::warn!("probe-warn");
    drop(guard);
    Ok(())
}

fn run_serlog_filter_vs_log_table(path: &Path) -> Res {
    let guard = init_logger(false, false, false, Some(path))?;
    let tbl: toml::Table = toml::from_str(r#"filter = "info""#)?;
    extend(Some(&tbl))?;
    tracing::info!("probe-table-info");
    drop(guard);
    Ok(())
}

#[test]
fn subprocess_entry() -> Res {
    let Ok(case) = std::env::var(CASE_ENV) else {
        return Ok(());
    };
    let path = PathBuf::from(std::env::var(FILE_ENV)?);
    match case.as_str() {
        "invalid_rust_log" => run_invalid_rust_log(&path),
        "serlog_filter_vs_rust_log" => run_serlog_filter_vs_rust_log(&path),
        "serlog_filter_vs_log_table" => run_serlog_filter_vs_log_table(&path),
        other => Err(format!("unknown logger test case: {other}").into()),
    }
}

#[test]
fn init_logger_falls_back_and_warns_on_invalid_rust_log() -> Res {
    let (out, log) = run_case(
        "invalid_rust_log",
        &[
            ("RUST_LOG", Some("hustsync=notalevel")),
            ("SERLOG_FILTER", None),
        ],
    )?;
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(log.contains("Ignoring invalid RUST_LOG"), "{log}");
    assert!(log.contains("probe-warn"), "{log}");
    Ok(())
}

#[test]
fn init_logger_ignores_serlog_filter_when_rust_log_is_set() -> Res {
    let (out, log) = run_case(
        "serlog_filter_vs_rust_log",
        &[("SERLOG_FILTER", Some("error")), ("RUST_LOG", Some("info"))],
    )?;
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(log.contains("probe-info"), "{log}");
    assert!(log.contains("probe-warn"), "{log}");
    Ok(())
}

#[test]
fn extend_applies_log_table_filter_ignoring_serlog_filter() -> Res {
    let (out, log) = run_case(
        "serlog_filter_vs_log_table",
        &[("SERLOG_FILTER", Some("error")), ("RUST_LOG", None)],
    )?;
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(log.contains("probe-table-info"), "{log}");
    Ok(())
}
