//! fpsync and lsyncd mirrors against real tools; skipped when a tool is missing.

#![cfg(unix)]

use std::{path::Path, time::Duration};

use hustsync_config_parser::{MirrorConfig, WorkerConfig};
use hustsync_worker::provider::{MirrorProvider, ProviderError, RunContext, build_provider};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn has(bin: &str) -> bool {
    let ok = std::process::Command::new("sh")
        .args(["-c", &format!("command -v {bin}")])
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("skipped: {bin} not installed");
    }
    ok
}

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn mirror(tmp: &TempDir, provider: &str, opts: &[&str]) -> Res<Box<dyn MirrorProvider>> {
    let dir = |p: &str| tmp.path().join(p).to_string_lossy().into_owned();
    let opts = Some(opts.iter().map(|s| (*s).to_owned()).collect());
    let m = MirrorConfig {
        name: Some("m".into()),
        provider: Some(provider.into()),
        upstream: Some(dir("src")),
        mirror_dir: Some(dir("dst")),
        log_dir: Some(dir("log")),
        fpsync_options: opts.clone(),
        lsyncd_options: opts,
        ..MirrorConfig::default()
    };
    Ok(build_provider("m", &m, &WorkerConfig::default(), None)?)
}

fn seed(src: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(src.join("pool/main"))?;
    (0..20)
        .try_for_each(|i| std::fs::write(src.join(format!("pool/main/f{i}")), format!("data {i}")))
}

async fn appears(file: &Path, secs: u64) -> bool {
    for _ in 0..secs * 10 {
        if file.exists() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

#[tokio::test]
async fn fpsync_pulls_a_local_tree() -> Res {
    if !has("fpsync") {
        return Ok(());
    }
    let tmp = TempDir::new()?;
    seed(&tmp.path().join("src"))?;
    let p = mirror(&tmp, "fpsync", &["-n", "2", "-f", "5"])?;
    assert!(!p.daemon());
    p.run(RunContext::default()).await?;
    let got = std::fs::read_to_string(tmp.path().join("dst/pool/main/f7"))?;
    assert_eq!(got, "data 7");
    Ok(())
}

#[tokio::test]
async fn lsyncd_keeps_syncing_until_cancelled() -> Res {
    if !has("lsyncd") {
        return Ok(());
    }
    let tmp = TempDir::new()?;
    seed(&tmp.path().join("src"))?;
    let p = mirror(&tmp, "lsyncd", &["-delay", "1"])?;
    assert!(p.daemon());
    assert_eq!(p.timeout(), Duration::ZERO);

    let cancel = CancellationToken::new();
    let ctx = RunContext {
        cancel: cancel.clone(),
        ..RunContext::default()
    };
    let run = tokio::spawn(async move { p.run(ctx).await });

    assert!(
        appears(&tmp.path().join("dst/pool/main/f3"), 20).await,
        "initial sync"
    );
    std::fs::write(tmp.path().join("src/new"), "fresh")?;
    assert!(appears(&tmp.path().join("dst/new"), 20).await, "live sync");

    cancel.cancel();
    let res = tokio::time::timeout(Duration::from_secs(10), run).await??;
    assert!(matches!(res, Err(ProviderError::Terminated)), "{res:?}");
    Ok(())
}

fn relative_from(base: &Path, target: &Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};

    let base_parts: Vec<_> = base.components().collect();
    let target_parts: Vec<_> = target.components().collect();
    let common = base_parts
        .iter()
        .zip(&target_parts)
        .take_while(|(a, b)| a == b)
        .count();
    let mut rel = PathBuf::new();
    for part in &base_parts[common..] {
        if matches!(part, Component::Normal(_)) {
            rel.push("..");
        }
    }
    for part in &target_parts[common..] {
        rel.push(part.as_os_str());
    }
    rel
}

#[tokio::test]
async fn fpsync_and_lsyncd_absolutize_relative_mirror_dir() -> Res {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new()?;
    let dst = tmp.path().join("a/b/c/dst");
    let log = tmp.path().join("log");
    std::fs::create_dir_all(&dst)?;
    std::fs::create_dir_all(&log)?;

    let cwd = std::env::current_dir()?;
    let rel_dst = relative_from(&cwd, &dst);
    assert!(rel_dst.is_relative(), "{}", rel_dst.display());

    let probe = tmp.path().join("probe.sh");
    std::fs::write(
        &probe,
        "#!/bin/sh\nset -eu\nprintf '%s\\n' \"$@\" > \"$PROBE_ARGS\"\npwd -P > \"$PROBE_CWD\"\n",
    )?;
    std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o755))?;
    let probe_cmd = probe.to_string_lossy().into_owned();

    let cases = [
        ("fpsync", "/src", 0usize),
        ("fpsync", "rsync://example/m", 1usize),
        ("lsyncd", "/src", 0usize),
    ];
    for (idx, (provider, upstream, dir_from_tail)) in cases.into_iter().enumerate() {
        let args_out = tmp.path().join(format!("args-{idx}"));
        let cwd_out = tmp.path().join(format!("cwd-{idx}"));
        let mut env = std::collections::HashMap::new();
        env.insert("PROBE_ARGS".into(), args_out.to_string_lossy().into_owned());
        env.insert("PROBE_CWD".into(), cwd_out.to_string_lossy().into_owned());

        let m = MirrorConfig {
            name: Some(format!("m-{idx}")),
            provider: Some(provider.into()),
            command: Some(probe_cmd.clone()),
            upstream: Some(upstream.into()),
            mirror_dir: Some(rel_dst.to_string_lossy().into_owned()),
            log_dir: Some(log.to_string_lossy().into_owned()),
            env: Some(env),
            ..MirrorConfig::default()
        };
        let p = build_provider(&format!("m-{idx}"), &m, &WorkerConfig::default(), None)?;
        p.run(RunContext::default()).await?;

        let args_text = std::fs::read_to_string(&args_out)?;
        let args: Vec<&str> = args_text.lines().collect();
        let operand = args
            .get(args.len().saturating_sub(1 + dir_from_tail))
            .copied()
            .ok_or("missing mirror operand")?;
        assert!(operand.starts_with('/'), "{provider} {upstream}: {operand}");
        let child_cwd = std::fs::read_to_string(&cwd_out)?;
        let resolved_operand = std::fs::canonicalize(operand)?;
        assert_eq!(resolved_operand, Path::new(child_cwd.trim()));
    }
    Ok(())
}
