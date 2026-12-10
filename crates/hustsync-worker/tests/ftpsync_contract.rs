//! An ftpsync mirror against a local rsync daemon; skipped without ftpsync or rsync.

#![cfg(unix)]

use std::{
    net::TcpListener,
    process::{Child, Command},
    time::Duration,
};

use hustsync_config_parser::{MirrorConfig, WorkerConfig};
use hustsync_worker::provider::{ProviderType, RunContext, build_provider};
use tempfile::TempDir;

fn has(bin: &str) -> bool {
    let ok = Command::new("sh")
        .args(["-c", &format!("command -v {bin}")])
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("skipped: {bin} not installed");
    }
    ok
}

/// An rsync daemon serving `dir` as module `debian`; killed on drop.
struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn serve(tmp: &TempDir) -> Res<(Daemon, u16)> {
    let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let conf = tmp.path().join("rsyncd.conf");
    std::fs::write(
        &conf,
        format!(
            "port = {port}\naddress = 127.0.0.1\nuse chroot = no\n[debian]\npath = {}\nread only = yes\n",
            tmp.path().join("src").display()
        ),
    )?;
    let child = Command::new("rsync")
        .args([
            "--daemon",
            "--no-detach",
            &format!("--config={}", conf.display()),
        ])
        .spawn()?;
    for _ in 0..50 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok((Daemon(child), port))
}

fn seed(tmp: &TempDir) -> Res {
    let src = tmp.path().join("src");
    for (file, body) in [
        ("pool/main/h/hello/hello_1.0_amd64.deb", "deb"),
        ("dists/sid/Release", "Suite: sid\n"),
        ("project/trace/master", "Archive serial: 2026101601\n"),
    ] {
        let p = src.join(file);
        std::fs::create_dir_all(p.parent().ok_or("no parent")?)?;
        std::fs::write(p, body)?;
    }
    Ok(())
}

#[tokio::test]
async fn ftpsync_mirrors_an_archive() -> Res {
    if !has("ftpsync") || !has("rsync") {
        return Ok(());
    }
    let tmp = TempDir::new()?;
    seed(&tmp)?;
    let (_daemon, port) = serve(&tmp)?;
    let dir = |p: &str| tmp.path().join(p).to_string_lossy().into_owned();
    let m = MirrorConfig {
        name: Some("debian".into()),
        provider: Some("ftpsync".into()),
        upstream: Some("rsync://127.0.0.1/debian/".into()),
        mirror_dir: Some(dir("dst")),
        log_dir: Some(dir("log")),
        ftpsync_conf: Some(vec![
            format!("RSYNC_EXTRA='--port={port}'"),
            "MIRRORNAME='test.mirror'".into(),
        ]),
        ..MirrorConfig::default()
    };
    let p = build_provider("debian", &m, &WorkerConfig::default(), None)?;
    assert_eq!(p.provider_type(), ProviderType::Ftpsync);

    p.run(RunContext::default()).await?;

    let dst = tmp.path().join("dst");
    assert!(dst.join("pool/main/h/hello/hello_1.0_amd64.deb").exists());
    assert!(dst.join("dists/sid/Release").exists());
    assert!(
        dst.join("project/trace/test.mirror").exists(),
        "ftpsync wrote no trace"
    );
    Ok(())
}

#[tokio::test]
async fn ftpsync_finds_config_with_relative_log_dir() -> Res {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new()?;
    let rel_name = format!(
        "hustsync-ftpsync-rel-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    );
    let cwd = std::env::current_dir()?;
    let rel_log_abs = cwd.join(&rel_name);
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(rel_log_abs.clone());

    let working_dir = tmp.path().join("dst");
    std::fs::create_dir_all(&working_dir)?;
    let bin = tmp.path().join("fake-ftpsync.sh");
    std::fs::write(
        &bin,
        "#!/bin/sh\nset -eu\nconf=\"$HOME/.config/ftpsync/ftpsync-debian.conf\"\ntest -f \"$conf\"\n",
    )?;
    let mut perms = std::fs::metadata(&bin)?.permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&bin, perms)?;

    let m = MirrorConfig {
        name: Some("debian".into()),
        provider: Some("ftpsync".into()),
        command: Some(bin.to_string_lossy().into_owned()),
        upstream: Some("rsync://127.0.0.1/debian/".into()),
        mirror_dir: Some(working_dir.to_string_lossy().into_owned()),
        log_dir: Some(rel_name),
        ..MirrorConfig::default()
    };
    let p = build_provider("debian", &m, &WorkerConfig::default(), None)?;
    p.run(RunContext::default()).await?;

    let conf =
        std::fs::read_to_string(rel_log_abs.join(".ftpsync/.config/ftpsync/ftpsync-debian.conf"))?;
    let expected_log = std::fs::canonicalize(&rel_log_abs).unwrap_or(rel_log_abs);
    assert!(
        conf.contains(&format!("LOGDIR='{}'", expected_log.display()))
            || conf.contains(&format!(
                "LOGDIR='{}'",
                cwd.join(m.log_dir.as_deref().unwrap_or_default()).display()
            ))
    );
    Ok(())
}
