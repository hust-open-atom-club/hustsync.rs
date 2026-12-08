#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

mod pidfile;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use clap::{Args, Parser, ValueHint::FilePath};
use hustsync_config_parser::{
    ConfigLoadOptions, WorkerConfig, load_worker_config, validate_worker_config,
};
use hustsync_manager::Manager;
use hustsync_worker::Worker;
use pidfile::PidFileGuard;
use tracing::{info, warn};

#[cfg(windows)]
mod service;

/// Wait for SIGTERM or SIGINT on Unix; Ctrl-C on other platforms.
#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!("Failed to install SIGTERM handler: {}", e);
            return;
        }
    };
    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!("Failed to install SIGINT handler: {}", e);
            return;
        }
    };
    wait_for_unix_signal(&mut sigterm, &mut sigint).await;
}

#[cfg(unix)]
async fn wait_for_unix_signal(
    sigterm: &mut tokio::signal::unix::Signal,
    sigint: &mut tokio::signal::unix::Signal,
) {
    tokio::select! {
        _ = sigterm.recv() => tracing::info!("Received SIGTERM, shutting down..."),
        _ = sigint.recv() => tracing::info!("Received SIGINT, shutting down..."),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    if let Err(e) = tokio::signal::ctrl_c().await {
        tracing::error!("Failed to install Ctrl-C handler: {}", e);
        return;
    }
    tracing::info!("Received Ctrl-C, shutting down...");
}

#[derive(Parser, Debug)]
#[command(
    name = "hustsync-cli",
    version = env!("CARGO_PKG_VERSION"),
    about = "Command line interface for HustSync",
    arg_required_else_help = true
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
    /// Append logs to `FILE` instead of stdout
    #[arg(long, global = true, value_name = "FILE", value_hint = FilePath)]
    log_file: Option<PathBuf>,
    /// Run under the Windows service control manager
    #[cfg(windows)]
    #[arg(long, global = true)]
    service: bool,
}

#[derive(clap::Subcommand, Debug)]
enum Commands {
    /// Start the HustSync manager (aliased as 'm')
    #[command(alias = "m")]
    Manager(ManagerArgs),
    /// Start the HustSync worker (aliased as 'w')
    #[command(alias = "w")]
    Worker(WorkerArgs),
}

#[derive(Args, Debug)]
struct ManagerArgs {
    /// Load manager configurations from `FILE`
    #[arg(short, long, value_name = "config", value_hint = FilePath)]
    config: Option<PathBuf>,
    /// The manager will listen on `ADDR`
    #[arg(short, long, value_name = "addr")]
    addr: Option<String>,
    /// The manager will bind to `PORT`
    #[arg(short, long, value_name = "port")]
    port: Option<u16>,
    /// Use SSL certificate from `FILE`
    #[arg(long, value_name = "cert", value_hint = FilePath)]
    cert: Option<PathBuf>,
    /// Use SSL key from `FILE`
    #[arg(long, value_name = "key", value_hint = FilePath)]
    key: Option<PathBuf>,
    /// Use `FILE` as the database file
    #[arg(long, value_name = "db-file", value_hint = FilePath)]
    db_file: Option<PathBuf>,
    /// Use database type `TYPE`
    #[arg(long, value_name = "TYPE")]
    db_type: Option<String>,
    /// Run manager in debug mode
    #[arg(long)]
    debug: bool,
    // Enable verbose logging
    #[arg(short, long)]
    verbose: bool,
    /// Enable systemd-compactiable logging
    #[arg(long)]
    with_systemd: bool,
    /// Write the manager process ID to `FILE` (and remove it on clean exit)
    #[arg(long, alias = "pid-file", value_name = "pidfile", value_hint = FilePath)]
    pidfile: Option<PathBuf>,
}

#[derive(Args, Debug)]
struct WorkerArgs {
    /// Load worker configurations from `FILE`
    #[arg(short, long, value_name = "config", value_hint = FilePath)]
    config: Option<PathBuf>,
    /// Run worker in verbose mode
    #[arg(long)]
    verbose: bool,
    /// Run worker in debug mode
    #[arg(long)]
    debug: bool,
    /// Enable systemd-compactiable logging
    #[arg(long)]
    with_systemd: bool,
    /// Write the worker process ID to `FILE` (and remove it on clean exit)
    #[arg(long, alias = "pidfile", value_name = "pid-file", value_hint = FilePath)]
    pid_file: Option<PathBuf>,
}

#[allow(clippy::cognitive_complexity)]
async fn start_manager(
    manager_args: ManagerArgs,
    log: Option<&Path>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    hustsync_internal::logger::init_logger(
        manager_args.verbose,
        manager_args.debug,
        manager_args.with_systemd,
        log,
    )
    .context("open log file")?;

    let mut config = match hustsync_manager::load_config(manager_args.config.unwrap_or_default()) {
        Ok(cfg) => cfg,
        Err(err) => {
            warn!("Error loading manager config: {err}.");
            std::process::exit(1);
        }
    };

    // Override with command-line arguments
    if let Some(addr) = manager_args.addr {
        config.server.addr = addr;
    }
    if let Some(port) = manager_args.port {
        config.server.port = port;
    }
    if let Some(cert) = manager_args.cert {
        config.server.ssl_cert = cert.to_string_lossy().to_string();
    }
    if let Some(key) = manager_args.key {
        config.server.ssl_key = key.to_string_lossy().to_string();
    }
    if let Some(db_file) = manager_args.db_file {
        config.files.db_file = db_file.to_string_lossy().to_string();
    }
    if let Some(db_type) = manager_args.db_type {
        config.files.db_type = db_type;
    }
    if manager_args.debug {
        config.debug = true;
    }

    let config = Arc::new(config);

    let manager = match Manager::new(config) {
        Ok(m) => m,
        Err(err) => {
            warn!("Error initializing manager: {err}.");
            std::process::exit(1);
        }
    };
    let _pidfile_guard = match manager_args.pidfile {
        Some(path) => Some(PidFileGuard::create(path).with_context(|| "write manager pidfile")?),
        None => None,
    };
    info!("Run hustsync manager server.");

    let manager = Arc::new(manager);
    Arc::clone(&manager)
        .run(stop)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))
        .with_context(|| "manager start")?;
    Ok(())
}

fn load_runtime_worker_config(config_path: &std::path::Path) -> Result<WorkerConfig> {
    let config = load_worker_config(config_path, &ConfigLoadOptions::default())
        .with_context(|| format!("load worker config from {}", config_path.display()))?;
    validate_worker_config(&config)
        .with_context(|| format!("validate worker config {}", config_path.display()))?;
    Ok(config)
}

fn format_error_chain(err: &anyhow::Error) -> String {
    format!("{err:#}")
}

async fn reload_worker_from_path(worker: &Worker, config_path: &std::path::Path) {
    tracing::info!("Reloading worker config from {}", config_path.display());
    match load_runtime_worker_config(config_path) {
        Ok(new_cfg) => {
            worker
                .reload_mirror_config(new_cfg.mirrors.unwrap_or_default())
                .await;
        }
        Err(e) => tracing::error!("Failed to reload config: {:#}", e),
    }
}

async fn start_worker(
    worker_args: WorkerArgs,
    log: Option<&Path>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    hustsync_internal::logger::init_logger(
        worker_args.verbose,
        worker_args.debug,
        worker_args.with_systemd,
        log,
    )
    .context("open log file")?;

    let config_path = worker_args
        .config
        .unwrap_or_else(|| PathBuf::from("worker.conf"));

    let config: WorkerConfig = match load_runtime_worker_config(&config_path) {
        Ok(cfg) => cfg,
        Err(err) => {
            warn!(
                "Error loading worker config from {:?}: {}.",
                config_path,
                format_error_chain(&err)
            );
            std::process::exit(1);
        }
    };

    info!("Initializing HustSync Worker...");

    let worker = Arc::new(Worker::new(config));
    let _pidfile_guard = match worker_args.pid_file {
        Some(path) => Some(PidFileGuard::create(path).with_context(|| "write worker pidfile")?),
        None => None,
    };

    // A signal or a service stop cancels the exit token; the worker's own shutdown path cleans up.
    let exit_token = worker.exit_token.clone();
    tokio::spawn(async move {
        stop.await;
        exit_token.cancel();
    });

    let (reload_tx, mut reload_rx) = tokio::sync::mpsc::channel::<()>(1);
    {
        let worker_reload = Arc::clone(&worker);
        let reload_path = config_path.clone();
        tokio::spawn(async move {
            while reload_rx.recv().await.is_some() {
                reload_worker_from_path(worker_reload.as_ref(), &reload_path).await;
            }
        });
    }

    // SIGHUP → reload config file and apply mirror diff without restarting.
    // The loop runs for the lifetime of the process; each signal enqueues
    // one reload request onto the same controller used by the HTTP reload
    // command path.
    #[cfg(unix)]
    {
        let reload_tx_signal = reload_tx.clone();
        tokio::spawn(async move {
            use tokio::signal::unix::{SignalKind, signal};
            let mut sighup = match signal(SignalKind::hangup()) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!("Failed to install SIGHUP handler: {}", e);
                    return;
                }
            };
            loop {
                sighup.recv().await;
                tracing::info!("Received SIGHUP, enqueuing reload request...");
                match reload_tx_signal.try_send(()) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        tracing::info!("Reload already pending; coalescing SIGHUP request");
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                        tracing::error!("Reload controller closed; stopping SIGHUP watcher");
                        break;
                    }
                }
            }
        });
    }

    worker.run_with_reload_trigger(Some(reload_tx)).await;

    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    #[cfg(windows)]
    if cli.service {
        return service::serve(cli);
    }
    block_on(cli, shutdown_signal())
}

/// Runs the chosen role until `stop` resolves.
fn block_on(cli: Cli, stop: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    let log = cli.log_file.as_deref();
    tokio::runtime::Runtime::new()
        .context("start tokio")?
        .block_on(async {
            match cli.command {
                Commands::Manager(m) => start_manager(m, log, stop).await.context("manager start"),
                Commands::Worker(w) => start_worker(w, log, stop).await.context("worker start"),
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    #[test]
    fn format_error_chain_includes_context_and_root_cause() {
        let err = anyhow!("TOML parse error: unknown field `docker_image`")
            .context("load worker config from /tmp/worker.toml");

        let msg = format_error_chain(&err);

        assert!(msg.contains("load worker config from /tmp/worker.toml"));
        assert!(msg.contains("unknown field `docker_image`"));
    }

    #[test]
    fn cli_accepts_log_file_before_and_after_subcommand() -> Result<()> {
        let before = Cli::try_parse_from([
            "hustsync-cli",
            "--log-file",
            "worker.log",
            "worker",
            "-c",
            "worker.conf",
        ])?;
        assert_eq!(before.log_file.as_deref(), Some(Path::new("worker.log")));
        assert!(matches!(before.command, Commands::Worker(_)));

        let after = Cli::try_parse_from(["hustsync-cli", "manager", "--log-file", "manager.log"])?;
        assert_eq!(after.log_file.as_deref(), Some(Path::new("manager.log")));
        assert!(matches!(after.command, Commands::Manager(_)));
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn cli_accepts_service_flag_on_windows() -> Result<()> {
        let cli = Cli::try_parse_from([
            "hustsync-cli",
            "--service",
            "--log-file",
            "C:\\hustsync\\worker.log",
            "worker",
            "-c",
            "C:\\hustsync\\worker.conf",
        ])?;
        assert!(cli.service);
        assert_eq!(
            cli.log_file.as_deref(),
            Some(Path::new("C:\\hustsync\\worker.log"))
        );
        Ok(())
    }

    #[test]
    fn manager_pidfile_is_optional_and_accepts_both_flag_spellings() -> Result<()> {
        let cli = Cli::try_parse_from(["hustsync", "manager"])?;
        match cli.command {
            Commands::Manager(args) => assert!(args.pidfile.is_none()),
            Commands::Worker(_) => anyhow::bail!("expected manager command"),
        }

        let cli = Cli::try_parse_from(["hustsync", "manager", "--pidfile", "/tmp/mgr.pid"])?;
        match cli.command {
            Commands::Manager(args) => {
                assert_eq!(args.pidfile, Some(PathBuf::from("/tmp/mgr.pid")));
            }
            Commands::Worker(_) => anyhow::bail!("expected manager command"),
        }

        let cli = Cli::try_parse_from(["hustsync", "manager", "--pid-file", "/tmp/mgr2.pid"])?;
        match cli.command {
            Commands::Manager(args) => {
                assert_eq!(args.pidfile, Some(PathBuf::from("/tmp/mgr2.pid")));
            }
            Commands::Worker(_) => anyhow::bail!("expected manager command"),
        }
        Ok(())
    }

    #[test]
    fn worker_pidfile_is_optional_and_accepts_both_flag_spellings() -> Result<()> {
        let cli = Cli::try_parse_from(["hustsync", "worker"])?;
        match cli.command {
            Commands::Worker(args) => assert!(args.pid_file.is_none()),
            Commands::Manager(_) => anyhow::bail!("expected worker command"),
        }

        let cli = Cli::try_parse_from(["hustsync", "worker", "--pid-file", "/tmp/wrk.pid"])?;
        match cli.command {
            Commands::Worker(args) => {
                assert_eq!(args.pid_file, Some(PathBuf::from("/tmp/wrk.pid")));
            }
            Commands::Manager(_) => anyhow::bail!("expected worker command"),
        }

        let cli = Cli::try_parse_from(["hustsync", "worker", "--pidfile", "/tmp/wrk2.pid"])?;
        match cli.command {
            Commands::Worker(args) => {
                assert_eq!(args.pid_file, Some(PathBuf::from("/tmp/wrk2.pid")));
            }
            Commands::Manager(_) => anyhow::bail!("expected worker command"),
        }
        Ok(())
    }
}
