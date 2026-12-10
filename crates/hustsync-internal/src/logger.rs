use std::path::Path;

use serlog::{
    Guard, Layout, SinkExt,
    layout::When,
    sinks::{Console, File},
};
use tracing_subscriber::prelude::*;

/// Alert events stay on whatever level the flags or `[log]` pick.
const ALERT: &str = "hustsync::alert=info";

fn cli_filter(verbose: bool, debug: bool) -> String {
    let level = match (debug, verbose) {
        (true, _) => "debug",
        (_, true) => "info",
        _ => "warn",
    };
    format!(
        "hustsync={level},hustsynctl={level},tracing_subscriber={level},rustls={level},{level},{ALERT}"
    )
}

fn resolve_filter(
    verbose: bool,
    debug: bool,
    rust_log: Option<&str>,
) -> (String, Option<(String, String)>) {
    let Some(spec) = rust_log.map(str::trim).filter(|s| !s.is_empty()) else {
        return (cli_filter(verbose, debug), None);
    };
    match spec.parse::<serlog::Filter>() {
        Ok(_) => (spec.to_owned(), None),
        Err(err) => (
            cli_filter(verbose, debug),
            Some((spec.to_owned(), err.to_string())),
        ),
    }
}

fn valid_rust_log(rust_log: Option<&str>) -> Option<&str> {
    let spec = rust_log?.trim();
    if spec.is_empty() || spec.parse::<serlog::Filter>().is_err() {
        return None;
    }
    Some(spec)
}

/// Logs to stdout, or appends to `file` when given, e.g. for a service with no console.
/// `RUST_LOG` overrides the level the flags choose.
pub fn init_logger(
    verbose: bool,
    debug: bool,
    with_systemd: bool,
    file: Option<&Path>,
) -> serlog::Result<Guard> {
    let rust_log = std::env::var("RUST_LOG").ok();
    let (filter, invalid_rust_log) = resolve_filter(verbose, debug, rust_log.as_deref());
    let layout = Layout::pattern(if debug {
        "{time:rfc3339} {level:>5} {spans}{file}:{line}: {msg}{fields}"
    } else {
        "{time:rfc3339} {level:>5} {spans}{msg}{fields}"
    })?;
    let colour = if with_systemd || file.is_some() {
        When::Never
    } else {
        When::Always
    };
    // Bypass serlog's own SERLOG_FILTER / RUST_LOG env lookup so only our validated `filter` applies.
    let builder = serlog::builder().filter_env("").filter(filter);
    let builder = match file {
        Some(p) => builder.sink(File::new(p).layout(layout).colour(colour)),
        None => builder.sink(Console::new().layout(layout).colour(colour)),
    };
    let guard = builder.init()?;
    if let Err(err) = tracing_subscriber::registry()
        .with(serlog::Layer)
        .try_init()
    {
        eprintln!("Failed to set global tracing subscriber: {err}");
    }
    if let Some((spec, err)) = invalid_rust_log {
        tracing::warn!(
            "Ignoring invalid RUST_LOG `{spec}` ({err}); falling back to default filter"
        );
    }
    Ok(guard)
}

/// Adds the sinks of a config's `[log]` table, such as Loki or mail, and applies its `filter` unless a valid `RUST_LOG` is set;
/// `hustsync::alert` stays at `info` unless the filter names it.
pub fn extend(log: Option<&toml::Table>) -> serlog::Result<()> {
    let rust_log = std::env::var("RUST_LOG").ok();
    extend_with_rust_log(log, rust_log.as_deref())
}

fn extend_with_rust_log(log: Option<&toml::Table>, rust_log: Option<&str>) -> serlog::Result<()> {
    let Some(table) = log else {
        return Ok(());
    };
    let bad = |msg: String| serlog::Error::Config(msg);
    let mut table = table.clone();
    let filter = table.remove("filter");
    let sinks = table.remove("sinks");
    if let Some(key) = table.keys().next() {
        return Err(bad(format!("[log]: unknown key `{key}`")));
    }
    if let Some(spec) = filter {
        let spec = spec
            .as_str()
            .ok_or_else(|| bad("[log]: `filter` takes a string".into()))?;
        let full = if spec.contains("hustsync::alert") {
            spec.to_owned()
        } else {
            format!("{spec},{ALERT}")
        };
        let parsed: serlog::Filter = full
            .parse()
            .map_err(|e| bad(format!("[log]: filter `{spec}`: {e}")))?;
        if valid_rust_log(rust_log).is_none() {
            serlog::set_filter(parsed);
        }
    }
    let entries = match sinks {
        None => Vec::new(),
        Some(toml::Value::Array(a)) => a,
        Some(_) => return Err(bad("[log]: `sinks` takes a list of tables".into())),
    };
    for entry in entries {
        let tree = serde_json::to_value(&entry).map_err(serlog::Error::other)?;
        serlog::add(serlog::config::slot(tree)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_log_overrides_cli_flags() {
        assert_eq!(
            resolve_filter(false, true, Some("hustsync=trace,warn")),
            ("hustsync=trace,warn".into(), None)
        );
        let (blank, warn_blank) = resolve_filter(true, false, Some("   "));
        assert!(blank.contains("hustsync=info"));
        assert!(warn_blank.is_none());
        let (none, warn_none) = resolve_filter(false, false, None);
        assert!(none.contains("hustsync=warn"));
        assert!(warn_none.is_none());
    }

    #[test]
    fn malformed_rust_log_falls_back_to_cli_flags() {
        for bad in ["hustsync=notalevel", "/[unclosed"] {
            let (f, warning) = resolve_filter(false, true, Some(bad));
            assert!(f.contains("hustsync=debug"), "{bad}: {f}");
            assert!(f.parse::<serlog::Filter>().is_ok(), "{bad}: {f}");
            assert!(warning.is_some(), "{bad}");
        }
    }

    #[test]
    fn extend_rejects_unknown_keys() {
        let tbl: toml::Table = toml::from_str("bogus = 1").unwrap_or_default();
        assert!(extend_with_rust_log(Some(&tbl), None).is_err());
    }

    #[test]
    fn extend_rejects_invalid_filter_even_when_rust_log_set() {
        for raw in ["filter = 123", r#"filter = "hustsync=notalevel""#] {
            let tbl: toml::Table = toml::from_str(raw).unwrap_or_default();
            assert!(
                extend_with_rust_log(Some(&tbl), Some("info")).is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn extend_ignores_filter_only_for_valid_rust_log() {
        let tbl: toml::Table = toml::from_str(r#"filter = "error""#).unwrap_or_default();
        assert!(extend_with_rust_log(Some(&tbl), Some("info")).is_ok());
        assert!(extend_with_rust_log(Some(&tbl), Some("hustsync=notalevel")).is_ok());
        assert!(extend_with_rust_log(Some(&tbl), Some("   ")).is_ok());
    }
}
