//! `[metrics]`: per-group cache times and the targets metrics are pushed to.
//! The config parser keeps the table as written, as it does `[log]`; this module reads it.

use std::collections::BTreeMap;

use serde::Deserialize;

/// `[metrics]` of the manager or the worker.
#[derive(Debug, Default, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    /// Instance identity reported on pushed metrics (`service.instance.id` / `instance` tag).
    pub instance: Option<String>,
    /// Seconds a group stays cached after it is gathered; groups not listed are gathered per request.
    #[serde(default)]
    pub cache: BTreeMap<String, u64>,
    /// `[[metrics.push]]`, one entry per target.
    #[serde(default)]
    pub push: Vec<PushConfig>,
}

impl MetricsConfig {
    pub fn parse(table: &toml::Table) -> Result<Self, String> {
        let mut cfg: Self = table
            .clone()
            .try_into()
            .map_err(|e| format!("[metrics]: {e}"))?;
        cfg.instance = cfg
            .instance
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        Ok(cfg)
    }
}

/// One `[[metrics.push]]` target.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PushConfig {
    pub url: String,
    #[serde(default)]
    pub format: PushFormat,
    /// Seconds between pushes.
    #[serde(default = "PushConfig::interval")]
    pub interval: u64,
    /// Groups to push; all when unset.
    pub groups: Option<Vec<String>>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

impl PushConfig {
    const fn interval() -> u64 {
        30
    }
}

/// Wire format of a push target.
#[derive(Debug, Default, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PushFormat {
    /// InfluxDB line protocol, as Telegraf's `http_listener_v2` and InfluxDB take it.
    #[default]
    Influx,
    /// OTLP/HTTP with protobuf bodies.
    Otlp,
}

impl PushFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Influx => "influx",
            Self::Otlp => "otlp",
        }
    }
}
