//! `[metrics]`: per-group cache times.
//! The config parser keeps the table as written, as it does `[log]`; this module reads it.

use std::collections::BTreeMap;

use serde::Deserialize;

/// `[metrics]` of the manager or the worker.
#[derive(Debug, Default, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    /// Seconds a group stays cached after it is gathered; groups not listed are gathered per request.
    #[serde(default)]
    pub cache: BTreeMap<String, u64>,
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
