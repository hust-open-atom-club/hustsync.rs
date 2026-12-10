//! `[zfs]`, with the same keys as tunasync.

use serde::Deserialize;

use crate::{ConfigError, WorkerConfig};

/// `[zfs]`: every mirror's working directory must be a ZFS dataset of its own.
#[derive(Debug, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
pub struct WorkerZfsConfig {
    pub enable: Option<bool>,
    /// The pool or parent dataset the mirrors' datasets live under.
    pub zpool: Option<String>,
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
}

pub(crate) fn validate(cfg: &WorkerConfig) -> Result<(), ConfigError> {
    validate_for_target(cfg, cfg!(target_os = "linux"))
}

fn validate_for_target(cfg: &WorkerConfig, is_linux: bool) -> Result<(), ConfigError> {
    if cfg.zfs.as_ref().is_some_and(|z| z.enable == Some(true)) {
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_for_target;
    use crate::{ConfigError, WorkerConfig, validate_worker_config};

    type Res = Result<(), Box<dyn std::error::Error>>;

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
}
