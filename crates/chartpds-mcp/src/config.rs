//! Runtime configuration for the MCP server.
//!
//! Read from environment variables; failures are surfaced via the
//! anyhow-flavored error path in `main`.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};

const ENV_DATA_DIR: &str = "CHARTPDS_DATA_DIR";
const ENV_GOOGLE_HEALTH_CLIENT_ID: &str = "GOOGLE_HEALTH_CLIENT_ID";
const ENV_GOOGLE_HEALTH_CLIENT_SECRET: &str = "GOOGLE_HEALTH_CLIENT_SECRET";

/// Configuration assembled from environment variables.
pub(crate) struct Config {
    /// Root directory for all `ChartPDS` data (archive + derived store +
    /// `SQLite` DB).
    data_dir: PathBuf,
    /// Google Health OAuth client ID (optional; needed only for the Fitbit adapter).
    pub(crate) google_health_client_id: Option<String>,
    /// Google Health OAuth client secret (optional; needed only for the Fitbit adapter).
    pub(crate) google_health_client_secret: Option<String>,
}

impl Config {
    /// Read configuration from the environment.
    ///
    /// # Errors
    ///
    /// Returns an error if `CHARTPDS_DATA_DIR` is unset or is not an
    /// absolute path.
    pub(crate) fn from_env() -> Result<Self> {
        let raw = std::env::var(ENV_DATA_DIR).with_context(|| {
            format!(
                "{ENV_DATA_DIR} must be set to an absolute directory path \
                 (e.g. /path/to/chartpds-data)"
            )
        })?;
        let data_dir = PathBuf::from(&raw);
        if !data_dir.is_absolute() {
            bail!(
                "{ENV_DATA_DIR} must be an absolute path (got {raw:?}). \
                 Tip: use the full path instead of ~"
            );
        }

        let google_health_client_id = std::env::var(ENV_GOOGLE_HEALTH_CLIENT_ID).ok();
        let google_health_client_secret = std::env::var(ENV_GOOGLE_HEALTH_CLIENT_SECRET).ok();

        Ok(Self {
            data_dir,
            google_health_client_id,
            google_health_client_secret,
        })
    }

    /// `SQLite` database URL derived from the data directory.
    pub(crate) fn db_url(&self) -> String {
        format!(
            "sqlite://{}?mode=rwc",
            self.data_dir.join("chartpds.db").display()
        )
    }

    /// Archive directory path (source bytes from outside) under the data
    /// directory.
    pub(crate) fn archive_path(&self) -> PathBuf {
        self.data_dir.join("archive")
    }

    /// Derived-store directory path (machine-generated derivations, e.g.
    /// extraction artifacts) under the data directory.
    pub(crate) fn derived_path(&self) -> PathBuf {
        self.data_dir.join("derived")
    }

    /// The data directory itself (for creating it at boot).
    pub(crate) fn data_dir(&self) -> &PathBuf {
        &self.data_dir
    }
}
