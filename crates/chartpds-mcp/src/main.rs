//! `ChartPDS` MCP binary entry point.
//!
//! Reads `CHARTPDS_DATA_DIR`, opens the index pool and archive backend,
//! builds the MCP server, and runs it on stdio. Tools are registered in
//! `server.rs`.

mod config;
mod oauth_callback;
mod server;

use std::sync::Arc;

use anyhow::{Context, Result};
use chartpds_core::archive::Archive;
use chartpds_core::sources::oauth::OAuthConfig;
use object_store::local::LocalFileSystem;
use rmcp::{transport::stdio, ServiceExt};
use tracing_subscriber::{fmt, EnvFilter};

use crate::config::Config;
use crate::server::ChartPdsServer;

#[tokio::main]
async fn main() -> Result<()> {
    // Logs go to stderr so they don't interleave with the stdio MCP frames.
    fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive(tracing::Level::INFO.into()))
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();

    tracing::info!("starting ChartPDS MCP server");

    let config = Config::from_env()?;

    // Create the data directory and its archive + derived subdirectories.
    std::fs::create_dir_all(config.data_dir())
        .with_context(|| format!("creating data directory {}", config.data_dir().display()))?;
    std::fs::create_dir_all(config.archive_path()).with_context(|| {
        format!(
            "creating archive directory {}",
            config.archive_path().display()
        )
    })?;
    std::fs::create_dir_all(config.derived_path()).with_context(|| {
        format!(
            "creating derived-store directory {}",
            config.derived_path().display()
        )
    })?;

    let pool = chartpds_core::index::open_pool(&config.db_url())
        .await
        .context("opening sqlite pool")?;

    let local_fs = LocalFileSystem::new_with_prefix(config.archive_path()).with_context(|| {
        format!(
            "opening local archive at {}",
            config.archive_path().display()
        )
    })?;
    let archive = Archive::new(Arc::new(local_fs));
    let derived_fs =
        LocalFileSystem::new_with_prefix(config.derived_path()).with_context(|| {
            format!(
                "opening local derived store at {}",
                config.derived_path().display()
            )
        })?;
    let derived = Archive::new(Arc::new(derived_fs));

    let oauth_config = match (
        config.google_health_client_id,
        config.google_health_client_secret,
    ) {
        (Some(client_id), Some(client_secret)) => Some(OAuthConfig {
            client_id,
            client_secret,
            token_url: "https://oauth2.googleapis.com/token".to_owned(),
        }),
        _ => None,
    };

    let http_client = reqwest::Client::new();

    let server = ChartPdsServer::new(pool, archive, derived, oauth_config, http_client);
    let service = server
        .serve(stdio())
        .await
        .context("starting MCP service")?;

    service
        .waiting()
        .await
        .context("MCP service exited with error")?;

    Ok(())
}
