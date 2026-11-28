//! Source sync with its bookkeeping.
//!
//! [`sync_source`] is the one path every sync takes: it runs a source
//! adapter, records the result in `source_state` (success/failure,
//! consecutive-failure count, timestamps), then evaluates that source's
//! notification conditions and dispatches any that fire (see
//! [`crate::notifications`]).
//!
//! `ChartPDS` does not schedule syncs. The MCP server syncs only when a
//! client calls the `source_sync` tool, so whatever wants regular syncing
//! (cron, launchd, a job runner) calls that tool on its own schedule. A
//! server per client session would otherwise mean one writer per open
//! session, all contending for the same `SQLite` file.

mod run;

pub use run::sync_source;
