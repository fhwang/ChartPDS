//! One source sync: run the adapter, record the result, evaluate notifications.

use sqlx::SqlitePool;

use crate::archive::Archive;
use crate::index;
use crate::notifications::{evaluate_and_dispatch, AdapterConditionState, ConditionsInput};
use crate::sources;
use crate::sources::{Source, SyncResult};

/// Sync one source and do the bookkeeping every sync owes.
///
/// Runs the adapter over the last `window_days` days, records success or
/// failure in `source_state` (the consecutive-failure count and last error
/// reason feed the notification conditions), then evaluates and dispatches
/// that source's notifications. Returns the adapter's own result so the
/// caller can report it.
///
/// # Errors
///
/// Returns the adapter's error when its sync fails. The failure is already
/// recorded in `source_state` by then.
pub async fn sync_source<S: Source>(
    source: &S,
    archive: &Archive,
    pool: &SqlitePool,
    window_days: i64,
) -> sources::Result<SyncResult> {
    let result = source.sync(archive, pool, window_days).await;
    match &result {
        Ok(r) => {
            tracing::info!(
                source = source.name(),
                days = r.days_synced,
                samples = r.total_samples,
                "sync completed"
            );
            record_sync_success(pool, source.name()).await;
        }
        Err(err) => {
            tracing::warn!(source = source.name(), %err, "sync failed");
            record_sync_error(pool, source.name(), err).await;
        }
    }
    let input = ConditionsInput {
        adapters: vec![adapter_condition(pool, source.name(), source.display_name()).await],
    };
    evaluate_and_dispatch(pool, &input).await;
    result
}

/// Build an [`AdapterConditionState`] snapshot for one source.
async fn adapter_condition(
    pool: &SqlitePool,
    name: &str,
    display_name: &str,
) -> AdapterConditionState {
    let state = index::get_source_state(pool, name).await.ok().flatten();
    AdapterConditionState {
        adapter_name: name.to_owned(),
        display_name: display_name.to_owned(),
        auth_failed: state
            .as_ref()
            .is_some_and(|s| s.last_error_reason.as_deref() == Some("reauth_required")),
        consecutive_failures: state.as_ref().map_or(0, |s| s.consecutive_sync_failures),
        frontier_last_advanced_at: parse_frontier_advanced(
            state
                .as_ref()
                .and_then(|s| s.frontier_last_advanced_at.as_deref()),
        ),
    }
}

/// Parse a stored RFC3339 `frontier_last_advanced_at` string into an
/// `OffsetDateTime`.
///
/// Returns `None` when absent or unparseable, so the `frontier_stuck` condition
/// never fires on a source with no valid frontier timestamp.
fn parse_frontier_advanced(raw: Option<&str>) -> Option<time::OffsetDateTime> {
    raw.and_then(|s| {
        time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok()
    })
}

/// Record a successful sync in `source_state`.
///
/// Sets `last_sync_status = "success"`, resets `consecutive_sync_failures`
/// to 0, and updates `last_sync_at`.
async fn record_sync_success(pool: &SqlitePool, source_name: &str) {
    let now = now_rfc3339();
    // Status-only write: the frontier and window fields are owned by the
    // adapter's sync() and must not be clobbered here.
    if let Err(err) = index::upsert_source_sync_status(
        pool,
        index::UpsertSourceSyncStatusParams {
            source_name,
            last_sync_at: Some(&now),
            last_sync_status: Some("success"),
            last_error_message: None,
            last_error_reason: None,
            consecutive_sync_failures: 0,
        },
    )
    .await
    {
        tracing::error!(%err, source = source_name, "failed to record sync success in source_state");
    }
}

/// Record a failed sync in `source_state`.
///
/// Sets `last_sync_status = "error"`, stores the error message and a
/// machine-readable reason code, and increments `consecutive_sync_failures`.
async fn record_sync_error(pool: &SqlitePool, source_name: &str, err: &sources::Error) {
    let now = now_rfc3339();
    let error_message = err.to_string();
    let error_reason = error_reason_code(err);

    // Read current state to get the existing consecutive_sync_failures count.
    let current_failures = match index::get_source_state(pool, source_name).await {
        Ok(Some(state)) => state.consecutive_sync_failures,
        Ok(None) => 0,
        Err(db_err) => {
            tracing::error!(
                %db_err,
                source = source_name,
                "failed to read source_state for failure increment"
            );
            0
        }
    };

    // Status-only write: preserve the adapter-owned frontier/window fields.
    if let Err(db_err) = index::upsert_source_sync_status(
        pool,
        index::UpsertSourceSyncStatusParams {
            source_name,
            last_sync_at: Some(&now),
            last_sync_status: Some("error"),
            last_error_message: Some(&error_message),
            last_error_reason: Some(error_reason),
            consecutive_sync_failures: current_failures + 1,
        },
    )
    .await
    {
        tracing::error!(
            %db_err,
            source = source_name,
            "failed to record sync error in source_state"
        );
    }
}

/// Map an adapter error variant to a machine-readable reason code.
fn error_reason_code(err: &sources::Error) -> &'static str {
    err.reason_code()
}

/// Get the current UTC time as an RFC 3339 string.
fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::open_pool;

    async fn fresh_pool() -> SqlitePool {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("test.db");
        let url = format!("sqlite://{}?mode=rwc", path.display());
        // Leak the temp dir so the file lives as long as the pool.
        std::mem::forget(dir);
        open_pool(&url).await.expect("open pool")
    }

    struct ExpiredTokenSource;

    impl Source for ExpiredTokenSource {
        fn name(&self) -> &'static str {
            "fitbit"
        }

        fn display_name(&self) -> &'static str {
            "Fitbit"
        }

        async fn sync(
            &self,
            _archive: &Archive,
            _pool: &SqlitePool,
            _window_days: i64,
        ) -> sources::Result<SyncResult> {
            Err(sources::Error::ReauthRequired {
                reason: "token revoked".to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn sync_source_records_a_failure_and_fires_its_notification() {
        use object_store::memory::InMemory;
        use std::sync::Arc;

        let pool = fresh_pool().await;
        let archive = Archive::new(Arc::new(InMemory::new()) as Arc<dyn object_store::ObjectStore>);

        let result = sync_source(&ExpiredTokenSource, &archive, &pool, 8).await;
        assert!(matches!(result, Err(sources::Error::ReauthRequired { .. })));

        let state = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");
        assert_eq!(state.last_sync_status.as_deref(), Some("error"));
        assert_eq!(state.consecutive_sync_failures, 1);

        let log = index::list_recent_notification_log(&pool, 10)
            .await
            .expect("list succeeds");
        assert!(
            log.iter().any(|e| e.condition_id == "auth_expired:fitbit"),
            "a sync that needs re-authorization must log the auth_expired notification"
        );
    }

    #[tokio::test]
    async fn record_sync_success_sets_status_and_resets_failures() {
        let pool = fresh_pool().await;

        // Seed with one prior failure so we can verify it resets.
        index::upsert_source_state(
            &pool,
            index::UpsertSourceStateParams {
                source_name: "fitbit",
                last_sync_at: Some("2026-01-01T00:00:00Z"),
                last_sync_status: Some("error"),
                last_error_message: Some("something broke"),
                last_error_reason: Some("transient"),
                last_synced_window_end: None,
                freshness_frontier_at: None,
                frontier_last_advanced_at: None,
                consecutive_sync_failures: 3,
            },
        )
        .await
        .expect("seed upsert");

        record_sync_success(&pool, "fitbit").await;

        let state = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");

        assert_eq!(state.last_sync_status.as_deref(), Some("success"));
        assert_eq!(state.consecutive_sync_failures, 0);
        assert!(state.last_sync_at.is_some());
    }

    #[tokio::test]
    async fn record_sync_success_preserves_adapter_owned_frontier() {
        let pool = fresh_pool().await;

        // The adapter writes its full state during sync(), including the
        // freshness frontier it just computed.
        index::upsert_source_state(
            &pool,
            index::UpsertSourceStateParams {
                source_name: "fitbit",
                last_sync_at: Some("2026-01-15T10:00:00Z"),
                last_sync_status: Some("ok"),
                last_error_message: None,
                last_error_reason: None,
                last_synced_window_end: Some("2026-01-15"),
                freshness_frontier_at: Some("2026-01-14T00:00:00Z"),
                frontier_last_advanced_at: Some("2026-01-15T10:00:00Z"),
                consecutive_sync_failures: 0,
            },
        )
        .await
        .expect("adapter upsert");

        // The sync then records its status. It must NOT clobber the
        // frontier (or window) the adapter just wrote.
        record_sync_success(&pool, "fitbit").await;

        let state = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");

        assert_eq!(state.last_sync_status.as_deref(), Some("success"));
        assert_eq!(
            state.freshness_frontier_at.as_deref(),
            Some("2026-01-14T00:00:00Z"),
            "the status write must preserve the adapter-owned frontier"
        );
        assert_eq!(
            state.frontier_last_advanced_at.as_deref(),
            Some("2026-01-15T10:00:00Z"),
            "the status write must preserve frontier_last_advanced_at"
        );
        assert_eq!(
            state.last_synced_window_end.as_deref(),
            Some("2026-01-15"),
            "the status write must preserve the adapter-owned window end"
        );
    }

    #[tokio::test]
    async fn record_sync_error_preserves_adapter_owned_frontier() {
        let pool = fresh_pool().await;

        index::upsert_source_state(
            &pool,
            index::UpsertSourceStateParams {
                source_name: "fitbit",
                last_sync_at: Some("2026-01-15T10:00:00Z"),
                last_sync_status: Some("ok"),
                last_error_message: None,
                last_error_reason: None,
                last_synced_window_end: Some("2026-01-15"),
                freshness_frontier_at: Some("2026-01-14T00:00:00Z"),
                frontier_last_advanced_at: Some("2026-01-15T10:00:00Z"),
                consecutive_sync_failures: 0,
            },
        )
        .await
        .expect("adapter upsert");

        let err = sources::Error::Transient {
            reason: "network timeout".to_owned(),
        };
        record_sync_error(&pool, "fitbit", &err).await;

        let state = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");

        assert_eq!(state.last_sync_status.as_deref(), Some("error"));
        assert_eq!(state.consecutive_sync_failures, 1);
        assert_eq!(
            state.freshness_frontier_at.as_deref(),
            Some("2026-01-14T00:00:00Z"),
            "a failed sync must not wipe the last-known frontier"
        );
    }

    #[tokio::test]
    async fn persisted_frontier_drives_fitbit_confidence_to_confirmed() {
        use crate::sources::confidence::DayConfidence;
        use crate::sources::fitbit::confidence::fitbit_day_confidence;

        let pool = fresh_pool().await;

        // The adapter's sync() advanced the frontier and wrote it (past
        // 2026-01-10 + 36h buffer).
        index::upsert_source_state(
            &pool,
            index::UpsertSourceStateParams {
                source_name: "fitbit",
                last_sync_at: Some("2026-01-20T10:00:00Z"),
                last_sync_status: Some("ok"),
                last_error_message: None,
                last_error_reason: None,
                last_synced_window_end: Some("2026-01-20"),
                freshness_frontier_at: Some("2026-01-12T12:00:00Z"),
                frontier_last_advanced_at: Some("2026-01-20T10:00:00Z"),
                consecutive_sync_failures: 0,
            },
        )
        .await
        .expect("adapter upsert");

        // The sync records the status afterward — this used to wipe the
        // frontier, keeping fitbit_day_confidence permanently Provisional.
        record_sync_success(&pool, "fitbit").await;

        // A stable, old day: two pulls returned the same sample count.
        index::upsert_source_day_state(
            &pool,
            index::UpsertSourceDayStateParams {
                source_name: "fitbit",
                date: "2026-01-10",
                samples_count: 100,
                samples_count_prev: Some(100),
                last_pulled_at: "2026-01-11T00:00:00Z",
            },
        )
        .await
        .expect("day state upsert");

        // Read the confidence inputs back from the store, as sync does.
        let state = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");
        let day_state = index::get_source_day_state(&pool, "fitbit", "2026-01-10")
            .await
            .expect("get succeeds");

        let confidence = fitbit_day_confidence(
            "2026-01-20",
            "2026-01-10",
            state.freshness_frontier_at.as_deref(),
            day_state.as_ref(),
        );
        assert_eq!(
            confidence,
            DayConfidence::Confirmed,
            "a persisted frontier must let an old, stable day reach Confirmed end-to-end"
        );
    }

    #[tokio::test]
    async fn record_sync_error_increments_consecutive_failures() {
        let pool = fresh_pool().await;

        let err = sources::Error::ReauthRequired {
            reason: "token expired".to_owned(),
        };

        // First error: should go from 0 to 1.
        record_sync_error(&pool, "fitbit", &err).await;

        let state = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");

        assert_eq!(state.last_sync_status.as_deref(), Some("error"));
        assert_eq!(state.consecutive_sync_failures, 1);
        assert_eq!(state.last_error_reason.as_deref(), Some("reauth_required"));
        assert!(state
            .last_error_message
            .as_ref()
            .is_some_and(|m| m.contains("token expired")));

        // Second error: should go from 1 to 2.
        let err2 = sources::Error::Transient {
            reason: "network timeout".to_owned(),
        };
        record_sync_error(&pool, "fitbit", &err2).await;

        let state2 = index::get_source_state(&pool, "fitbit")
            .await
            .expect("get succeeds")
            .expect("row exists");

        assert_eq!(state2.consecutive_sync_failures, 2);
        assert_eq!(state2.last_error_reason.as_deref(), Some("transient"));
    }

    #[test]
    fn parse_frontier_advanced_handles_valid_absent_and_invalid() {
        assert!(super::parse_frontier_advanced(Some("2026-01-15T10:00:00Z")).is_some());
        assert!(super::parse_frontier_advanced(None).is_none());
        assert!(super::parse_frontier_advanced(Some("not-a-timestamp")).is_none());
    }
}
