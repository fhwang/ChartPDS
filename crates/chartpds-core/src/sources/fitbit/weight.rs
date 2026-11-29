//! Body weight from Google Health (smart scales and manual logs that sync to
//! the Fitbit account).
//!
//! Each sync fetches every weight data point in the window with one paged
//! request, groups the points by UTC day, and files one document per day that
//! has any. A day's blob holds only that day's raw data points in time order,
//! so an unchanged day re-serializes to the same bytes and the same archive
//! key: a re-pull of an unchanged day is skipped before it reaches the
//! archive, which keeps the blob's first `archived_at`. A day whose points
//! changed gets a new blob that supersedes the old document for that day.
//!
//! Weights are stored as LOINC `29463-7` in pounds (`[lb_av]`), the unit
//! clinical documents use, so one coding holds a single unit. Weight days do
//! not touch `source_day_state`, which tracks heart-rate sample counts.

use std::collections::BTreeMap;

use bytes::Bytes;
use sqlx::SqlitePool;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use super::api;
use crate::archive::{compute_blob_key, Archive, BlobKey, Manifest};
use crate::index;
use crate::sources;

/// `CloudEvents` `type` for an archived day of Fitbit body-weight points.
pub(crate) const KIND: &str = "fitbit-weight-day";
const SOURCE: &str = "fitbit";
const BASE_URL: &str = "https://health.googleapis.com/v4/users/me/dataTypes/weight/dataPoints";
const GRAMS_PER_POUND: f64 = 453.592_37;

/// One parsed weight measurement.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WeightSample {
    /// When the weight was measured.
    pub physical_time: OffsetDateTime,
    /// Body weight in grams, as Google Health reports it.
    pub grams: f64,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DataPointsPage {
    data_points: Option<Vec<serde_json::Value>>,
    next_page_token: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WeightDataPoint {
    weight: WeightData,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WeightData {
    sample_time: SampleTime,
    weight_grams: serde_json::Value, // number, or a string for large values
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SampleTime {
    physical_time: String,
}

/// Parse one raw weight data point.
///
/// # Errors
///
/// Returns [`sources::Error::Parse`] if the point lacks a weight, its time is
/// not RFC 3339, or `weightGrams` is not numeric.
pub(crate) fn parse_point(point: &serde_json::Value) -> sources::Result<WeightSample> {
    let parsed: WeightDataPoint =
        serde_json::from_value(point.clone()).map_err(|err| sources::Error::Parse {
            reason: format!("weight data point parse error: {err}"),
        })?;
    let time_str = &parsed.weight.sample_time.physical_time;
    let physical_time =
        OffsetDateTime::parse(time_str, &Rfc3339).map_err(|err| sources::Error::Parse {
            reason: format!("invalid weight physical_time {time_str:?}: {err}"),
        })?;
    let grams = coerce_grams(&parsed.weight.weight_grams)?;
    Ok(WeightSample {
        physical_time,
        grams,
    })
}

fn coerce_grams(value: &serde_json::Value) -> sources::Result<f64> {
    if let Some(n) = value.as_f64() {
        return Ok(n);
    }
    if let Some(s) = value.as_str() {
        return s.parse::<f64>().map_err(|err| sources::Error::Parse {
            reason: format!("weightGrams string not numeric: {err}"),
        });
    }
    Err(sources::Error::Parse {
        reason: format!("weightGrams is neither string nor number: {value}"),
    })
}

/// Convert grams to pounds, rounded to hundredths so a scale's 0.1 lb
/// reading survives the round trip through grams without float noise.
fn grams_to_pounds(grams: f64) -> f64 {
    (grams / GRAMS_PER_POUND * 100.0).round() / 100.0
}

/// Fetch every raw weight data point with a sample time in
/// `[start_date, end_date)` (both `YYYY-MM-DD`, UTC).
///
/// # Errors
///
/// - [`sources::Error::ReauthRequired`] on HTTP 401.
/// - [`sources::Error::Transient`] on HTTP 429 or 5xx, or network errors.
/// - [`sources::Error::Parse`] on other HTTP errors or unexpected shapes.
pub(crate) async fn fetch_points(
    client: &reqwest::Client,
    access_token: &str,
    start_date: &str,
    end_date: &str,
) -> sources::Result<Vec<serde_json::Value>> {
    let filter = format!(
        "weight.sample_time.physical_time >= \"{start_date}T00:00:00Z\" \
         AND weight.sample_time.physical_time < \"{end_date}T00:00:00Z\""
    );

    let mut points = Vec::new();
    let mut page_token: Option<String> = None;
    loop {
        let mut request = client
            .get(BASE_URL)
            .bearer_auth(access_token)
            .query(&[("filter", &filter), ("pageSize", &"10000".to_owned())]);
        if let Some(ref token) = page_token {
            request = request.query(&[("pageToken", token)]);
        }

        let response = request
            .send()
            .await
            .map_err(|err| sources::Error::Transient {
                reason: format!("weight fetch network error: {err}"),
            })?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(api::classify_http_error("weight", status.as_u16(), &body));
        }
        let page_json: serde_json::Value =
            response.json().await.map_err(|err| sources::Error::Parse {
                reason: format!("weight response JSON error: {err}"),
            })?;
        let page: DataPointsPage =
            serde_json::from_value(page_json).map_err(|err| sources::Error::Parse {
                reason: format!("weight response parse error: {err}"),
            })?;

        points.extend(page.data_points.unwrap_or_default());
        match page.next_page_token {
            Some(t) if !t.is_empty() => page_token = Some(t),
            _ => break,
        }
    }
    Ok(points)
}

/// Group raw points by the UTC date of their sample time, each day's points
/// sorted by time so the day serializes deterministically.
///
/// # Errors
///
/// Returns [`sources::Error::Parse`] if any point fails [`parse_point`].
pub(crate) fn group_by_day(
    points: Vec<serde_json::Value>,
) -> sources::Result<BTreeMap<String, Vec<serde_json::Value>>> {
    let format = time::macros::format_description!("[year]-[month]-[day]");
    let mut timed = Vec::with_capacity(points.len());
    for point in points {
        let sample = parse_point(&point)?;
        timed.push((sample.physical_time, point));
    }
    timed.sort_by_key(|(t, _)| *t);

    let mut days: BTreeMap<String, Vec<serde_json::Value>> = BTreeMap::new();
    for (time, point) in timed {
        let date = time
            .to_offset(time::UtcOffset::UTC)
            .date()
            .format(&format)
            .map_err(|err| sources::Error::Parse {
                reason: format!("formatting weight date: {err}"),
            })?;
        days.entry(date).or_default().push(point);
    }
    Ok(days)
}

/// Sync body weight for `[start_date, end_date)`. Returns the number of
/// weight samples newly indexed.
///
/// # Errors
///
/// Propagates fetch, parse, archive, and database errors.
pub(crate) async fn sync_window(
    archive: &Archive,
    pool: &SqlitePool,
    client: &reqwest::Client,
    access_token: &str,
    start_date: &str,
    end_date: &str,
) -> sources::Result<i64> {
    let points = fetch_points(client, access_token, start_date, end_date).await?;
    let mut indexed: i64 = 0;
    for (date, day_points) in group_by_day(points)? {
        indexed += ingest_day(archive, pool, &date, &day_points).await?;
    }
    Ok(indexed)
}

/// File one day's weight points. Returns how many samples were indexed:
/// zero when this exact day is already indexed.
async fn ingest_day(
    archive: &Archive,
    pool: &SqlitePool,
    date: &str,
    points: &[serde_json::Value],
) -> sources::Result<i64> {
    let raw = serde_json::to_vec(&serde_json::json!({ "dataPoints": points })).map_err(|err| {
        sources::Error::Parse {
            reason: format!("serializing weight day: {err}"),
        }
    })?;
    let key = compute_blob_key(&raw);
    if index::fetch_source_document_by_archive_key(pool, &key)
        .await?
        .is_some()
    {
        return Ok(0);
    }

    let archived_at = OffsetDateTime::now_utc();
    let original_filename = format!("fitbit-weight-{date}.json");
    let manifest = Manifest::new(
        SOURCE,
        KIND,
        "application/json",
        Some(date.to_owned()),
        archived_at,
        Some(original_filename.clone()),
    );
    let archive_key = archive
        .put_with_manifest(Bytes::from(raw), manifest)
        .await?;
    index_day(
        pool,
        &archive_key,
        date,
        points,
        archived_at,
        &original_filename,
    )
    .await
}

/// Rebuild the index rows for an archived weight day, with no network call.
///
/// # Errors
///
/// Returns [`sources::Error::Parse`] if the manifest lacks its date or the
/// bytes are not a `{"dataPoints": [...]}` page of weight points.
pub(crate) async fn replay(
    pool: &SqlitePool,
    archive_key: &BlobKey,
    content: &[u8],
    manifest: &Manifest,
) -> sources::Result<i64> {
    let date = manifest
        .subject
        .as_deref()
        .ok_or_else(|| sources::Error::Parse {
            reason: "fitbit weight manifest missing subject (date) for replay".to_owned(),
        })?;
    let page: DataPointsPage =
        serde_json::from_slice(content).map_err(|err| sources::Error::Parse {
            reason: format!("deserializing fitbit weight day: {err}"),
        })?;
    let points = page.data_points.unwrap_or_default();
    let original_filename = manifest
        .original_filename
        .clone()
        .unwrap_or_else(|| format!("fitbit-weight-{date}.json"));
    index_day(
        pool,
        archive_key,
        date,
        &points,
        manifest.archived_at,
        &original_filename,
    )
    .await
}

/// Shared index-write tail for live sync and replay. Returns the number of
/// samples indexed (zero when a newer pull for the day already won).
async fn index_day(
    pool: &SqlitePool,
    archive_key: &BlobKey,
    date: &str,
    points: &[serde_json::Value],
    archived_at: OffsetDateTime,
    original_filename: &str,
) -> sources::Result<i64> {
    let samples = points
        .iter()
        .map(parse_point)
        .collect::<sources::Result<Vec<_>>>()?;

    let source_document_id = match index::insert_source_document_superseding(
        pool,
        index::InsertSourceDocumentParams {
            archive_key,
            kind: KIND,
            source: SOURCE,
            original_filename: Some(original_filename),
            archived_at,
            document_date: Some(date),
        },
    )
    .await?
    {
        index::SupersedeOutcome::Inserted(id) => id,
        index::SupersedeOutcome::Superseded(_) => return Ok(0),
    };

    for sample in &samples {
        index::insert_observation(
            pool,
            index::InsertObservationParams {
                source_document_id,
                coding_system: "http://loinc.org",
                coding_code: "29463-7",
                coding_display: Some("Body weight"),
                effective_start: sample.physical_time,
                effective_end: None,
                value_quantity: Some(grams_to_pounds(sample.grams)),
                value_string: None,
                value_unit: Some("[lb_av]"),
                derivation: "structured",
            },
        )
        .await?;
    }

    i64::try_from(samples.len()).map_err(|err| sources::Error::Parse {
        reason: format!("weight sample count overflow: {err}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::open_pool;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    fn point(time: &str, grams: &serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "weight": {
                "sampleTime": { "physicalTime": time, "utcOffset": "-18000s" },
                "weightGrams": grams
            }
        })
    }

    async fn fresh() -> (Archive, SqlitePool) {
        let dir = tempfile::tempdir().expect("temp dir");
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
        std::mem::forget(dir);
        let pool = open_pool(&url).await.expect("open pool");
        let archive = Archive::new(Arc::new(InMemory::new()) as Arc<dyn object_store::ObjectStore>);
        (archive, pool)
    }

    async fn weights(pool: &SqlitePool) -> Vec<(f64, String)> {
        sqlx::query_as(
            "SELECT value_quantity, value_unit FROM observations \
             WHERE coding_code = '29463-7' ORDER BY effective_start",
        )
        .fetch_all(pool)
        .await
        .expect("weights")
    }

    #[test]
    fn parses_number_and_string_grams() {
        let a = parse_point(&point("2026-11-29T12:05:00Z", &serde_json::json!(84_822.0))).unwrap();
        let b = parse_point(&point("2026-11-29T12:05:00Z", &serde_json::json!("84822"))).unwrap();
        assert!((a.grams - 84_822.0).abs() < f64::EPSILON);
        assert!((b.grams - 84_822.0).abs() < f64::EPSILON);
    }

    #[test]
    fn converts_a_scale_reading_back_to_its_pounds() {
        // A scale that reads 187.0 lb reports the gram equivalent.
        assert!((grams_to_pounds(187.0 * GRAMS_PER_POUND) - 187.0).abs() < 1e-9);
    }

    #[test]
    fn groups_by_utc_day_in_time_order() {
        let days = group_by_day(vec![
            point("2026-11-29T23:30:00Z", &serde_json::json!(85_000)),
            point("2026-11-28T12:00:00Z", &serde_json::json!(85_100)),
            point("2026-11-29T12:00:00Z", &serde_json::json!(84_900)),
        ])
        .unwrap();
        let keys: Vec<_> = days.keys().cloned().collect();
        assert_eq!(keys, vec!["2026-11-28", "2026-11-29"]);
        assert_eq!(days["2026-11-29"].len(), 2);
        assert_eq!(
            days["2026-11-29"][0]["weight"]["sampleTime"]["physicalTime"],
            "2026-11-29T12:00:00Z"
        );
    }

    #[tokio::test]
    async fn indexes_weight_in_pounds() {
        let (archive, pool) = fresh().await;
        let grams = 187.0 * GRAMS_PER_POUND;
        let n = ingest_day(
            &archive,
            &pool,
            "2026-11-29",
            &[point("2026-11-29T12:05:00Z", &serde_json::json!(grams))],
        )
        .await
        .unwrap();
        assert_eq!(n, 1);
        let rows = weights(&pool).await;
        assert_eq!(rows.len(), 1);
        assert!((rows[0].0 - 187.0).abs() < 1e-9);
        assert_eq!(rows[0].1, "[lb_av]");
    }

    #[tokio::test]
    async fn re_pulling_an_unchanged_day_keeps_one_copy_and_its_archive_time() {
        let (archive, pool) = fresh().await;
        let day = [point("2026-11-29T12:05:00Z", &serde_json::json!(84_822))];
        ingest_day(&archive, &pool, "2026-11-29", &day)
            .await
            .unwrap();
        let first: (String,) = sqlx::query_as("SELECT archived_at FROM source_documents")
            .fetch_one(&pool)
            .await
            .unwrap();

        let again = ingest_day(&archive, &pool, "2026-11-29", &day)
            .await
            .unwrap();
        assert_eq!(again, 0);
        let docs: Vec<(String,)> = sqlx::query_as("SELECT archived_at FROM source_documents")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(docs, vec![first]);
        assert_eq!(weights(&pool).await.len(), 1);
    }

    #[tokio::test]
    async fn a_changed_day_replaces_its_weights() {
        let (archive, pool) = fresh().await;
        ingest_day(
            &archive,
            &pool,
            "2026-11-29",
            &[point("2026-11-29T12:05:00Z", &serde_json::json!(84_822))],
        )
        .await
        .unwrap();
        // A second weigh-in the same day changes the day's bytes.
        ingest_day(
            &archive,
            &pool,
            "2026-11-29",
            &[
                point("2026-11-29T12:05:00Z", &serde_json::json!(84_822)),
                point("2026-11-29T22:00:00Z", &serde_json::json!(85_500)),
            ],
        )
        .await
        .unwrap();
        assert_eq!(weights(&pool).await.len(), 2);
    }

    #[tokio::test]
    async fn a_weight_day_leaves_that_days_heart_rate() {
        use crate::sources::fitbit::api::{HeartRateSample, IntradayResult};
        let (archive, pool) = fresh().await;
        let hr = IntradayResult {
            samples: vec![HeartRateSample {
                physical_time: "2026-11-29T08:00:00.000Z".to_owned(),
                beats_per_minute: 60,
            }],
            raw_pages: vec![serde_json::json!({"dataPoints": [{"a": 1}]})],
        };
        crate::sources::fitbit::storage::ingest_day(&archive, &pool, "2026-11-29", &hr)
            .await
            .unwrap();
        ingest_day(
            &archive,
            &pool,
            "2026-11-29",
            &[point("2026-11-29T12:05:00Z", &serde_json::json!(84_822))],
        )
        .await
        .unwrap();
        let hr_rows: (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM observations WHERE coding_code = '8867-4'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(hr_rows.0, 1);
    }

    #[tokio::test]
    async fn replay_rebuilds_the_same_weights() {
        let (archive, pool) = fresh().await;
        ingest_day(
            &archive,
            &pool,
            "2026-11-29",
            &[point("2026-11-29T12:05:00Z", &serde_json::json!(84_822))],
        )
        .await
        .unwrap();
        let key = archive.list_keys().await.unwrap().remove(0);
        let content = archive.get(&key).await.unwrap();
        let manifest = archive.get_manifest(&key).await.unwrap().unwrap();

        let (_, fresh_pool) = fresh().await;
        let n = replay(&fresh_pool, &key, &content, &manifest)
            .await
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(weights(&fresh_pool).await, weights(&pool).await);
    }
}
