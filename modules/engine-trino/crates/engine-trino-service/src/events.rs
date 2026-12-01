//! Trino's query events (core decision 0089's amendment, ruling of
//! 2026-12-01): the coordinator's HTTP event listener posts each completed
//! query to `POST /events` on the rules service. A query by a person
//! (`person-<id>`) that read a dataset's silver (`<dataset>_silver`) is
//! reported to the core, which records it in its audit; every other event
//! is dropped. The statement's text reaches only this service: the report
//! carries its SHA-256, never the text, and nothing of an event is logged.
//!
//! The listener sends asynchronously, so nothing here can fail a query. A
//! report the core does not take is answered 503 and the listener sends
//! the event again; the core keeps one row per query and dataset.
//!
//! Only the coordinator may post: it sends `Authorization: Bearer <secret>`
//! with the module's generated `trino-events-secret`, a file only the
//! coordinator and this service get (compose.yml). Any other request is
//! answered 401 and nothing of it is read. The coordinator's machine
//! certificate cannot tell it apart: the runner and every module on the
//! master mount the same one.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::post;
use axum::Router;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{HttpCore, GRANTS_AUDIENCE};

/// The core's route for reads of silver.
pub const SILVER_READS: &str = "/internal/quality/v1/silver-reads";

/// An event with its plan can be large; one larger than this is dropped.
const MAX_EVENT: usize = 32 << 20;

/// Where the reads go.
#[async_trait]
pub trait SilverReports: Send + Sync + 'static {
    async fn report(&self, report: &Value) -> Result<(), String>;
}

#[async_trait]
impl SilverReports for HttpCore {
    async fn report(&self, report: &Value) -> Result<(), String> {
        self.call(GRANTS_AUDIENCE, SILVER_READS, Some(report.clone()))
            .await
            .map(|_| ())
            .map_err(|e| e.what)
    }
}

/// The shortest secret the service takes: the agent writes 32 random bytes
/// as base64url (43 characters).
const MIN_SECRET: usize = 32;

/// The coordinator's secret for `POST /events`; it never prints.
pub struct EventsSecret(Vec<u8>);

impl EventsSecret {
    /// The secret from its file's first line, or why it cannot be used.
    pub fn new(text: &str) -> Result<Self, String> {
        let secret = text.lines().next().unwrap_or_default().trim();
        if secret.len() < MIN_SECRET {
            return Err(format!(
                "the events secret has fewer than {MIN_SECRET} characters"
            ));
        }
        Ok(Self(secret.as_bytes().to_vec()))
    }

    /// Whether `headers` carry `Authorization: Bearer <this secret>`,
    /// compared in constant time (their SHA-256, so the length does not
    /// show either).
    fn admits(&self, headers: &HeaderMap) -> bool {
        let Some(given) = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().strip_prefix("Bearer "))
        else {
            return false;
        };
        let (a, b) = (
            Sha256::digest(given.trim().as_bytes()),
            Sha256::digest(&self.0),
        );
        a.iter()
            .zip(b.iter())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
    }
}

impl std::fmt::Debug for EventsSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EventsSecret([secret])")
    }
}

struct Events<R> {
    core: R,
    secret: EventsSecret,
}

/// `POST /events`, for the coordinator's HTTP event listener, which must
/// present `secret`.
pub fn router<R: SilverReports>(core: R, secret: EventsSecret) -> Router {
    Router::new()
        .route("/events", post(event::<R>))
        .with_state(Arc::new(Events { core, secret }))
}

async fn event<R: SilverReports>(
    State(events): State<Arc<Events<R>>>,
    headers: HeaderMap,
    body: Body,
) -> StatusCode {
    if !events.secret.admits(&headers) {
        tracing::warn!("a query event without the coordinator's secret was refused");
        return StatusCode::UNAUTHORIZED;
    }
    let Ok(body) = axum::body::to_bytes(body, MAX_EVENT).await else {
        tracing::warn!("a query event larger than the limit was dropped");
        return StatusCode::PAYLOAD_TOO_LARGE;
    };
    let core = &events.core;
    let Ok(event) = serde_json::from_slice::<Value>(&body) else {
        tracing::warn!("a query event that is not JSON was dropped");
        return StatusCode::OK;
    };
    let Some(report) = silver_report(&event) else {
        return StatusCode::OK;
    };
    match core.report(&report).await {
        Ok(()) => StatusCode::OK,
        Err(e) => {
            tracing::warn!(error = %e, "a read of silver could not be reported; Trino sends it again");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

/// The dataset whose silver schema `schema` is.
fn dataset_of(schema: &str) -> Option<&str> {
    let d = schema.strip_suffix("_silver")?;
    let named = !d.is_empty()
        && d.len() <= 63
        && d.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    named.then_some(d)
}

/// The core's report of a completed query's event, when a person's query
/// read silver: the query's id, the person, when it was created, the
/// statement's SHA-256, the rows it answered, the client, and each
/// dataset's silver columns it read. `None` for any other event.
#[must_use]
pub fn silver_report(event: &Value) -> Option<Value> {
    let context = &event["context"];
    let user = context["user"].as_str()?;
    if !user.starts_with("person-") {
        return None;
    }
    let mut reads: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for input in event["ioMetadata"]["inputs"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if let Some(d) = input["schema"].as_str().and_then(dataset_of) {
            let columns = reads.entry(d).or_default();
            for c in input["columns"].as_array().into_iter().flatten() {
                if let Some(name) = c["name"].as_str().or_else(|| c.as_str()) {
                    if !columns.contains(&name) {
                        columns.push(name);
                    }
                }
            }
        }
    }
    // A query that failed may name its tables without inputs.
    for table in event["metadata"]["tables"].as_array().into_iter().flatten() {
        if let Some(d) = table["schema"].as_str().and_then(dataset_of) {
            reads.entry(d).or_default();
        }
    }
    if reads.is_empty() {
        return None;
    }
    let metadata = &event["metadata"];
    let statement = metadata["query"].as_str().unwrap_or_default();
    let digest = format!("{:x}", Sha256::digest(statement.as_bytes()));
    Some(json!({
        "query_id": metadata["queryId"].as_str()?,
        "user": user,
        "created_at": instant(&event["createTime"])?,
        "statement_digest": digest,
        "rows": event["statistics"]["outputRows"].as_u64().unwrap_or(0),
        "client_address": context["remoteClientAddress"].as_str(),
        "source": context["source"].as_str(),
        "reads": reads.into_iter()
            .map(|(dataset, columns)| json!({"dataset": dataset, "columns": columns}))
            .collect::<Vec<_>>(),
    }))
}

/// An instant as the event writes it (RFC 3339: airlift's JSON writes
/// dates as text), in RFC 3339 UTC with milliseconds.
fn instant(v: &Value) -> Option<String> {
    let t = chrono::DateTime::parse_from_rfc3339(v.as_str()?).ok()?;
    Some(
        t.to_utc()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    )
}
