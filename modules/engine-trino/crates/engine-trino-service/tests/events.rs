//! Trino's query events (core decision 0089's amendment): a person's query
//! that read silver is reported to the core with its statement's digest,
//! never its text; a job's or Superset's query, or one on gold only, is
//! dropped; a report the core does not take is a 503, so the listener
//! sends the event again; only a request with the coordinator's secret is
//! read. Synthetic names and secrets only.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use engine_trino_service::events::{router, silver_report, EventsSecret, SilverReports};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

const PERSON: &str = "person-00000000-0000-4000-8000-0000000000a1";
const STATEMENT: &str = "SELECT kind, amount FROM gold.loans_silver.loans WHERE kind = 'x'";

/// A completed query's event, in the shape Trino 484's listener writes.
fn event(user: &str, schema: &str) -> Value {
    json!({
        "metadata": {
            "queryId": "20261201_080000_00001_abcde",
            "query": STATEMENT,
            "queryState": "FINISHED",
            "tables": [{"catalog": "gold", "schema": schema, "table": "loans"}],
            "plan": "a plan"
        },
        "statistics": {"outputRows": 42, "cpuTime": "1.00s"},
        "context": {
            "user": user,
            "remoteClientAddress": "198.51.100.4",
            "source": "Apache Superset",
            "catalog": "gold"
        },
        "ioMetadata": {
            "inputs": [
                {"catalogName": "gold", "schema": schema, "table": "loans",
                 "columns": [{"name": "kind", "type": "varchar"},
                             {"name": "amount", "type": "double"}]},
                {"catalogName": "gold", "schema": "quality_gold", "table": "run_summary",
                 "columns": [{"name": "dataset", "type": "varchar"}]}
            ]
        },
        "createTime": "2026-12-01T08:00:00.123456Z",
        "endTime": "2026-12-01T08:00:01Z"
    })
}

#[test]
fn a_person_s_read_of_silver_is_reported_with_a_digest_only() {
    let report = silver_report(&event(PERSON, "loans_silver")).unwrap();
    let digest = format!("{:x}", Sha256::digest(STATEMENT.as_bytes()));
    assert_eq!(
        report,
        json!({
            "query_id": "20261201_080000_00001_abcde",
            "user": PERSON,
            "created_at": "2026-12-01T08:00:00.123Z",
            "statement_digest": digest,
            "rows": 42,
            "client_address": "198.51.100.4",
            "source": "Apache Superset",
            "reads": [{"dataset": "loans", "columns": ["kind", "amount"]}]
        })
    );
    assert!(!report.to_string().contains("SELECT"), "never the text");
}

#[test]
fn other_users_and_other_schemas_are_dropped() {
    for (user, schema) in [
        ("job_rules_loans", "loans_silver"),
        ("bi-superset", "loans_silver"),
        (PERSON, "quality_gold"),
        (PERSON, "loans_bronze"),
        (PERSON, "_silver"),
    ] {
        assert!(
            silver_report(&event(user, schema)).is_none(),
            "{user} {schema}"
        );
    }
}

#[test]
fn a_failed_query_with_no_inputs_is_reported_by_its_tables() {
    let mut e = event(PERSON, "loans_silver");
    e["ioMetadata"]["inputs"] = json!([]);
    e["statistics"]["outputRows"] = json!(0);
    let report = silver_report(&e).unwrap();
    assert_eq!(
        report["reads"],
        json!([{"dataset": "loans", "columns": []}])
    );
}

#[derive(Clone, Default)]
struct FakeCore {
    sent: Arc<Mutex<Vec<Value>>>,
    down: bool,
}

#[async_trait]
impl SilverReports for FakeCore {
    async fn report(&self, report: &Value) -> Result<(), String> {
        if self.down {
            return Err("down".into());
        }
        self.sent.lock().unwrap().push(report.clone());
        Ok(())
    }
}

/// A synthetic secret, as the agent writes one (43 characters).
const SECRET: &str = "c3ludGhldGljLXRlc3Qtc2VjcmV0LW5vdC1yZWFsLTA";

fn secret() -> EventsSecret {
    EventsSecret::new(&format!("{SECRET}\n")).unwrap()
}

async fn send(core: FakeCore, authorization: Option<&str>, body: String) -> StatusCode {
    let mut request = Request::post("/events").header("content-type", "application/json");
    if let Some(a) = authorization {
        request = request.header("authorization", a);
    }
    router(core, secret())
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap()
        .status()
}

async fn post(core: FakeCore, body: String) -> StatusCode {
    send(core, Some(&format!("Bearer {SECRET}")), body).await
}

#[tokio::test]
async fn a_request_without_the_coordinator_s_secret_is_refused_and_not_reported() {
    let core = FakeCore::default();
    let read = event(PERSON, "loans_silver").to_string();
    let wrong = format!("Bearer {}", SECRET.replace('c', "d"));
    let prefix = format!("Bearer {}", &SECRET[..40]);
    let basic = format!("Basic {SECRET}");
    for authorization in [
        None,
        Some(""),
        Some("Bearer "),
        Some(&*wrong),
        Some(&*prefix),
        Some(&*basic),
    ] {
        assert_eq!(
            send(core.clone(), authorization, read.clone()).await,
            StatusCode::UNAUTHORIZED,
            "{authorization:?}"
        );
    }
    assert!(core.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_listener_s_header_is_accepted_with_its_leading_space() {
    // Trino's listener splits `Authorization: Bearer <s>` at the colon and
    // keeps the space.
    let core = FakeCore::default();
    let read = event(PERSON, "loans_silver").to_string();
    let header = format!(" Bearer {SECRET}");
    assert_eq!(
        send(core.clone(), Some(&header), read).await,
        StatusCode::OK
    );
    assert_eq!(core.sent.lock().unwrap().len(), 1);
}

#[test]
fn a_short_or_empty_secret_is_refused_and_never_printed() {
    assert!(EventsSecret::new("").is_err());
    assert!(EventsSecret::new("short\n").is_err());
    assert!(!format!("{:?}", secret()).contains(SECRET));
}

#[tokio::test]
async fn the_route_reports_reads_drops_the_rest_and_asks_again_when_the_core_is_down() {
    let core = FakeCore::default();
    let read = event(PERSON, "loans_silver").to_string();
    assert_eq!(post(core.clone(), read.clone()).await, StatusCode::OK);
    let job = event("job_rules_loans", "loans_silver").to_string();
    assert_eq!(post(core.clone(), job).await, StatusCode::OK);
    assert_eq!(post(core.clone(), "not json".into()).await, StatusCode::OK);
    assert_eq!(core.sent.lock().unwrap().len(), 1);
    let down = FakeCore {
        down: true,
        ..FakeCore::default()
    };
    assert_eq!(post(down, read).await, StatusCode::SERVICE_UNAVAILABLE);
}
