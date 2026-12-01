//! Trino's query events (core decision 0089's amendment): a person's query
//! that read silver is reported to the core with its statement's digest,
//! never its text; a job's or Superset's query, or one on gold only, is
//! dropped; a report the core does not take is a 503, so the listener
//! sends the event again. Synthetic names only.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use engine_trino_service::events::{router, silver_report, SilverReports};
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

async fn post(core: FakeCore, body: String) -> StatusCode {
    router(core)
        .oneshot(
            Request::post("/events")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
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
