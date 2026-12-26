//! A module's chains left on the core's flow: listed while finished and
//! unlabelled, claimed by the module onto its own flows with their runs, so
//! a task's counts and last run include them; claims naming no flow of the
//! owner, or a chain already moved, are left out.

mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use common::core_token::CoreKey;
use common::harness;
use orchestrator_server::{chains_router, EnginePort, PortState, Scheduler, CLIENT_CERT_INFO};
use serde_json::{json, Value};
use tower::ServiceExt;

const CORE: &str = "Subject%3D%22O%3Dqd%2COU%3Dapp%2CCN%3Dmaster%22%3BSerialNumber%3D%221%22";

struct Core {
    app: axum::Router,
    key: CoreKey,
    clock: orchestrator_server::FixedClock,
}

async fn send(c: &Core, method: Method, path: &str, body: &Value) -> (StatusCode, Value) {
    let token = c.key.core_token(&c.clock);
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header(CLIENT_CERT_INFO, CORE)
        .header("authorization", format!("Bearer {token}"))
        .body(if body.is_null() {
            Body::empty()
        } else {
            Body::from(body.to_string())
        })
        .unwrap();
    let res = c.app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn declaration() -> Value {
    json!({
        "owner": "quality", "engine": "fake-engine", "line": "-", "timeout_secs": 3600,
        "folders": [{"key": "source:erp", "name": "Calidad · erp"}],
        "flows": [{"key": "dataset:clients", "folder": "source:erp", "name": "clients"},
                  {"key": "listing:erp", "folder": "source:erp", "name": "listado"}],
    })
}

/// A chain on the core's flow, as a module started it before it declared
/// its flows: no flow named, no labels.
fn old_chain(job: &str) -> Value {
    json!({
        "job_id": job,
        "steps": [
            {"kind": "catalog", "parameters": {"source": "erp"}},
            {"kind": "extract", "parameters": {"dataset": "clients", "cut": "2026-11-25",
                                               "source": "erp"}}
        ],
    })
}

/// Two finished chains of the module on the core's flow, as listed a page
/// of one at a time: their ids.
async fn two_strays(h: &common::Harness, c: &Core) -> [Value; 2] {
    for job in ["job-1", "job-2"] {
        let (status, started) = send(c, Method::POST, "/internal/chains", &old_chain(job)).await;
        assert_eq!(status, StatusCode::CREATED, "{started}");
    }
    Scheduler::new(h.store.clone(), h.clock.clone())
        .tick()
        .await
        .unwrap();

    // Open chains are not strays yet.
    let (status, listed) = send(
        c,
        Method::GET,
        "/internal/module-flows/strays",
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["strays"], json!([]));
    sqlx::query("UPDATE runs SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE chains SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();

    let (status, first) = send(
        c,
        Method::GET,
        "/internal/module-flows/strays?limit=1",
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["strays"].as_array().unwrap().len(), 1);
    assert_eq!(
        first["strays"][0]["steps"],
        json!([{"kind": "catalog", "source": "erp"},
               {"kind": "extract", "dataset": "clients", "cut": "2026-11-25", "source": "erp"}])
    );
    let next = first["next"].as_str().unwrap().to_string();
    let (_, second) = send(
        c,
        Method::GET,
        &format!(
            "/internal/module-flows/strays?limit=1&after={}",
            next.replace('+', "%2B").replace('|', "%7C")
        ),
        &Value::Null,
    )
    .await;
    assert_eq!(second["strays"].as_array().unwrap().len(), 1, "{second}");
    assert_ne!(
        second["strays"][0]["chain_id"],
        first["strays"][0]["chain_id"]
    );
    [
        first["strays"][0]["chain_id"].clone(),
        second["strays"][0]["chain_id"].clone(),
    ]
}

#[tokio::test]
async fn chains_left_on_the_core_flow_move_to_the_modules_task_with_their_runs() {
    let h = harness().await;
    h.register().await;
    let core_flow = h.flow("quality").await;
    h.store.set_core_flow(&core_flow.id).await.unwrap();
    let key = CoreKey::new();
    let c = Core {
        app: chains_router(Arc::new(PortState {
            port: EnginePort::new(h.store.clone(), h.clock.clone()),
            auth: Arc::new(key.caller(h.clock.clone())),
        })),
        key,
        clock: h.clock.clone(),
    };

    let ids = two_strays(&h, &c).await;

    let (status, done) = send(&c, Method::PUT, "/internal/module-flows", &declaration()).await;
    assert_eq!(status, StatusCode::OK, "{done}");
    let clients = done["flows"]["dataset:clients"]
        .as_str()
        .unwrap()
        .to_string();

    let labels = json!({"kind": "cut", "dataset": "clients", "cut": "2026-11-25", "source": "erp"});
    let claims = json!({"owner": "quality", "claims": [
        {"chain_id": ids[0], "key": "dataset:clients", "labels": labels},
        {"chain_id": ids[1], "key": "dataset:nope"},
    ]});
    let (status, adopted) = send(&c, Method::POST, "/internal/module-flows/strays", &claims).await;
    assert_eq!(status, StatusCode::OK, "{adopted}");
    assert_eq!(adopted["adopted"], 1, "no flow dataset:nope");
    let (_, again) = send(&c, Method::POST, "/internal/module-flows/strays", &claims).await;
    assert_eq!(again["adopted"], 0, "the first is no longer a stray");

    let sums = h.store.flow_summaries(None).await.unwrap();
    let of = |id: &str| sums.iter().find(|s| s.flow_id == id).unwrap().clone();
    let moved = of(&clients);
    assert_eq!(moved.counts.values().sum::<u64>(), 1, "the chain's run");
    assert!(moved.last_run.is_some());
    assert_eq!(
        of(&core_flow.id).counts.values().sum::<u64>(),
        1,
        "the other"
    );
    let (_, left) = send(
        &c,
        Method::GET,
        "/internal/module-flows/strays",
        &Value::Null,
    )
    .await;
    assert_eq!(left["strays"].as_array().unwrap().len(), 1);
    assert_eq!(left["next"], Value::Null);

    let bad = json!({"owner": "quality", "claims": [
        {"chain_id": ids[1], "key": "dataset:clients", "labels": {"Bad": "x"}}]});
    let (status, _) = send(&c, Method::POST, "/internal/module-flows/strays", &bad).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = send(
        &c,
        Method::GET,
        "/internal/module-flows/strays?after=garbage",
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}
