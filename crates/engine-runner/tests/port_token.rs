//! The module's machine token on the engine port: sent as a bearer when the
//! runner has one, left out otherwise; the orchestrator records the module
//! it names at registration (decision 0015).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::HeaderMap;
use axum::routing::put;
use axum::{Json, Router};
use engine_port::{Descriptor, Registered, RunKind, PORT};
use engine_runner::{HttpOrchestrator, Orchestrator, PortToken};
use orchestration_model::{EngineName, Line};
use orchestrator_postgres::PgStore;
use orchestrator_server::{router, Authenticate, EnginePort, Machine, PortState, SystemClock};
use serde_json::json;
use sqlx::PgPool;
use testcontainers::runners::AsyncRunner;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;

const TOKEN: &str = "module-token";

struct Fixed(Option<&'static str>);

#[async_trait]
impl PortToken for Fixed {
    async fn token(&self) -> Option<String> {
        self.0.map(str::to_string)
    }
}

fn descriptor() -> Descriptor {
    Descriptor {
        engine: EngineName::new("engine-a").unwrap(),
        line: Line::new("-").unwrap(),
        engine_version: "1.0.0".into(),
        port: PORT,
        kinds: vec![RunKind {
            name: "job".into(),
            parameters: json!({"type": "object"}),
        }],
        concurrency: 1,
    }
}

/// The `authorization` header of each registration a stand-in port got.
async fn seen_with(token: Option<Arc<dyn PortToken>>) -> Vec<Option<String>> {
    let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
    let kept = seen.clone();
    let app = Router::new().route(
        "/internal/engines/{engine}/{line}",
        put(move |headers: HeaderMap| async move {
            let auth = headers
                .get("authorization")
                .map(|v| v.to_str().unwrap().to_string());
            kept.lock().unwrap().push(auth);
            Json(Registered::for_port(PORT))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let mut orchestrator =
        HttpOrchestrator::new(reqwest::Client::new(), &format!("http://{address}"));
    if let Some(t) = token {
        orchestrator = orchestrator.with_token(t);
    }
    orchestrator.register(&descriptor()).await.unwrap();
    let all = seen.lock().unwrap().clone();
    all
}

#[tokio::test]
async fn the_token_is_sent_when_there_is_one() {
    let seen = seen_with(Some(Arc::new(Fixed(Some(TOKEN))))).await;
    assert_eq!(seen, [Some(format!("Bearer {TOKEN}"))]);
}

#[tokio::test]
async fn no_token_source_sends_no_header() {
    assert_eq!(seen_with(None).await, [None]);
}

#[tokio::test]
async fn a_source_without_a_token_sends_no_header() {
    assert_eq!(seen_with(Some(Arc::new(Fixed(None)))).await, [None]);
}

/// The machine named in `x-test-machine`; the module `engine-a` for the
/// bearer [`TOKEN`]: only tests read them.
struct TestCaller;

#[async_trait]
impl Authenticate for TestCaller {
    async fn machine(&self, headers: &HeaderMap) -> Option<Machine> {
        let name = headers.get("x-test-machine")?.to_str().ok()?;
        Some(Machine(name.to_string()))
    }

    async fn module(&self, headers: &HeaderMap) -> Option<String> {
        let bearer = headers.get("authorization")?.to_str().ok()?;
        (bearer == format!("Bearer {TOKEN}")).then(|| "engine-a".to_string())
    }
}

#[tokio::test]
async fn registration_records_the_tokens_module() {
    let container = Postgres::default()
        .with_name("postgres")
        .with_tag("16-alpine")
        .with_container_name(format!("qo-test-{}", uuid::Uuid::new_v4().simple()))
        .start()
        .await
        .expect("PostgreSQL starts (is Docker running?)");
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let pool = PgPool::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
    ))
    .await
    .unwrap();
    orchestrator_postgres::migrate(&pool).await.unwrap();
    let store = PgStore::new(pool.clone());
    let state = PortState {
        port: EnginePort::new(store, SystemClock),
        auth: Arc::new(TestCaller),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router(Arc::new(state));
    tokio::spawn(async move { axum::serve(listener, app).await });

    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("x-test-machine", "machine-1".parse().unwrap());
    let client = reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap();
    let orchestrator = HttpOrchestrator::new(client, &format!("http://{address}"))
        .with_token(Arc::new(Fixed(Some(TOKEN))));
    orchestrator.register(&descriptor()).await.unwrap();

    let engines: Vec<Option<String>> = sqlx::query_scalar("SELECT module FROM engines")
        .fetch_all(&pool)
        .await
        .unwrap();
    let runners: Vec<Option<String>> = sqlx::query_scalar("SELECT module FROM runners")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(engines, [Some("engine-a".to_string())]);
    assert_eq!(runners, [Some("engine-a".to_string())]);
}
