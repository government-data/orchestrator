//! How the adapter tells a core that refuses for good from one that does
//! not answer (decision 0011, ruling of 2026-12-01): a 4xx is refused, but
//! 401 (the held token, dropped so the next call asks a new one), 408 and
//! 429; the provider refusing the machine client itself is refused.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use engine_trino_service::{HttpCore, MachineClient};
use serde_json::json;
use trino_runner::{Core, JobRequest};

const RUN: &str = "00000000-0000-4000-8000-00000000000a";

/// The statuses each route answers in turn (200 once they run out), and
/// how many machine tokens were asked.
#[derive(Clone, Default)]
struct Stand {
    bundle: Arc<Mutex<Vec<u16>>>,
    jwks: Arc<Mutex<Vec<u16>>>,
    token: Arc<Mutex<Vec<u16>>>,
    tokens_asked: Arc<Mutex<u32>>,
}

fn next(answers: &Mutex<Vec<u16>>) -> StatusCode {
    let mut a = answers.lock().unwrap();
    StatusCode::from_u16(if a.is_empty() { 200 } else { a.remove(0) }).unwrap()
}

async fn core(stand: Stand) -> HttpCore {
    let app = Router::new()
        .route(
            "/api/internal/quality/v1/runs/{run}/bundle",
            post(|State(s): State<Stand>| async move {
                let code = next(&s.bundle);
                let body = json!({"bundle": "h.p.s", "digest": "ab", "error": "not_compiled"});
                (code, Json(body))
            }),
        )
        .route(
            "/api/internal/quality/v1/jwks",
            get(|State(s): State<Stand>| async move { (next(&s.jwks), Json(json!({"keys": []}))) }),
        )
        .route(
            "/oauth/token",
            post(|State(s): State<Stand>| async move {
                *s.tokens_asked.lock().unwrap() += 1;
                let body = json!({"access_token": "machine", "expires_in": 300});
                (next(&s.token), Json(body))
            }),
        )
        .with_state(stand);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let client = MachineClient {
        id: "engine-trino-machine".into(),
        secret: "s".into(),
    };
    HttpCore::new(
        reqwest::Client::new(),
        &format!("http://{addr}/api/"),
        &format!("http://{addr}"),
        client,
    )
}

fn job() -> JobRequest {
    JobRequest {
        kind: "evaluate".into(),
        dataset: Some("loans".into()),
        cut: None,
        source: None,
        attempt: 1,
    }
}

#[tokio::test]
async fn a_lasting_4xx_is_refused_and_a_passing_one_is_not() {
    let stand = Stand::default();
    *stand.bundle.lock().unwrap() = vec![422, 403, 404, 408, 429, 500, 503];
    let c = core(stand).await;
    let mut seen = vec![];
    for _ in 0..7 {
        let e = c.bundle(RUN, &job()).await.unwrap_err();
        seen.push((e.status, e.refused));
    }
    assert_eq!(
        seen,
        [
            (Some(422), true),
            (Some(403), true),
            (Some(404), true),
            (Some(408), false),
            (Some(429), false),
            (Some(500), false),
            (Some(503), false),
        ]
    );
    let e = c.bundle("../x", &job()).await.unwrap_err();
    assert!(e.refused, "not a run id");
    assert!(!e.what.contains("not_compiled"), "no body in the error");
}

#[tokio::test]
async fn a_refusal_carries_the_class_the_core_named_and_nothing_else() {
    let stand = Stand::default();
    *stand.bundle.lock().unwrap() = vec![422, 503];
    let c = core(stand).await;
    let refused = c.bundle(RUN, &job()).await.unwrap_err();
    assert_eq!(refused.class.as_deref(), Some("not_compiled"));
    assert_eq!(
        refused.to_string(),
        format!("{}, not_compiled", refused.what)
    );
    let down = c.bundle(RUN, &job()).await.unwrap_err();
    assert_eq!(down.class, None, "only a 4xx names a class");
}

#[tokio::test]
async fn a_401_drops_the_held_token_and_is_asked_again() {
    let stand = Stand::default();
    *stand.bundle.lock().unwrap() = vec![401];
    let c = core(stand.clone()).await;
    let e = c.bundle(RUN, &job()).await.unwrap_err();
    assert_eq!((e.status, e.refused), (Some(401), false));
    assert!(c.bundle(RUN, &job()).await.is_ok());
    assert_eq!(*stand.tokens_asked.lock().unwrap(), 2, "a new token");
}

#[tokio::test]
async fn the_provider_refusing_the_machine_client_is_refused() {
    for (status, refused) in [(401, true), (400, true), (429, false), (503, false)] {
        let stand = Stand::default();
        *stand.token.lock().unwrap() = vec![status];
        let c = core(stand).await;
        let e = c.bundle(RUN, &job()).await.unwrap_err();
        assert_eq!((e.status, e.refused), (Some(status), refused), "{status}");
    }
    let stand = Stand::default();
    *stand.jwks.lock().unwrap() = vec![404];
    let e = core(stand).await.keys().await.unwrap_err();
    assert!(e.refused);
}
