//! The module's machine token for the engine port: asked of the provider
//! for the orchestrator's audience with the module's machine client, and
//! none when the provider refuses it.

use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use engine_runner::PortToken;
use engine_trino_service::{HttpCore, MachineClient, ORCHESTRATION_AUDIENCE};
use serde_json::json;

async fn core(app: Router) -> HttpCore {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let client = MachineClient {
        id: "engine-trino-machine".into(),
        secret: "s".into(),
    };
    HttpCore::new(
        reqwest::Client::new(),
        &format!("http://{addr}/api"),
        &format!("http://{addr}"),
        client,
    )
}

#[tokio::test]
async fn the_token_is_the_orchestrators_audience() {
    let app = Router::new().route(
        "/oauth/token",
        post(|body: String| async move {
            assert!(body.contains("grant_type=client_credentials"), "{body}");
            let aud = format!("audience={ORCHESTRATION_AUDIENCE}");
            let token = if body.contains(&aud) { "port" } else { "other" };
            Json(json!({"access_token": token, "expires_in": 300}))
        }),
    );
    let c = core(app).await;
    assert_eq!(PortToken::token(&c).await.as_deref(), Some("port"));
}

#[tokio::test]
async fn a_refused_token_is_none() {
    let app = Router::new().route("/oauth/token", post(|| async { StatusCode::UNAUTHORIZED }));
    let c = core(app).await;
    assert_eq!(PortToken::token(&c).await, None);
}
