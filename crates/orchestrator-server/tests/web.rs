//! The people's web (decision 0011, step 17): its built files and the
//! page for every screen's path under the web route, the API's paths
//! never answered with the page, and the sign-in's code traded at a
//! stand-in provider with the people's client's secret.

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use orchestrator_server::{web_router, PeopleClient, Web, WebFiles};
use serde_json::{json, Value};
use tower::ServiceExt;

const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
const CALLBACK: &str = "https://qd.example/orchestrator/auth/callback";

fn built_web() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("qo-web-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("assets")).unwrap();
    std::fs::write(dir.join("index.html"), "<!doctype html><title>page</title>").unwrap();
    std::fs::write(dir.join("assets/app-1a2b.js"), "console.log(1)").unwrap();
    std::fs::write(dir.parent().unwrap().join("qo-web-outside.txt"), "no").unwrap();
    dir
}

fn app(dir: &std::path::Path, issuer: &str) -> Router {
    let people = Router::new().route("/api/v1/folders", get(|| async { "folders" }));
    let client = Arc::new(PeopleClient {
        http: reqwest::Client::new(),
        issuer: issuer.into(),
        id: "orchestrator".into(),
        secret: "people-secret".into(),
    });
    web_router(
        people,
        Web {
            client,
            files: WebFiles::new(dir),
        },
    )
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let headers = res.headers().clone();
    let body = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, headers, body.to_vec())
}

async fn get_path(app: &Router, path: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
    send(app, Request::get(path).body(Body::empty()).unwrap()).await
}

#[tokio::test]
async fn every_screens_path_gets_the_page_and_files_are_served() {
    let dir = built_web();
    let app = app(&dir, "https://qd.example/api");
    let page = b"<!doctype html><title>page</title>".to_vec();
    for path in [
        "/orchestrator/",
        "/orchestrator/runs/42",
        "/orchestrator/auth/callback",
    ] {
        let (status, headers, body) = get_path(&app, path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body, page, "{path}");
        assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
        assert!(headers[header::CONTENT_SECURITY_POLICY]
            .to_str()
            .unwrap()
            .contains("frame-ancestors 'self'"));
    }
    let (status, headers, body) = get_path(&app, "/orchestrator/assets/app-1a2b.js").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"console.log(1)");
    assert!(headers[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("text/javascript"));
    assert!(headers[header::CACHE_CONTROL]
        .to_str()
        .unwrap()
        .contains("immutable"));
    let (status, headers, _) = get_path(&app, "/orchestrator").await;
    assert_eq!(status, StatusCode::PERMANENT_REDIRECT);
    assert_eq!(headers[header::LOCATION], "/orchestrator/");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_apis_paths_and_missing_files_never_get_the_page() {
    let dir = built_web();
    let app = app(&dir, "https://qd.example/api");
    let (status, _, body) = get_path(&app, "/orchestrator/api/v1/folders").await;
    assert_eq!((status, body.as_slice()), (StatusCode::OK, &b"folders"[..]));
    for path in [
        "/orchestrator/api/v1/nothing",
        "/orchestrator/api",
        "/orchestrator/assets/gone.js",
    ] {
        let (status, _, body) = get_path(&app, path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert!(v["error"].is_string(), "{path}");
    }
    for path in [
        "/orchestrator/../qo-web-outside.txt",
        "/orchestrator/%2e%2e/qo-web-outside.txt",
    ] {
        let (_, _, body) = get_path(&app, path).await;
        assert_ne!(body, b"no", "{path}");
    }
    let post = Request::post("/orchestrator/runs")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, post).await.0, StatusCode::METHOD_NOT_ALLOWED);
    let gone = std::env::temp_dir().join("qo-web-not-built");
    let (status, _, _) = get_path(&self::app(&gone, "https://x"), "/orchestrator/").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What the stand-in provider was sent.
#[derive(Default)]
struct Seen {
    basic: Option<String>,
    form: Vec<(String, String)>,
}

async fn provider_token(
    State(seen): State<Arc<Mutex<Seen>>>,
    headers: HeaderMap,
    Form(form): Form<Vec<(String, String)>>,
) -> (StatusCode, Json<Value>) {
    let refused = form.iter().any(|(k, v)| k == "code" && v == "used");
    let mut s = seen.lock().unwrap();
    s.basic = headers
        .get(header::AUTHORIZATION)
        .map(|v| v.to_str().unwrap().to_string());
    s.form = form;
    if refused {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        );
    }
    let token = json!({"access_token": "at-1", "expires_in": 900, "id_token": "id-1", "token_type": "Bearer"});
    (StatusCode::OK, Json(token))
}

async fn provider() -> (String, Arc<Mutex<Seen>>) {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let app = Router::new()
        .route("/api/oauth/token", post(provider_token))
        .with_state(Arc::clone(&seen));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (format!("http://{addr}/api"), seen)
}

fn exchange(code: &str, redirect_uri: &str) -> Request<Body> {
    let body = json!({"code": code, "code_verifier": VERIFIER, "redirect_uri": redirect_uri});
    Request::post("/orchestrator/auth/token")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn a_code_is_traded_with_the_clients_secret_and_only_the_access_token_comes_back() {
    let dir = built_web();
    let (issuer, seen) = provider().await;
    let app = app(&dir, &issuer);
    let (status, _, body) = get_path(&app, "/orchestrator/auth/config").await;
    assert_eq!(status, StatusCode::OK);
    let config: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        config,
        json!({"authorization_endpoint": format!("{issuer}/oauth/authorize"), "client_id": "orchestrator"})
    );
    let (status, _, body) = send(&app, exchange("c0de", CALLBACK)).await;
    assert_eq!(status, StatusCode::OK);
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(answer, json!({"access_token": "at-1", "expires_in": 900}));
    {
        let s = seen.lock().unwrap();
        // base64("orchestrator:people-secret")
        assert_eq!(
            s.basic.as_deref(),
            Some("Basic b3JjaGVzdHJhdG9yOnBlb3BsZS1zZWNyZXQ=")
        );
        let field = |k: &str| s.form.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(field("grant_type"), Some("authorization_code"));
        assert_eq!(field("code"), Some("c0de"));
        assert_eq!(field("code_verifier"), Some(VERIFIER));
        assert_eq!(field("redirect_uri"), Some(CALLBACK));
    }
    let (status, _, _) = send(&app, exchange("used", CALLBACK)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "the provider refused it");
    seen.lock().unwrap().form.clear();
    let other = "https://qd.example/elsewhere/auth/callback";
    let (status, _, _) = send(&app, exchange("c0de", other)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(seen.lock().unwrap().form.is_empty(), "nothing was sent");
    let down = self::app(&dir, "http://127.0.0.1:9/api");
    let (status, _, _) = send(&down, exchange("c0de", CALLBACK)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    std::fs::remove_dir_all(&dir).unwrap();
}
