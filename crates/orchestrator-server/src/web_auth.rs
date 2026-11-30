//! People sign in to the web with the core's provider (decision 0011, step
//! 17; quality-sdk decision 0009): the authorization code with PKCE, of
//! the people's client the module declares.
//!
//! | Call                       | Does                                                    |
//! | -------------------------- | ------------------------------------------------------- |
//! | `GET /auth/config`         | the provider's authorize endpoint and the client's id   |
//! | `POST /auth/token`         | trades a code and its verifier for an access token      |
//!
//! The people's client is confidential: the page keeps the PKCE verifier,
//! the server adds the client's secret, which never leaves it. The answer
//! carries the access token and its life only (no refresh tokens exist);
//! the page sends it to the people's API, which checks it as any other.
//! Neither the code, the verifier nor a token is ever logged.

use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::people_http::error;

/// The path a person comes back to from the provider (the manifest's
/// `oidc.people.redirect_paths`).
pub const CALLBACK_PATH: &str = "/orchestrator/auth/callback";

/// The people's client, as the server signs people in with it.
pub struct PeopleClient {
    pub http: reqwest::Client,
    pub issuer: String,
    pub id: String,
    pub secret: String,
}

impl std::fmt::Debug for PeopleClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeopleClient")
            .field("issuer", &self.issuer)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl PeopleClient {
    fn endpoint(&self, path: &str) -> String {
        format!("{}{path}", self.issuer.trim_end_matches('/'))
    }
}

/// The sign-in's routes, nested under the web route.
pub fn auth_router(client: Arc<PeopleClient>) -> Router {
    Router::new()
        .route("/auth/config", get(config))
        .route("/auth/token", post(token))
        .with_state(client)
}

async fn config(State(c): State<Arc<PeopleClient>>) -> Response {
    Json(json!({
        "authorization_endpoint": c.endpoint("/oauth/authorize"),
        "client_id": c.id,
    }))
    .into_response()
}

/// A code the provider sent back, with the page's PKCE verifier and the
/// redirect URI it was asked with.
#[derive(Deserialize)]
struct CodeExchange {
    code: String,
    code_verifier: String,
    redirect_uri: String,
}

impl CodeExchange {
    /// Whether it may be sent to the provider: a code, a verifier of RFC
    /// 7636's form, and this module's callback over HTTPS.
    fn valid(&self) -> bool {
        let verifier = (43..=128).contains(&self.code_verifier.len())
            && self
                .code_verifier
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'));
        let code =
            (1..=512).contains(&self.code.len()) && self.code.bytes().all(|b| b.is_ascii_graphic());
        let callback = self
            .redirect_uri
            .strip_prefix("https://")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(host, path)| {
                !host.is_empty()
                    && !host.contains('@')
                    && CALLBACK_PATH.strip_prefix('/') == Some(path)
            });
        verifier && code && callback
    }
}

async fn token(
    State(c): State<Arc<PeopleClient>>,
    body: Result<Json<CodeExchange>, JsonRejection>,
) -> Response {
    let Ok(Json(req)) = body else {
        return error(StatusCode::BAD_REQUEST, "not a sign-in");
    };
    if !req.valid() {
        return error(StatusCode::BAD_REQUEST, "not a sign-in");
    }
    let sent = c
        .http
        .post(c.endpoint("/oauth/token"))
        .basic_auth(&c.id, Some(&c.secret))
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", req.code.as_str()),
            ("redirect_uri", req.redirect_uri.as_str()),
            ("code_verifier", req.code_verifier.as_str()),
        ])
        .send()
        .await;
    let res = match sent {
        Ok(res) => res,
        Err(e) => {
            tracing::warn!("sign-in: the provider was not reached: {}", e.without_url());
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "the sign-in is unavailable",
            );
        }
    };
    let status = res.status();
    if status.is_client_error() {
        tracing::info!(
            status = status.as_u16(),
            "sign-in: the provider refused a code"
        );
        return error(StatusCode::BAD_REQUEST, "the sign-in was refused");
    }
    let body: Option<Value> = if status.is_success() {
        res.json().await.ok()
    } else {
        None
    };
    let access = body.as_ref().and_then(|v| {
        let token = v.get("access_token")?.as_str()?;
        let secs = v.get("expires_in").and_then(Value::as_u64).unwrap_or(300);
        Some(json!({ "access_token": token, "expires_in": secs }))
    });
    match access {
        Some(answer) => Json(answer).into_response(),
        None => {
            tracing::warn!(
                status = status.as_u16(),
                "sign-in: no token from the provider"
            );
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "the sign-in is unavailable",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exchange(code: &str, verifier: &str, uri: &str) -> CodeExchange {
        CodeExchange {
            code: code.into(),
            code_verifier: verifier.into(),
            redirect_uri: uri.into(),
        }
    }

    #[test]
    fn a_code_goes_to_the_provider_only_for_this_modules_callback() {
        let v = "a".repeat(43);
        let ok = "https://qd.example/orchestrator/auth/callback";
        assert!(exchange("c0de", &v, ok).valid());
        for uri in [
            "http://qd.example/orchestrator/auth/callback",
            "https://qd.example/other/auth/callback",
            "https://evil@qd.example/orchestrator/auth/callback",
            "https:///orchestrator/auth/callback",
            "https://qd.example/orchestrator/auth/callback?x=1",
        ] {
            assert!(!exchange("c0de", &v, uri).valid(), "{uri}");
        }
        assert!(!exchange("c0de", &"a".repeat(42), ok).valid());
        assert!(!exchange("c0de", &format!("{v}+"), ok).valid());
        assert!(!exchange("", &v, ok).valid());
    }
}
