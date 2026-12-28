//! The bell over the core's API (`{core}/v1/notifications/{key}`) with the
//! module's machine token, and the rounds: every few seconds what changed
//! is sent. A core without the route (no feature `notifications`: 404) is
//! asked again an hour later; one that does not answer, half a minute
//! later. Nothing waits for the bell: a failed round only logs. What the
//! core refused is sent again an hour later.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use orchestrator_postgres::PgStore;
use reqwest::Method;
use serde_json::Value;

use super::reconcile::{round, Bell, BellError};
use crate::{Clock, CoreToken, SystemClock};

/// The core's notifications for the module's machine client.
#[derive(Debug, Clone)]
pub struct HttpBell {
    http: reqwest::Client,
    base: String,
    token: Arc<CoreToken>,
}

impl HttpBell {
    /// The core at `base` (its API on the internal entry point, ending in
    /// `/api`), over `http` (the machine's certificate).
    #[must_use]
    pub fn new(http: reqwest::Client, base: &str, token: Arc<CoreToken>) -> Self {
        Self {
            http,
            base: format!("{}/v1/notifications", base.trim_end_matches('/')),
            token,
        }
    }

    async fn call(&self, method: Method, key: &str, body: Option<&Value>) -> Result<(), BellError> {
        let token = self
            .token
            .get()
            .await
            .ok_or_else(|| BellError::Down("no token from the provider".into()))?;
        let url = format!("{}/{key}", self.base);
        let mut req =
            crate::request_id::forward(self.http.request(method, &url)).bearer_auth(token);
        if let Some(b) = body {
            req = req.json(b);
        }
        let res = req
            .send()
            .await
            .map_err(|e| BellError::Down(e.without_url().to_string()))?;
        let status = res.status().as_u16();
        match status {
            200..=299 => Ok(()),
            404 | 405 => Err(BellError::Missing),
            400 | 403 | 422 => {
                let why = res.text().await.unwrap_or_default();
                Err(BellError::Refused(format!(
                    "HTTP {status}: {}",
                    super::clip(&why, 300)
                )))
            }
            401 => {
                self.token.forget().await;
                Err(BellError::Down("HTTP 401".into()))
            }
            other => Err(BellError::Down(format!("HTTP {other}"))),
        }
    }
}

#[async_trait]
impl Bell for HttpBell {
    async fn put(&self, key: &str, body: &Value) -> Result<(), BellError> {
        self.call(Method::PUT, key, Some(body)).await
    }

    async fn remove(&self, key: &str) -> Result<(), BellError> {
        self.call(Method::DELETE, key, None).await
    }
}

/// The rounds, every `every` (5 s by default), until the task is dropped.
pub async fn spawn_notices(store: PgStore, bell: Arc<dyn Bell>, every: Duration) {
    let mut refused_at = std::time::Instant::now();
    loop {
        if refused_at.elapsed() >= Duration::from_secs(3600) {
            refused_at = std::time::Instant::now();
            if let Err(e) = super::reconcile::retry_refused(&store).await {
                tracing::warn!(error = %e, "notifications: refused ones not retried");
            }
        }
        let pause = match round(&store, &*bell, SystemClock.now()).await {
            Ok(r) if r.missing => {
                tracing::info!("notifications: the core has none: asked again in an hour");
                Duration::from_secs(3600)
            }
            Ok(r) if r.failed > 0 => Duration::from_secs(30).max(every),
            Ok(r) => {
                if r.sent + r.removed > 0 {
                    tracing::debug!(sent = r.sent, removed = r.removed, "notifications");
                }
                every
            }
            Err(e) => {
                tracing::warn!(error = %e, "notifications: a round failed");
                Duration::from_secs(30).max(every)
            }
        };
        tokio::time::sleep(pause).await;
    }
}
