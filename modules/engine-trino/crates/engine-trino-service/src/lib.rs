//! engine-trino's services and their adapters (decision 0011): the core's
//! routes for the job runner and the rules service over mTLS with the
//! machine's certificate, and Trino's protocol through `trino-client`.
//!
//! The quality module's routes (core decision 0107: quality left the core;
//! on the `internal` entry point, under `QUALITY_URL`, by default the
//! quality module's prefix on the core's host), each called with a machine
//! token of the module's OIDC client for the audience `core` (core decision
//! 0090, ruling 97; client credentials at the provider), which quality
//! checks against the provider's keys:
//!
//! | Call | Answer |
//! | --- | --- |
//! | `POST /internal/quality/v1/runs/{run}/bundle` `{kind, dataset?, cut?, source?, attempt}` | `{"job_id", "digest", "bundle": <compact JWS>}` |
//! | `POST /internal/quality/v1/runs/{run}/trino-token` `{"user": "rules" \| "report" \| "maint" \| "extract" \| "source"}` | `{"access_token": <JWT>, "expires_in"}` |
//! | `POST /internal/quality/v1/runs/{run}/source-secrets` | `{"current": {<name>: <value>}, "previous": {…} \| null}` |
//! | `POST /internal/quality/v1/runs/{run}/rows` `{statement, columns?, rows}` | `204`; a values read's rows, before the report (`columns`, the answer's names, for a text read only) |
//! | `POST /internal/quality/v1/runs/{run}/document` | `{"document"}` once; `410 gone` after (an `entity_key` run's typed document, never logged) |
//! | `POST /internal/quality/v1/runs/{run}/report` `{digest, state, statements, snapshots, error_class?}` | `204`; `409 already_reported` when kept before |
//! | `GET /internal/quality/v1/job-grants` | `{"grants": [<neutral grant>…]}` |
//! | `POST /internal/quality/v1/silver-reads` `{query_id, user, created_at, statement_digest, rows, client_address?, source?, reads}` | `{"recorded", "already"}` (a person's read of silver, [`events`]) |
//!
//! The bundles' keys are the quality module's JWKS
//! (`GET /internal/quality/v1/jwks`, ES256), not the provider's.

use async_trait::async_trait;
use engine_runner::PortToken;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::Mutex;
use trino_runner::{
    Core, CoreError, Credential, Delivery, Document, JobRequest, JobToken, Keys, RunReport,
    SignedBundle, TrinoUser,
};

pub mod dns;
mod env;
pub mod events;
pub mod guard;
pub mod rules;
mod trino;

pub use env::{
    core_from_env, machine_client, machine_client_credentials, quality_url, setting, setting_or,
};
pub use trino::ClientTrino;

/// The module's OIDC machine client (decision 0009): its id and secret.
#[derive(Clone)]
pub struct MachineClient {
    pub id: String,
    pub secret: String,
}

impl std::fmt::Debug for MachineClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MachineClient")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// The audience of the core's job routes (core decision 0090, ruling 97:
/// every `/internal/quality/v1/*` call).
pub const JOBS_AUDIENCE: &str = "core";
/// The audience of the core's job grants route, the same (ruling 97).
pub const GRANTS_AUDIENCE: &str = JOBS_AUDIENCE;
/// The audience of the engine port: the `token-audience` the orchestrator
/// declares for the capability `orchestration`.
pub const ORCHESTRATION_AUDIENCE: &str = "orchestrator";

/// The core's routes for the job runner and the rules service.
#[derive(Debug, Clone)]
pub struct HttpCore {
    http: reqwest::Client,
    base: String,
    issuer: String,
    client: MachineClient,
    /// The machine token and when it is no longer used.
    /// The machine tokens by audience, each until it is no longer used.
    tokens: std::sync::Arc<Mutex<BTreeMap<&'static str, (String, tokio::time::Instant)>>>,
}

/// The machines of role `trino-worker` in a `GET /v1/machines` answer
/// (every machine not retired); `None` when it is not one.
#[must_use]
pub fn trino_workers_in(answer: &Value) -> Option<u32> {
    let machines = answer["machines"].as_array()?;
    let n = machines
        .iter()
        .filter(|m| m["role"] == "trino-worker")
        .count();
    u32::try_from(n).ok()
}

fn failed(what: &str, e: reqwest::Error) -> CoreError {
    CoreError::down(format!("{what}: {}", e.without_url()))
}

impl HttpCore {
    /// The core at `base` (its internal entry point, `/api`), its provider
    /// at `issuer`.
    #[must_use]
    pub fn new(http: reqwest::Client, base: &str, issuer: &str, client: MachineClient) -> Self {
        Self {
            http,
            base: base.trim_end_matches('/').to_string(),
            issuer: issuer.trim_end_matches('/').to_string(),
            client,
            tokens: std::sync::Arc::default(),
        }
    }

    /// A machine token for `audience`, kept until a minute before it
    /// expires.
    async fn machine_token(&self, audience: &'static str) -> Result<String, CoreError> {
        let mut held = self.tokens.lock().await;
        if let Some((t, until)) = held.get(audience) {
            if tokio::time::Instant::now() < *until {
                return Ok(t.clone());
            }
        }
        let res = self
            .http
            .post(format!("{}/oauth/token", self.issuer))
            .basic_auth(&self.client.id, Some(&self.client.secret))
            .form(&[("grant_type", "client_credentials"), ("audience", audience)])
            .send()
            .await
            .map_err(|e| failed("token", e))?;
        if !res.status().is_success() {
            // The provider refusing the machine client itself (400, 401:
            // `invalid_client`) is its configuration: refused for good.
            let status = res.status().as_u16();
            let mut e = CoreError::answered("token", status);
            e.refused |= status == 401;
            return Err(e);
        }
        let v: Value = res.json().await.map_err(|e| failed("token", e))?;
        let token = v["access_token"]
            .as_str()
            .ok_or_else(|| CoreError::down("token: shape"))?
            .to_string();
        let secs = v["expires_in"]
            .as_u64()
            .unwrap_or(300)
            .saturating_sub(60)
            .max(10);
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(secs);
        held.insert(audience, (token.clone(), until));
        Ok(token)
    }

    /// How many of the core's live machines (`GET <core>/v1/machines`, `core`
    /// its internal entry point ending in `/api`) are Trino workers; `None`
    /// without an answer.
    pub async fn trino_workers(&self, core: &str) -> Option<u32> {
        let token = self.machine_token(JOBS_AUDIENCE).await.ok()?;
        let res = self
            .http
            .get(format!("{}/v1/machines", core.trim_end_matches('/')))
            .bearer_auth(token)
            .send()
            .await
            .ok()?;
        if !res.status().is_success() {
            return None;
        }
        trino_workers_in(&res.json::<Value>().await.ok()?)
    }

    /// The core's answer `status` to `call` as an error. A 401 means the
    /// core no longer takes the machine token held for `audience`: it is
    /// dropped, so that the next call (a repeated run) asks a new one.
    async fn answered(
        &self,
        audience: &'static str,
        call: &str,
        status: reqwest::StatusCode,
    ) -> CoreError {
        if status == reqwest::StatusCode::UNAUTHORIZED {
            self.tokens.lock().await.remove(audience);
        }
        CoreError::answered(call, status.as_u16())
    }

    async fn get(&self, path: &str, body: Option<Value>) -> Result<Value, CoreError> {
        self.call(JOBS_AUDIENCE, path, body).await
    }

    async fn call(
        &self,
        audience: &'static str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, CoreError> {
        let url = format!("{}{path}", self.base);
        let req = match body {
            Some(b) => self.http.post(url).json(&b),
            None => self.http.get(url),
        };
        let res = req
            .bearer_auth(self.machine_token(audience).await?)
            .send()
            .await
            .map_err(|e| failed(path, e))?;
        let status = res.status();
        if !status.is_success() {
            let e = self.answered(audience, path, status).await;
            if !status.is_client_error() {
                return Err(e);
            }
            // The refusal's class, a name only (`CoreError::with_class`).
            let body = res.json::<Value>().await.ok();
            return Err(e.with_class(body.as_ref().and_then(|v| v["error"].as_str())));
        }
        res.json().await.map_err(|e| failed(path, e))
    }

    /// Posts a run's report or rows: kept, refused for good (a 4xx but
    /// 408 and 429, by the core's error name; `already_reported` is kept
    /// for a report), or not answered.
    async fn post_kept(
        &self,
        path: &str,
        body: &impl serde::Serialize,
        report: bool,
    ) -> Result<Delivery, CoreError> {
        let res = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(self.machine_token(JOBS_AUDIENCE).await?)
            .json(body)
            .send()
            .await
            .map_err(|e| failed(path, e))?;
        let status = res.status();
        if status.is_success() {
            return Ok(Delivery::Kept);
        }
        let retried = status.is_server_error() || matches!(status.as_u16(), 408 | 429);
        if retried || !status.is_client_error() || status.as_u16() == 401 {
            return Err(self.answered(JOBS_AUDIENCE, path, status).await);
        }
        let error = res
            .json::<Value>()
            .await
            .ok()
            .and_then(|v| v["error"].as_str().map(str::to_string))
            // A name only: nothing else of the core's answer reaches a log.
            .filter(|e| e.len() <= 64 && e.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
            .unwrap_or_else(|| format!("http_{}", status.as_u16()));
        Ok(if report && error == "already_reported" {
            Delivery::Kept
        } else {
            Delivery::Refused(error)
        })
    }

    /// The core's neutral grants for the job users.
    pub async fn grants(&self) -> Result<Vec<trino_rules::Grant>, CoreError> {
        let v = self
            .call(GRANTS_AUDIENCE, "/internal/quality/v1/job-grants", None)
            .await?;
        serde_json::from_value(v["grants"].clone()).map_err(|_| CoreError::down("grants: shape"))
    }
}

/// The module's machine token for the engine port, from the same machine
/// client and provider as the core's calls. A token that cannot be had is
/// none: the engine port then takes the machine's certificate alone.
#[async_trait]
impl PortToken for HttpCore {
    async fn token(&self) -> Option<String> {
        match self.machine_token(ORCHESTRATION_AUDIENCE).await {
            Ok(token) => Some(token),
            Err(e) => {
                tracing::debug!(error = %e, "no machine token for the engine port");
                None
            }
        }
    }
}

/// A run's route on the core, for a run id that is safe in a path.
fn run_path(run: &str, what: &str) -> Result<String, CoreError> {
    let safe = !run.is_empty()
        && run.len() <= 64
        && run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if safe {
        Ok(format!("/internal/quality/v1/runs/{run}/{what}"))
    } else {
        Err(CoreError::invalid("not a run id"))
    }
}

/// A source's extra credentials by name: the current ones and, for one
/// retry on a refused login, the previous ones.
#[derive(Deserialize)]
struct WireSecrets {
    current: BTreeMap<String, String>,
    #[serde(default)]
    previous: Option<BTreeMap<String, String>>,
}

#[async_trait]
impl Core for HttpCore {
    async fn bundle(&self, run: &str, job: &JobRequest) -> Result<SignedBundle, CoreError> {
        let mut body = json!({"kind": job.kind, "dataset": job.dataset, "cut": job.cut,
            "attempt": job.attempt});
        if let Some(source) = &job.source {
            body["source"] = json!(source);
        }
        let v = self.get(&run_path(run, "bundle")?, Some(body)).await?;
        match (v["bundle"].as_str(), v["digest"].as_str()) {
            (Some(jws), Some(digest)) => Ok(SignedBundle {
                jws: jws.to_string(),
                digest: digest.to_string(),
            }),
            _ => Err(CoreError::down("bundle: shape")),
        }
    }

    async fn keys(&self) -> Result<Keys, CoreError> {
        let res = self
            .http
            .get(format!("{}/internal/quality/v1/jwks", self.base))
            .send()
            .await
            .map_err(|e| failed("jwks", e))?;
        if !res.status().is_success() {
            return Err(CoreError::answered("jwks", res.status().as_u16()));
        }
        let v: Value = res.json().await.map_err(|e| failed("jwks", e))?;
        Ok(Keys::from_jwks(&v))
    }

    async fn token(&self, job: &str, user: TrinoUser) -> Result<JobToken, CoreError> {
        let body = json!({"user": user.as_str()});
        let v = self.get(&run_path(job, "trino-token")?, Some(body)).await?;
        match (v["access_token"].as_str(), v["expires_in"].as_u64()) {
            (Some(token), Some(secs)) => Ok(JobToken {
                token: token.to_string(),
                expires_in: Duration::from_secs(secs),
            }),
            _ => Err(CoreError::down("token: shape")),
        }
    }

    async fn report(&self, job: &str, report: &RunReport) -> Result<Delivery, CoreError> {
        self.post_kept(&run_path(job, "report")?, report, true)
            .await
    }

    async fn rows(
        &self,
        job: &str,
        statement: &str,
        columns: Option<&[String]>,
        rows: &[Vec<Value>],
    ) -> Result<Delivery, CoreError> {
        let mut body = json!({"statement": statement, "rows": rows});
        if let Some(names) = columns {
            body["columns"] = json!(names);
        }
        self.post_kept(&run_path(job, "rows")?, &body, false).await
    }

    async fn document(&self, job: &str) -> Result<Option<Document>, CoreError> {
        let path = run_path(job, "document")?;
        let res = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(self.machine_token(JOBS_AUDIENCE).await?)
            .json(&json!({}))
            .send()
            .await
            .map_err(|e| failed("document", e))?;
        match res.status().as_u16() {
            410 => return Ok(None),
            _ if !res.status().is_success() => {
                return Err(self.answered(JOBS_AUDIENCE, "document", res.status()).await);
            }
            _ => {}
        }
        // A fixed error only: nothing of the answer reaches a log.
        let v: Value = res
            .json()
            .await
            .map_err(|_| CoreError::down("document: shape"))?;
        match v {
            Value::Object(mut o) => match o.remove("document") {
                Some(Value::String(d)) => Ok(Some(Document::new(d))),
                _ => Err(CoreError::down("document: shape")),
            },
            _ => Err(CoreError::down("document: shape")),
        }
    }

    async fn credentials(&self, job: &str) -> Result<Vec<Credential>, CoreError> {
        let v = self
            .get(&run_path(job, "source-secrets")?, Some(json!({})))
            .await?;
        let mut s: WireSecrets =
            serde_json::from_value(v).map_err(|_| CoreError::down("source secrets: shape"))?;
        Ok(s.current
            .into_iter()
            .map(|(name, current)| Credential {
                previous: s.previous.as_mut().and_then(|p| p.remove(&name)),
                name,
                current,
            })
            .collect())
    }
}
