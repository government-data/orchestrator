//! The core starts a chain on demand (core decision 0090, step 19): _Run
//! now_ and the kinds a person asks for (a source's listing, a test of a
//! rule, a console query) reach the orchestrator as a call of the core's
//! machine on the `internal` entry point, with the core's own token
//! ([`crate::CoreCaller`], rulings 100 and 103). The core's job id is the
//! chain's origin, so the same job asked twice starts one chain.
//!
//! | Call | Answers |
//! | --- | --- |
//! | `POST /internal/chains` `{"job_id", "steps": [{"kind", "parameters", "setup"?: {"key", "fingerprint"}, "engine"?}], "flow"?: {"owner", "key"}, "labels"?: {name: text}}` | `201 {"chain_id"}` started; `200 {"chain_id"}` that job's chain, started before |
//!
//! A call from any other machine, or without the core's token, is `401`;
//! malformed steps or labels are `422`. With `flow`, the chain runs on that
//! module's flow (quality decision 0118, [`crate::module_flows`]): `409
//! {"error": "unknown_flow"}` while it is not declared. Without it, on the
//! core's flow: `503` with none yet (the core makes it at
//! `/internal/core-flow`). `labels` (at most 8; names `[a-z_]`, 1 to 32
//! bytes; texts 1 to 200 bytes) are shown with the chain's runs.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use engine_port::Refused;
use orchestration_model::{validate_steps, ChainStep, Trigger};
use orchestrator_postgres::NewChain;
use serde::Deserialize;
use serde_json::json;

use crate::{ApiError, Caller, Clock, EnginePort, Machine, PortError, PortState};

/// The prefix of a chain's origin for a job the core asked for.
pub const CORE_JOB_ORIGIN: &str = "core-job:";

/// Whether `id` is a core job's id: `[A-Za-z0-9_-]`, 1 to 128 bytes.
fn is_job_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The most labels a chain carries.
const MAX_LABELS: usize = 8;

/// Whether `name` may name a label: `[a-z_]`, 1 to 32 bytes.
#[must_use]
pub fn is_label_name(name: &str) -> bool {
    (1..=32).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
}

/// A module's flow, by its owner and key.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowRef {
    pub owner: String,
    pub key: String,
}

/// The core's chain request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainAsked {
    pub job_id: String,
    pub steps: Vec<ChainStep>,
    #[serde(default)]
    pub flow: Option<FlowRef>,
    #[serde(default)]
    pub labels: serde_json::Map<String, serde_json::Value>,
}

/// Why labels are refused, if they are.
fn labels_refused(labels: &serde_json::Map<String, serde_json::Value>) -> Option<String> {
    if labels.len() > MAX_LABELS {
        return Some(format!("labels: at most {MAX_LABELS}"));
    }
    labels.iter().find_map(|(name, value)| {
        let text = value.as_str().unwrap_or_default();
        (!is_label_name(name) || text.is_empty() || text.len() > 200)
            .then(|| format!("labels: {name}: a name of [a-z_] and a text of 1 to 200 bytes"))
    })
}

/// Whether labels may be kept as they are.
pub(crate) fn labels_ok(labels: &serde_json::Map<String, serde_json::Value>) -> bool {
    labels_refused(labels).is_none()
}

/// Where a chain the core asked for went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChainOutcome {
    Started(ChainStarted),
    /// No flow set for the core's chains.
    NoCoreFlow,
    /// The module's flow it names is not declared.
    UnknownFlow,
}

/// A chain the core asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainStarted {
    pub chain_id: String,
    /// `false`: the job's chain was started before.
    pub new: bool,
}

impl<C: Clock> EnginePort<C> {
    /// Starts the chain of the core's job `asked`, by `machine` (the
    /// core's), on the module's flow it names or else the core's flow; the
    /// same job's chain if it exists.
    pub async fn start_core_chain(
        &self,
        machine: &Machine,
        asked: ChainAsked,
    ) -> Result<ChainOutcome, PortError> {
        let invalid = |why: String| PortError::Refused(Refused::Invalid(why));
        if !is_job_id(&asked.job_id) {
            return Err(invalid("job_id: [A-Za-z0-9_-], 1 to 128".into()));
        }
        validate_steps(&asked.steps).map_err(invalid)?;
        if let Some(why) = labels_refused(&asked.labels) {
            return Err(invalid(why));
        }
        let flow_id = match &asked.flow {
            Some(f) => match self.store.module_flow(&f.owner, &f.key).await? {
                Some(id) => id,
                None => return Ok(ChainOutcome::UnknownFlow),
            },
            None => match self.store.core_flow().await? {
                Some(id) => id,
                None => return Ok(ChainOutcome::NoCoreFlow),
            },
        };
        let origin = format!("{CORE_JOB_ORIGIN}{}", asked.job_id);
        let chain = NewChain {
            flow_id: flow_id.clone(),
            origin: origin.clone(),
            trigger: Trigger::Manual(machine.0.clone()),
            steps: asked.steps,
            labels: serde_json::Value::Object(asked.labels),
            now: self.clock.now(),
        };
        if let Some(chain_id) = self.store.start_chain(&chain).await? {
            tracing::info!(chain = %chain_id, flow = %flow_id, "the core started a chain");
            return Ok(ChainOutcome::Started(ChainStarted {
                chain_id,
                new: true,
            }));
        }
        let chain_id = self.store.chain_of_origin(&origin).await?;
        Ok(match chain_id {
            Some(chain_id) => ChainOutcome::Started(ChainStarted {
                chain_id,
                new: false,
            }),
            None => ChainOutcome::NoCoreFlow,
        })
    }
}

/// The core's chain requests and its flow ([`crate::core_flow`]);
/// `state.auth` admits the core's machine with
/// its own token alone ([`crate::CoreCaller`]).
pub fn chains_router<C: Clock + Clone>(state: Arc<PortState<C>>) -> Router {
    Router::new()
        .route("/internal/chains", post(start::<C>))
        .route(
            "/internal/core-flow",
            post(crate::core_flow::make::<C>).get(crate::core_flow::read::<C>),
        )
        .route(
            "/internal/module-flows",
            axum::routing::put(crate::module_flows::declare::<C>),
        )
        .route(
            "/internal/module-flows/forget",
            post(crate::module_flows::forget::<C>),
        )
        .route(
            "/internal/setups/forget",
            post(crate::setup_forget::forget::<C>),
        )
        .route(
            "/internal/module-flows/strays",
            axum::routing::get(crate::module_strays::list::<C>)
                .post(crate::module_strays::adopt::<C>),
        )
        .with_state(state)
}

async fn start<C: Clock>(
    State(s): State<Arc<PortState<C>>>,
    Caller(machine, _): Caller,
    Json(asked): Json<ChainAsked>,
) -> Result<Response, ApiError> {
    let started = match s.port.start_core_chain(&machine, asked).await? {
        ChainOutcome::Started(started) => started,
        ChainOutcome::NoCoreFlow => {
            let body = Json(json!({"error": "no flow is set for the core's chains"}));
            return Ok((StatusCode::SERVICE_UNAVAILABLE, body).into_response());
        }
        ChainOutcome::UnknownFlow => {
            let body = Json(json!({"error": "unknown_flow"}));
            return Ok((StatusCode::CONFLICT, body).into_response());
        }
    };
    let status = if started.new {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let body = Json(json!({ "chain_id": started.chain_id }));
    Ok((status, body).into_response())
}
