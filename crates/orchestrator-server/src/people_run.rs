//! A person runs a flow now or cancels a run (decision 0011, step 6),
//! behind `orchestrator:RunWorkflow`.
//!
//! | Call                            | Does                                     |
//! | ------------------------------- | ---------------------------------------- |
//! | `POST /api/v1/flows/{id}/runs`  | queue a run of the flow now, as it is or |
//! |                                 | with `{"parameters": {…}}` over its own  |
//! | `POST /api/v1/runs/{id}/cancel` | cancel a queued run, or ask a running one |

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use orchestration_model::{merge_parameters, Flow, Trigger};
use orchestrator_postgres::{Cancelled, NewRun, StoreError};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::people_http::{error, failed, refuse, Shared};
use crate::people_runs::unseen_run;
use crate::people_sight::allow_seeing;
use crate::people_views::one;
use crate::{Clock, EnginePort, PeopleState, Person, RUN_WORKFLOW};

pub(crate) fn routes<C: Clock + Clone>(state: Arc<PeopleState<C>>) -> Router {
    Router::new()
        .route("/api/v1/flows/{id}/runs", post(run_now::<C>))
        .route("/api/v1/runs/{id}/cancel", post(cancel::<C>))
        .with_state(state)
}

/// A manual run of `flow` by `person`, with `over` over the flow's own
/// parameters.
fn manual_run<C: Clock>(port: &EnginePort<C>, flow: &Flow, person: Person, over: &Value) -> NewRun {
    NewRun {
        flow_id: flow.id.clone(),
        engine: flow.engine.clone(),
        kind: flow.kind.clone(),
        cluster: flow.cluster.clone(),
        trigger: Trigger::Manual(person.id),
        fire_at: None,
        parameters: merge_parameters(&flow.parameters, over),
        timeout_secs: flow.timeout_secs,
        lock_name: None,
        slot_pool: None,
        queued_at: port.clock.now(),
    }
}

/// What a run now may carry: parameters over the flow's.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunBody {
    #[serde(default)]
    parameters: Option<Value>,
}

/// The parameters a run now's body sets (none when it has no body or
/// `null`); `None` when the body is no such object.
fn over_parameters(body: &[u8]) -> Option<Value> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Some(Value::Null);
    }
    let body: Value = serde_json::from_slice(body).ok()?;
    if body.is_null() {
        return Some(Value::Null);
    }
    let body: RunBody = serde_json::from_value(body).ok()?;
    match body.parameters {
        None => Some(Value::Null),
        Some(p) if p.is_object() => Some(p),
        Some(_) => None,
    }
}

async fn run_now<C: Clock>(
    State(s): Shared<C>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let (person, sight) = match allow_seeing(&s, &headers, RUN_WORKFLOW).await {
        Ok(seen) => seen,
        Err(refused) => return *refused,
    };
    let Some(over) = over_parameters(&body) else {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "parameters: an object of names and values",
        );
    };
    let flow = match s.port.store.flow(&id).await {
        Ok(Some(flow)) if sight.flow(&flow.id, &flow.folder_id) => flow,
        Ok(Some(_) | None) | Err(StoreError::Invalid(_)) => {
            return error(StatusCode::NOT_FOUND, "no such flow")
        }
        Err(e) => return failed(&e),
    };
    if !flow.enabled {
        return refuse(
            StatusCode::CONFLICT,
            "flow_disabled",
            "the flow is disabled",
        );
    }
    let core_flow = match s.port.store.core_flow().await {
        Ok(id) => id,
        Err(e) => return failed(&e),
    };
    if core_flow.as_deref() == Some(flow.id.as_str()) {
        return refuse(
            StatusCode::CONFLICT,
            "core_task",
            "the core starts this flow's runs",
        );
    }
    match s.port.store.is_module_flow(&flow.id).await {
        Ok(true) => {
            return refuse(
                StatusCode::CONFLICT,
                "module_task",
                "its module starts this flow's runs",
            )
        }
        Ok(false) => {}
        Err(e) => return failed(&e),
    }
    match s
        .port
        .store
        .enqueue(&manual_run(&s.port, &flow, person, &over))
        .await
    {
        Ok(Some(run)) => {
            tracing::info!(run = %run, "a person queued a run");
            (StatusCode::ACCEPTED, Json(json!({ "run": run }))).into_response()
        }
        Ok(None) => refuse(StatusCode::CONFLICT, "not_queued", "the run was not queued"),
        Err(e) => failed(&e),
    }
}

async fn cancel<C: Clock>(
    State(s): Shared<C>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let sight = match allow_seeing(&s, &headers, RUN_WORKFLOW).await {
        Ok((_, sight)) => sight,
        Err(refused) => return *refused,
    };
    if let Some(unseen) = unseen_run(&s, &sight, &id).await {
        return unseen;
    }
    match s.port.store.run_view(&id).await {
        Ok(Some(run)) if run.flow_owner.is_some() => {
            return refuse(
                StatusCode::CONFLICT,
                "module_task",
                "its module starts and stops this flow's runs",
            );
        }
        Ok(_) => {}
        Err(e) => return failed(&e),
    }
    let cancelled = match s.port.store.cancel(&id, s.port.clock.now()).await {
        Ok(cancelled) => cancelled,
        Err(StoreError::Invalid(_)) => return error(StatusCode::NOT_FOUND, "no such run"),
        Err(e) => return failed(&e),
    };
    match cancelled {
        Cancelled::Now => {
            tracing::info!(run = %id, "a person cancelled a queued run");
            Json(json!({ "state": "cancelled" })).into_response()
        }
        Cancelled::Requested => {
            tracing::info!(run = %id, "a person asked a running run to stop");
            let body = json!({ "state": "running", "cancel_requested": true });
            (StatusCode::ACCEPTED, Json(body)).into_response()
        }
        Cancelled::Nothing => one(s.port.store.run_view(&id).await, "run", |_| {
            refuse(StatusCode::CONFLICT, "run_ended", "the run has ended")
        }),
    }
}
