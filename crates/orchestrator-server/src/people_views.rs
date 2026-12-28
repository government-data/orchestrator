//! What people read of flows (decision 0011, step 6): folders and flows,
//! behind `orchestrator:ViewFlows`, those a module guards only for whoever
//! holds its permission ([`crate::people_sight`]).
//!
//! | Call                      | Does                                     |
//! | ------------------------- | ---------------------------------------- |
//! | `GET /api/v1/folders`     | the folders, by name                     |
//! | `GET /api/v1/flows`       | the flows, of a `folder` or all, by name, |
//! |                           | each with its `summary` for the list     |
//! | `GET /api/v1/flows/{id}`  | one flow, with its `summary`             |

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use orchestrator_postgres::{FlowSummary, StoreError};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::people_http::{error, failed, Shared};
use crate::people_sight::{allow_seeing, Sight};
use crate::{Clock, PeopleState, MANAGE_FLOWS, RUN_WORKFLOW, VIEW_FLOWS};

pub(crate) fn routes<C: Clock + Clone>(state: Arc<PeopleState<C>>) -> Router {
    Router::new()
        .route("/api/v1/folders", get(folders::<C>))
        .route("/api/v1/flows", get(flows::<C>))
        .route(
            "/api/v1/flows/{id}",
            get(flow::<C>).patch(crate::people_flows::edit_flow::<C>),
        )
        .with_state(state)
}

pub(crate) fn not_found(what: &str) -> Response {
    error(StatusCode::NOT_FOUND, &format!("no such {what}"))
}

/// A store's answer for one id, shown by `show`: a value that is no id is
/// not found.
pub(crate) fn one<T>(
    found: Result<Option<T>, StoreError>,
    what: &str,
    show: impl FnOnce(T) -> Response,
) -> Response {
    match found {
        Ok(Some(t)) => show(t),
        Ok(None) | Err(StoreError::Invalid(_)) => not_found(what),
        Err(e) => failed(&e),
    }
}

async fn folders<C: Clock>(State(s): Shared<C>, headers: HeaderMap) -> Response {
    let sight = match allow_seeing(&s, &headers, VIEW_FLOWS).await {
        Ok((_, sight)) => sight,
        Err(refused) => return *refused,
    };
    match s.port.store.folders().await {
        Ok(mut folders) => {
            folders.retain(|f| sight.folder(&f.id));
            Json(json!({ "folders": folders })).into_response()
        }
        Err(e) => failed(&e),
    }
}

#[derive(Debug, Deserialize)]
struct FlowsQuery {
    folder: Option<String>,
}

async fn flows<C: Clock>(
    State(s): Shared<C>,
    headers: HeaderMap,
    query: Result<Query<FlowsQuery>, QueryRejection>,
) -> Response {
    let sight = match allow_seeing(&s, &headers, VIEW_FLOWS).await {
        Ok((_, sight)) => sight,
        Err(refused) => return *refused,
    };
    let Ok(Query(q)) = query else {
        return error(StatusCode::BAD_REQUEST, "not a flows query");
    };
    if q.folder.as_deref().is_some_and(|f| !sight.folder(f)) {
        return not_found("folder");
    }
    let flows = match s.port.store.flows(q.folder.as_deref()).await {
        Ok(flows) => flows,
        Err(StoreError::Invalid(_)) => return not_found("folder"),
        Err(e) => return failed(&e),
    };
    let summaries = match s.port.store.flow_summaries(q.folder.as_deref()).await {
        Ok(found) => found,
        Err(e) => return failed(&e),
    };
    let mut by_flow: HashMap<String, FlowSummary> = summaries
        .into_iter()
        .map(|sum| (sum.flow_id.clone(), sum))
        .collect();
    let facts = match s.port.store.module_facts(q.folder.as_deref()).await {
        Ok(found) => found,
        Err(e) => return failed(&e),
    };
    let core_flow = match s.port.store.core_flow().await {
        Ok(id) => id,
        Err(e) => return failed(&e),
    };
    let flows: Vec<Value> = flows
        .into_iter()
        .filter(|flow| sight.flow(&flow.id, &flow.folder_id))
        .map(|flow| {
            let summary = by_flow.remove(&flow.id).map(|sum| summary_json(&sum));
            let module = facts.get(&flow.id);
            let core = core_flow.as_deref() == Some(flow.id.as_str());
            let mut flow = json!(flow);
            flow["summary"] = summary.unwrap_or(Value::Null);
            module_json(&mut flow, module);
            may_json(&mut flow, &sight, core);
            flow
        })
        .collect();
    Json(json!({ "flows": flows })).into_response()
}

/// What the list shows of a flow besides the flow.
fn summary_json(sum: &FlowSummary) -> Value {
    let counts: serde_json::Map<String, Value> = sum
        .counts
        .iter()
        .map(|(state, n)| (state.as_str().to_owned(), json!(n)))
        .collect();
    json!({
        "counts": counts,
        "last_run": sum.last_run.as_ref().map(|r| json!({
            "id": r.id,
            "state": r.state.as_str(),
            "queued_at": r.queued_at,
            "started_at": r.started_at,
            "finished_at": r.finished_at,
        })),
        "next_run_at": sum.next_run_at,
        "schedules_active": sum.schedules_active,
        "schedules_paused": sum.schedules_paused,
        "deployed": sum.deployed.as_ref().map(|d| json!({
            "path": d.path,
            "version": d.version,
            "sha256": d.sha256,
            "at": d.at,
        })),
    })
}

async fn flow<C: Clock>(
    State(s): Shared<C>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let sight = match allow_seeing(&s, &headers, VIEW_FLOWS).await {
        Ok((_, sight)) => sight,
        Err(refused) => return *refused,
    };
    let flow = match s.port.store.flow(&id).await {
        Ok(Some(flow)) if sight.flow(&flow.id, &flow.folder_id) => flow,
        Ok(Some(_)) => return not_found("flow"),
        Ok(None) | Err(StoreError::Invalid(_)) => return not_found("flow"),
        Err(e) => return failed(&e),
    };
    let summary = match s.port.store.flow_summaries(Some(&flow.folder_id)).await {
        Ok(all) => all
            .iter()
            .find(|sum| sum.flow_id == flow.id)
            .map_or(Value::Null, summary_json),
        Err(e) => return failed(&e),
    };
    let facts = match s.port.store.module_facts(Some(&flow.folder_id)).await {
        Ok(found) => found,
        Err(e) => return failed(&e),
    };
    let core = match s.port.store.core_flow().await {
        Ok(id) => id.as_deref() == Some(flow.id.as_str()),
        Err(e) => return failed(&e),
    };
    let module = facts.get(&flow.id);
    let mut flow = json!(flow);
    flow["summary"] = summary;
    module_json(&mut flow, module);
    may_json(&mut flow, &sight, core);
    Json(flow).into_response()
}

/// What the person may do with a flow, so a page offers only that:
/// `core` (the core's own flow, which the core starts), and `may`:
/// `run` (`orchestrator:RunWorkflow`, an enabled flow of a person),
/// `cancel` (its runs; `RunWorkflow`, not a module's), `pause`
/// (`orchestrator:ManageFlows`, a person's flow). A module's flow and the
/// core's are their own to start and pause (409 otherwise).
fn may_json(flow: &mut Value, sight: &Sight, core: bool) {
    let module = flow["owner"].is_string();
    let enabled = flow["enabled"].as_bool().unwrap_or(false);
    let person_s = !module && !core;
    let runs = sight.holds(RUN_WORKFLOW);
    flow["core"] = json!(core);
    flow["may"] = json!({
        "run": person_s && enabled && runs,
        "cancel": !module && runs,
        "pause": person_s && sight.holds(MANAGE_FLOWS),
    });
}

/// A module's flow (quality decision 0118): `owner` (the module that
/// starts its runs, `null` for a person's) and `waits_for` (the flows
/// whose runs of the day it waits for, `[{"id", "name"}]`).
fn module_json(flow: &mut Value, facts: Option<&orchestrator_postgres::ModuleFacts>) {
    flow["owner"] = facts.map_or(Value::Null, |f| json!(f.owner));
    flow["waits_for"] = json!(facts
        .map(|f| f
            .waits_for
            .iter()
            .map(|(id, name)| json!({ "id": id, "name": name }))
            .collect::<Vec<_>>())
        .unwrap_or_default());
}
