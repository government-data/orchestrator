//! A module's chains left on the core's flow ([`orchestrator_postgres::Stray`]):
//! started before the module declared its flows (quality decision 0118), or
//! while it fell back to the core's, they count on none of its tasks. The
//! module reads them and claims the ones it can tell the task of; they move
//! there with their runs, so a task's counts and last run include its
//! history. Called as `/internal/module-flows` is.
//!
//! | Call | Answers |
//! | --- | --- |
//! | `GET /internal/module-flows/strays?after=&limit=` | `200 {"strays": [{"chain_id", "steps": [{"kind", "dataset"?, "source"?, "cut"?}]}], "next": cursor or null}`, oldest first, finished chains with no labels; `limit` 1 to 500 (200) |
//! | `POST /internal/module-flows/strays` `{"owner", "claims": [{"chain_id", "key", "labels"?}]}` | `200 {"adopted": n}`; a claim naming no flow of the owner, or a chain no longer a stray, is left out; `422` not valid |

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, Utc};
use orchestrator_postgres::StrayClaim;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{ApiError, Caller, Clock, PortError, PortState};

const DEFAULT_LIMIT: u32 = 200;
const MAX_LIMIT: u32 = 500;
const MAX_CLAIMS: usize = 500;

#[derive(Debug, Deserialize)]
pub(crate) struct StraysQuery {
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClaimAsked {
    chain_id: String,
    key: String,
    #[serde(default)]
    labels: serde_json::Map<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClaimsAsked {
    owner: String,
    claims: Vec<ClaimAsked>,
}

/// The cursor after a chain: its creation time and id.
fn cursor(at: &DateTime<Utc>, id: &str) -> String {
    format!("{}|{id}", at.to_rfc3339())
}

fn parse_cursor(text: &str) -> Option<(DateTime<Utc>, String)> {
    let (at, id) = text.split_once('|')?;
    let at = DateTime::parse_from_rfc3339(at).ok()?.with_timezone(&Utc);
    uuid::Uuid::parse_str(id).ok()?;
    Some((at, id.to_string()))
}

fn unprocessable(why: impl Into<String>) -> Response {
    let body = Json(json!({ "error": why.into() }));
    (StatusCode::UNPROCESSABLE_ENTITY, body).into_response()
}

pub(crate) async fn list<C: Clock>(
    State(s): State<Arc<PortState<C>>>,
    Caller(..): Caller,
    Query(q): Query<StraysQuery>,
) -> Result<Response, ApiError> {
    let after = match q.after.as_deref().filter(|a| !a.is_empty()) {
        None => None,
        Some(a) => match parse_cursor(a) {
            Some(c) => Some(c),
            None => return Ok(unprocessable("after: a cursor this route gave")),
        },
    };
    let limit = q.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Ok(unprocessable(format!("limit: 1 to {MAX_LIMIT}")));
    }
    let strays = s
        .port
        .store
        .core_flow_strays(after, limit)
        .await
        .map_err(PortError::from)?;
    let next = (strays.len() == limit as usize)
        .then(|| strays.last().map(|l| cursor(&l.created_at, &l.chain_id)))
        .flatten();
    let list: Vec<Value> = strays
        .into_iter()
        .map(|st| json!({ "chain_id": st.chain_id, "steps": st.steps }))
        .collect();
    Ok((
        StatusCode::OK,
        Json(json!({ "strays": list, "next": next })),
    )
        .into_response())
}

pub(crate) async fn adopt<C: Clock>(
    State(s): State<Arc<PortState<C>>>,
    Caller(..): Caller,
    Json(asked): Json<ClaimsAsked>,
) -> Result<Response, ApiError> {
    if asked.claims.len() > MAX_CLAIMS {
        return Ok(unprocessable(format!("claims: at most {MAX_CLAIMS}")));
    }
    let mut claims = Vec::with_capacity(asked.claims.len());
    for c in asked.claims {
        if uuid::Uuid::parse_str(&c.chain_id).is_err() {
            return Ok(unprocessable("claims.chain_id: a chain's id"));
        }
        if !(1..=200).contains(&c.key.len()) {
            return Ok(unprocessable("claims.key: 1 to 200 bytes"));
        }
        if !crate::core_chains::labels_ok(&c.labels) {
            return Ok(unprocessable("claims.labels: as a chain's"));
        }
        claims.push(StrayClaim {
            chain_id: c.chain_id,
            key: c.key,
            labels: Value::Object(c.labels),
        });
    }
    let adopted = s
        .port
        .store
        .adopt_strays(&asked.owner, &claims)
        .await
        .map_err(PortError::from)?;
    if adopted > 0 {
        tracing::info!(
            owner = %asked.owner,
            adopted,
            "chains left on the core's flow moved to their module's tasks"
        );
    }
    Ok((StatusCode::OK, Json(json!({ "adopted": adopted }))).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_reads_back() {
        let at = DateTime::parse_from_rfc3339("2026-12-24T19:53:53.057084Z")
            .unwrap()
            .with_timezone(&Utc);
        let id = "0b7c3c39-5b0e-4f3e-9d47-8b8a0a5e1f00";
        assert_eq!(parse_cursor(&cursor(&at, id)), Some((at, id.to_string())));
        assert_eq!(parse_cursor("nope"), None);
        assert_eq!(parse_cursor("2026-12-24T19:53:53Z|x"), None);
    }
}
