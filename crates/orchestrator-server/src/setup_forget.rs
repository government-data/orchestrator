//! A module's setups forgotten (core decision 0090, point 2): what a setup
//! step made is gone on the module's side (a dataset deleted with its lake
//! tables, a source's catalog dropped), so a chain naming its key runs it
//! again even with the fingerprint last done. Called as `/internal/chains`
//! is, with the core's machine and its own token ([`crate::CoreCaller`]).
//!
//! | Call | Answers |
//! | --- | --- |
//! | `POST /internal/setups/forget` `{"setups": [{"key", "before"}]}` | `200 {"forgotten": [key], "newer": [key]}`: each setup done at or before `before` (RFC 3339) deleted (or not there); one done after it kept, as made again; `422` not valid |

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;

use crate::{ApiError, Caller, Clock, PortError, PortState};

/// The most setups forgotten per call.
const MAX_SETUPS: usize = 1000;
/// The longest setup key.
const MAX_KEY: usize = 300;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SetupAsked {
    pub(crate) key: String,
    pub(crate) before: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SetupsAsked {
    pub(crate) setups: Vec<SetupAsked>,
}

/// Why `asked` is not taken, if it is not.
fn invalid(asked: &SetupsAsked) -> Option<String> {
    if asked.setups.len() > MAX_SETUPS {
        return Some(format!("at most {MAX_SETUPS} setups"));
    }
    asked
        .setups
        .iter()
        .find(|s| !(1..=MAX_KEY).contains(&s.key.len()) || s.key.chars().any(char::is_control))
        .map(|_| format!("key: 1 to {MAX_KEY} bytes, no control character"))
}

pub(crate) async fn forget<C: Clock>(
    State(s): State<Arc<PortState<C>>>,
    Caller(..): Caller,
    Json(asked): Json<SetupsAsked>,
) -> Result<Response, ApiError> {
    if let Some(why) = invalid(&asked) {
        let body = Json(json!({ "error": why }));
        return Ok((StatusCode::UNPROCESSABLE_ENTITY, body).into_response());
    }
    let pairs: Vec<(String, DateTime<Utc>)> = asked
        .setups
        .into_iter()
        .map(|s| (s.key, s.before))
        .collect();
    let done = s
        .port
        .store
        .forget_setups(&pairs)
        .await
        .map_err(PortError::from)?;
    if !done.forgotten.is_empty() {
        tracing::info!(
            setups = ?done.forgotten,
            "setups forgotten: their next chain runs them again"
        );
    }
    let body = json!({ "forgotten": done.forgotten, "newer": done.newer });
    Ok((StatusCode::OK, Json(body)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(keys: &[&str]) -> SetupsAsked {
        SetupsAsked {
            setups: keys
                .iter()
                .map(|k| SetupAsked {
                    key: (*k).to_owned(),
                    before: Utc::now(),
                })
                .collect(),
        }
    }

    #[test]
    fn keys_are_checked() {
        assert!(invalid(&asked(&["dataset:a", "source:b"])).is_none());
        assert!(invalid(&asked(&[""])).is_some());
        assert!(invalid(&asked(&["a\nb"])).is_some());
        assert!(invalid(&asked(&[&"k".repeat(MAX_KEY + 1)])).is_some());
        let many: Vec<String> = (0..=MAX_SETUPS).map(|i| format!("k{i}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(invalid(&asked(&many)).is_some());
    }

    #[test]
    fn unknown_fields_are_refused() {
        let v = json!({"setups": [{"key": "a", "before": "2026-12-28T00:00:00Z", "x": 1}]});
        assert!(serde_json::from_value::<SetupsAsked>(v).is_err());
        let v = json!({"setups": [{"key": "a", "before": "2026-12-28T00:00:00Z"}]});
        assert!(serde_json::from_value::<SetupsAsked>(v).is_ok());
    }
}
