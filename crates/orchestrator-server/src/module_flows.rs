//! A module's folders and flows (quality decision 0118): the module
//! declares the whole set it keeps, by key, and the orchestrator makes,
//! renames, moves and retires them ([`orchestrator_postgres::Declared`]).
//! Called as `/internal/chains` is, with the core's machine and its own
//! token ([`crate::CoreCaller`]).
//!
//! | Call | Answers |
//! | --- | --- |
//! | `PUT /internal/module-flows` `{"owner", "engine", "line", "timeout_secs", "folders": [{"key", "name", "permission"?}], "flows": [{"key", "folder", "name", "description"?, "waits_for"?: [key], "permission"?}]}` | `200 {"flows": {key: id}, "made", "changed", "retired", "deleted", "kept_open"}`; `409` a name is a person's folder's or taken twice; `422` not valid |
//! | `POST /internal/module-flows/forget` `{"owner", "folders": [key]}` | `200 {"forgotten": [key], "kept_open": [key], "declared": [key]}`: each folder no flow of which is declared (enabled) nor open is deleted with its flows, their runs and logs; `422` not valid |
//!
//! A declaration never deletes history: a folder no longer declared keeps
//! its retired flows. Its module forgets it once a person deleted what it
//! stood for (a source, confirmed and audited by the module).
//!
//! Every flow is of kind `chain`, may overlap (the engine's pools bound
//! it) and continues an interrupted run, as the core's flow does. People
//! cannot run it by hand and the notifications leave it out: its module
//! starts its chains and tells of them.
//!
//! A `permission` (`{"action", "resource"}`, an action of the owner on one
//! of its resources, `<kind>/*` for every one) makes the folder or flow, its
//! runs and logs seen only by whoever holds it too
//! ([`crate::people_sight`]).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use orchestration_model::{EngineLine, EngineName, Line};
use orchestrator_postgres::{Declared, DeclaredFlow, DeclaredFolder, Permission, StoreError};
use serde::Deserialize;
use serde_json::json;

use crate::{ApiError, Caller, Clock, PortError, PortState};

/// The longest a module's run may take: a day.
const MAX_TIMEOUT_SECS: u32 = 86_400;
const MAX_FOLDERS: usize = 1000;
const MAX_FLOWS: usize = 5000;
const MAX_WAITS: usize = 32;

/// What a person must hold to see a folder or flow.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionAsked {
    pub action: String,
    pub resource: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FolderAsked {
    pub key: String,
    pub name: String,
    #[serde(default)]
    pub permission: Option<PermissionAsked>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowAsked {
    pub key: String,
    pub folder: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub waits_for: Vec<String>,
    #[serde(default)]
    pub permission: Option<PermissionAsked>,
}

/// A module's declaration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModuleFlowsAsked {
    pub owner: String,
    pub engine: String,
    pub line: String,
    pub timeout_secs: u32,
    pub folders: Vec<FolderAsked>,
    pub flows: Vec<FlowAsked>,
}

/// The folders a module deleted for good.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ForgetAsked {
    owner: String,
    folders: Vec<String>,
}

fn is_owner(owner: &str) -> bool {
    (1..=64).contains(&owner.len())
        && owner
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn text(what: &str, value: &str, max: usize) -> Result<(), String> {
    let ok = (1..=max).contains(&value.len()) && !value.chars().any(char::is_control);
    ok.then_some(())
        .ok_or_else(|| format!("{what}: 1 to {max} bytes, no control character"))
}

/// A permission, checked: an action of `owner` (`owner:Name`) and a
/// resource.
fn permission(owner: &str, asked: Option<PermissionAsked>) -> Result<Option<Permission>, String> {
    let Some(p) = asked else {
        return Ok(None);
    };
    let name = p
        .action
        .strip_prefix(owner)
        .and_then(|n| n.strip_prefix(':'));
    let ok = name.is_some_and(|n| {
        (1..=64).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_alphanumeric())
    });
    if !ok {
        return Err(format!("permission.action: an action of {owner}"));
    }
    text("permission.resource", &p.resource, 300)?;
    Ok(Some(Permission {
        action: p.action,
        resource: p.resource,
    }))
}

/// The declaration, checked.
pub(crate) fn checked(asked: ModuleFlowsAsked) -> Result<Declared, String> {
    if !is_owner(&asked.owner) {
        return Err("owner: [a-z0-9-], 1 to 64 bytes".into());
    }
    if !(1..=MAX_TIMEOUT_SECS).contains(&asked.timeout_secs) {
        return Err(format!("timeout_secs: 1 to {MAX_TIMEOUT_SECS}"));
    }
    if asked.folders.len() > MAX_FOLDERS || asked.flows.len() > MAX_FLOWS {
        return Err(format!(
            "at most {MAX_FOLDERS} folders and {MAX_FLOWS} flows"
        ));
    }
    let engine = EngineLine {
        engine: EngineName::new(&asked.engine).map_err(|e| format!("engine: {}", e.0))?,
        line: Line::new(&asked.line).map_err(|e| format!("line: {}", e.0))?,
    };
    let mut folders = Vec::with_capacity(asked.folders.len());
    for f in asked.folders {
        text("folders.key", &f.key, 200)?;
        text("folders.name", &f.name, 120)?;
        if folders.iter().any(|o: &DeclaredFolder| o.key == f.key) {
            return Err(format!("folders: {} twice", f.key));
        }
        folders.push(DeclaredFolder {
            key: f.key,
            name: f.name,
            permission: permission(&asked.owner, f.permission)?,
        });
    }
    let mut flows = Vec::with_capacity(asked.flows.len());
    let mut keys = std::collections::HashSet::new();
    for f in asked.flows {
        text("flows.key", &f.key, 200)?;
        text("flows.name", &f.name, 200)?;
        if f.description.len() > 1000 {
            return Err("flows.description: at most 1000 bytes".into());
        }
        if f.waits_for.len() > MAX_WAITS {
            return Err(format!("flows.waits_for: at most {MAX_WAITS}"));
        }
        for w in &f.waits_for {
            text("flows.waits_for", w, 200)?;
        }
        if !folders.iter().any(|o| o.key == f.folder) {
            return Err(format!("flows: {}: no folder {}", f.key, f.folder));
        }
        if !keys.insert(f.key.clone()) {
            return Err(format!("flows: {} twice", f.key));
        }
        flows.push(DeclaredFlow {
            key: f.key,
            folder: f.folder,
            name: f.name,
            description: f.description,
            waits_for: f.waits_for,
            permission: permission(&asked.owner, f.permission)?,
        });
    }
    Ok(Declared {
        owner: asked.owner,
        engine,
        timeout_secs: asked.timeout_secs,
        folders,
        flows,
    })
}

pub(crate) async fn declare<C: Clock>(
    State(s): State<Arc<PortState<C>>>,
    Caller(..): Caller,
    Json(asked): Json<ModuleFlowsAsked>,
) -> Result<Response, ApiError> {
    let declared = match checked(asked) {
        Ok(d) => d,
        Err(why) => {
            let body = Json(json!({ "error": why }));
            return Ok((StatusCode::UNPROCESSABLE_ENTITY, body).into_response());
        }
    };
    let done = match s.port.store.declare_module_flows(&declared).await {
        Ok(done) => done,
        Err(StoreError::Conflict(what)) => {
            let body = Json(json!({ "error": "name_taken", "detail": what }));
            return Ok((StatusCode::CONFLICT, body).into_response());
        }
        Err(StoreError::Invalid(why)) => {
            let body = Json(json!({ "error": why }));
            return Ok((StatusCode::UNPROCESSABLE_ENTITY, body).into_response());
        }
        Err(e) => return Err(PortError::from(e).into()),
    };
    if done.made + done.changed + done.retired + done.deleted > 0 {
        tracing::info!(
            owner = %declared.owner,
            made = done.made,
            changed = done.changed,
            retired = done.retired,
            deleted = done.deleted,
            kept_open = done.kept_open,
            "a module's flows changed"
        );
    }
    let body = json!({
        "flows": done.flows,
        "made": done.made,
        "changed": done.changed,
        "retired": done.retired,
        "deleted": done.deleted,
        "kept_open": done.kept_open,
    });
    Ok((StatusCode::OK, Json(body)).into_response())
}

pub(crate) async fn forget<C: Clock>(
    State(s): State<Arc<PortState<C>>>,
    Caller(..): Caller,
    Json(asked): Json<ForgetAsked>,
) -> Result<Response, ApiError> {
    let checked = if !is_owner(&asked.owner) {
        Err("owner: [a-z0-9-], 1 to 64 bytes".to_string())
    } else if asked.folders.len() > MAX_FOLDERS {
        Err(format!("at most {MAX_FOLDERS} folders"))
    } else {
        asked
            .folders
            .iter()
            .try_for_each(|k| text("folders", k, 200))
    };
    if let Err(why) = checked {
        let body = Json(json!({ "error": why }));
        return Ok((StatusCode::UNPROCESSABLE_ENTITY, body).into_response());
    }
    let done = s
        .port
        .store
        .forget_module_folders(&asked.owner, &asked.folders)
        .await
        .map_err(PortError::from)?;
    if done.flows > 0 {
        tracing::info!(
            owner = %asked.owner,
            folders = ?done.forgotten,
            flows = done.flows,
            runs = done.runs,
            "a module's folders were forgotten, with their flows' history"
        );
    }
    let body = json!({
        "forgotten": done.forgotten,
        "kept_open": done.kept_open,
        "declared": done.declared,
    });
    Ok((StatusCode::OK, Json(body)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked() -> ModuleFlowsAsked {
        serde_json::from_value(json!({
            "owner": "quality", "engine": "sql-engine", "line": "-", "timeout_secs": 3600,
            "folders": [{"key": "source:s", "name": "Calidad · s"}],
            "flows": [{"key": "dataset:a", "folder": "source:s", "name": "a",
                       "waits_for": ["dataset:b"]}]
        }))
        .unwrap()
    }

    #[test]
    fn a_declaration_is_checked() {
        let d = checked(asked()).unwrap();
        assert_eq!(d.flows[0].waits_for, vec!["dataset:b".to_string()]);
        let mut bad = asked();
        bad.flows[0].folder = "source:other".into();
        assert!(checked(bad).unwrap_err().contains("no folder"));
        let mut bad = asked();
        bad.owner = "Quality".into();
        assert!(checked(bad).is_err());
        let mut bad = asked();
        bad.flows.push(bad.flows[0].clone());
        assert!(checked(bad).unwrap_err().contains("twice"));
        let mut bad = asked();
        bad.folders[0].name = "a\nb".into();
        assert!(checked(bad).is_err());
    }

    #[test]
    fn a_permission_names_an_action_of_the_owner() {
        let with = |action: &str| {
            let mut a = asked();
            a.folders[0].permission = Some(PermissionAsked {
                action: action.into(),
                resource: "source/s".into(),
            });
            checked(a)
        };
        let d = with("quality:ViewSources").unwrap();
        let p = d.folders[0].permission.clone().unwrap();
        assert_eq!(
            (p.action.as_str(), p.resource.as_str()),
            ("quality:ViewSources", "source/s")
        );
        assert!(d.flows[0].permission.is_none());
        for bad in [
            "orchestrator:ViewFlows",
            "quality:",
            "quality:View*",
            "ViewSources",
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }
}
