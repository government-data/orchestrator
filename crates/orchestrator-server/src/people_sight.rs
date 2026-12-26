//! Which folders and flows a person may see (quality decision 0118,
//! "Permissions"): a module's folder or flow may name an action of the
//! module on one of its resources; whoever does not hold it does not see it,
//! nor its flows, runs, logs and schedules (a direct read answers 404, as
//! for one that does not exist). Folders and flows that name none (people's,
//! the core's old flow) are seen by whoever holds the call's action, as
//! before. What the person holds comes from the core with the actions the
//! guards name (`also`), kept as the orchestrator's own actions are (60 s,
//! dropped on `core.iam.changed`).

use std::collections::HashSet;

use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use orchestrator_postgres::Guard;

use crate::access::Held;
use crate::people_http::failed;
use crate::{Clock, PeopleState, Person};

/// The folders and flows a person may not see.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Sight {
    hidden_folders: HashSet<String>,
    hidden_flows: HashSet<String>,
    /// The orchestrator's actions the person holds (what the pages may
    /// offer them).
    actions: HashSet<String>,
}

impl Sight {
    /// What `held` lets one see of `guards`.
    pub(crate) fn of(guards: &[Guard], held: &Held) -> Self {
        let mut sight = Self::default();
        for g in guards {
            match g {
                Guard::Folder { id, permission } => {
                    if !held.can(&permission.action, &permission.resource) {
                        sight.hidden_folders.insert(id.clone());
                    }
                }
                Guard::Flow { id, permission } => {
                    if !held.can(&permission.action, &permission.resource) {
                        sight.hidden_flows.insert(id.clone());
                    }
                }
            }
        }
        sight
    }

    /// The same, holding `actions`.
    pub(crate) fn holding(mut self, actions: &[String]) -> Self {
        self.actions = actions.iter().cloned().collect();
        self
    }

    /// Whether the person holds `action`.
    pub(crate) fn holds(&self, action: &str) -> bool {
        self.actions.contains(action)
    }

    pub(crate) fn folder(&self, folder_id: &str) -> bool {
        !self.hidden_folders.contains(folder_id)
    }

    /// A flow is seen when it and its folder are.
    pub(crate) fn flow(&self, flow_id: &str, folder_id: &str) -> bool {
        self.folder(folder_id) && !self.hidden_flows.contains(flow_id)
    }

    pub(crate) fn hidden_folders(&self) -> Vec<String> {
        self.hidden_folders.iter().cloned().collect()
    }

    pub(crate) fn hidden_flows(&self) -> Vec<String> {
        self.hidden_flows.iter().cloned().collect()
    }
}

/// The caller and what they may see, if they are signed in and hold
/// `action`; else the refusal to answer.
pub(crate) async fn allow_seeing<C: Clock>(
    s: &PeopleState<C>,
    headers: &HeaderMap,
    action: &str,
) -> Result<(Person, Sight), Box<Response>> {
    let guards = s
        .port
        .store
        .guards()
        .await
        .map_err(|e| Box::new(failed(&e)))?;
    let mut also: Vec<String> = guards
        .iter()
        .map(|g| match g {
            Guard::Folder { permission, .. } | Guard::Flow { permission, .. } => {
                permission.action.clone()
            }
        })
        .collect();
    also.sort();
    also.dedup();
    let (person, effective) = s
        .people
        .allow_with(headers, action, &also)
        .await
        .map_err(|r| Box::new(r.into_response()))?;
    Ok((
        person,
        Sight::of(&guards, &effective.held).holding(&effective.actions),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::{Effect, Statement};
    use orchestrator_postgres::Permission;

    fn guard_folder(id: &str, source: &str) -> Guard {
        Guard::Folder {
            id: id.into(),
            permission: Permission {
                action: "quality:ViewSources".into(),
                resource: source.into(),
            },
        }
    }

    #[test]
    fn a_person_sees_the_folders_of_the_sources_they_hold() {
        let guards = [
            guard_folder("f-sql", "source/sqlserver"),
            guard_folder("f-files", "source/files"),
            guard_folder("f-platform", "source/*"),
        ];
        let held = Held {
            everything: false,
            statements: vec![Statement {
                effect: Effect::Allow,
                actions: vec!["quality:ViewSources".into()],
                resources: vec!["source/sqlserver".into()],
            }],
        };
        let sight = Sight::of(&guards, &held);
        assert!(sight.folder("f-sql"));
        assert!(!sight.folder("f-files"));
        assert!(!sight.folder("f-platform"));
        assert!(sight.folder("a-person-s-folder"));
        assert!(!sight.flow("t", "f-files"));
        assert!(sight.flow("t", "f-sql"));
        let admin = Held {
            everything: true,
            statements: vec![],
        };
        assert_eq!(Sight::of(&guards, &admin), Sight::default());
        let none = Sight::of(&guards, &Held::default());
        assert_eq!(none.hidden_folders().len(), 3);
    }
}
