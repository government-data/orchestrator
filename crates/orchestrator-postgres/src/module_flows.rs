//! Folders and flows a module keeps (quality decision 0118): the module
//! declares the whole set by key, and [`PgStore::declare_module_flows`]
//! makes what is missing, renames and moves what changed, enables what is
//! declared again and retires what is not declared any more. A retired
//! flow with an open run or chain is kept until the next declaration; with
//! no run at all it is deleted; else it is disabled, so its history stays.
//! A module's folder with no flow left is deleted.

use std::collections::{BTreeMap, HashMap};

use orchestration_model::EngineLine;
use sqlx::Row;

use crate::flows::signed;
use crate::{Permission, PgStore, StoreError};

/// A module's folder (its process), by key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredFolder {
    pub key: String,
    pub name: String,
    /// What a person must hold to see it, its flows and their runs.
    pub permission: Option<Permission>,
}

/// A module's flow (its task), by key, in the folder of key `folder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredFlow {
    pub key: String,
    pub folder: String,
    pub name: String,
    pub description: String,
    /// Keys of the module's flows whose runs of the day it waits for.
    pub waits_for: Vec<String>,
    /// What a person must hold to see it and its runs, besides its
    /// folder's.
    pub permission: Option<Permission>,
}

/// Every folder and flow a module keeps now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Declared {
    pub owner: String,
    pub engine: EngineLine,
    pub timeout_secs: u32,
    pub folders: Vec<DeclaredFolder>,
    pub flows: Vec<DeclaredFlow>,
}

/// What a declaration did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeclaredDone {
    /// The declared flows' ids, by key.
    pub flows: BTreeMap<String, String>,
    pub made: u32,
    pub changed: u32,
    /// Disabled: they had runs.
    pub retired: u32,
    /// Deleted: they had none.
    pub deleted: u32,
    /// Not declared, but with a run or chain still open: kept for now.
    pub kept_open: u32,
}

/// What the people's views show of a module's flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModuleFacts {
    pub owner: String,
    /// The flows it waits for that exist: id and name.
    pub waits_for: Vec<(String, String)>,
}

fn add(n: &mut u32) {
    *n = n.saturating_add(1);
}

impl PgStore {
    /// Applies a module's declaration (see the module's documentation), in
    /// one transaction, one declaration of an owner at a time.
    /// [`StoreError::Conflict`] when a name is a person's folder's, or two
    /// flows of one folder would share a name; [`StoreError::Invalid`] when
    /// a flow names a folder not declared.
    pub async fn declare_module_flows(&self, d: &Declared) -> Result<DeclaredDone, StoreError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('module-flows:' || $1))")
            .bind(&d.owner)
            .execute(&mut *tx)
            .await?;
        let mut folders = HashMap::new();
        for f in &d.folders {
            let id: String = sqlx::query_scalar(
                "INSERT INTO folders (name, owner, owner_key, permission_action,
                                      permission_resource)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (owner, owner_key) WHERE owner IS NOT NULL
                 DO UPDATE SET name = EXCLUDED.name,
                               permission_action = EXCLUDED.permission_action,
                               permission_resource = EXCLUDED.permission_resource
                 RETURNING id::text",
            )
            .bind(&f.name)
            .bind(&d.owner)
            .bind(&f.key)
            .bind(f.permission.as_ref().map(|p| p.action.as_str()))
            .bind(f.permission.as_ref().map(|p| p.resource.as_str()))
            .fetch_one(&mut *tx)
            .await?;
            folders.insert(f.key.as_str(), id);
        }
        let mut done = DeclaredDone::default();
        for f in &d.flows {
            let folder = folders
                .get(f.folder.as_str())
                .ok_or_else(|| StoreError::Invalid(format!("{}: no folder {}", f.key, f.folder)))?;
            let row = sqlx::query(
                "INSERT INTO flows (folder_id, name, description, engine, line, kind, parameters,
                                    timeout_secs, allow_overlap, owner, owner_key, waits_for,
                                    permission_action, permission_resource)
                 VALUES ($1::uuid, $2, $3, $4, $5, 'chain', '{}', $6, true, $7, $8, $9, $10, $11)
                 ON CONFLICT (owner, owner_key) WHERE owner IS NOT NULL DO UPDATE
                    SET folder_id = EXCLUDED.folder_id, name = EXCLUDED.name,
                        description = EXCLUDED.description, engine = EXCLUDED.engine,
                        line = EXCLUDED.line, timeout_secs = EXCLUDED.timeout_secs,
                        waits_for = EXCLUDED.waits_for,
                        permission_action = EXCLUDED.permission_action,
                        permission_resource = EXCLUDED.permission_resource,
                        enabled = true, updated_at = now()
                  WHERE (flows.folder_id, flows.name, flows.description, flows.engine,
                         flows.line, flows.timeout_secs, flows.waits_for,
                         flows.permission_action, flows.permission_resource, flows.enabled)
                        IS DISTINCT FROM
                        (EXCLUDED.folder_id, EXCLUDED.name, EXCLUDED.description,
                         EXCLUDED.engine, EXCLUDED.line, EXCLUDED.timeout_secs,
                         EXCLUDED.waits_for, EXCLUDED.permission_action,
                         EXCLUDED.permission_resource, true)
                 RETURNING (xmax = 0) AS made",
            )
            .bind(folder)
            .bind(&f.name)
            .bind(&f.description)
            .bind(d.engine.engine.as_str())
            .bind(d.engine.line.as_str())
            .bind(signed(d.timeout_secs)?)
            .bind(&d.owner)
            .bind(&f.key)
            .bind(&f.waits_for)
            .bind(f.permission.as_ref().map(|p| p.action.as_str()))
            .bind(f.permission.as_ref().map(|p| p.resource.as_str()))
            .fetch_optional(&mut *tx)
            .await?;
            match row.map(|r| r.try_get::<bool, _>("made")).transpose()? {
                Some(true) => add(&mut done.made),
                Some(false) => add(&mut done.changed),
                None => {}
            }
        }
        let keys: Vec<&str> = d.flows.iter().map(|f| f.key.as_str()).collect();
        retire(&mut tx, &d.owner, &keys, &mut done).await?;
        let kept: Vec<&str> = d.folders.iter().map(|f| f.key.as_str()).collect();
        sqlx::query(
            "DELETE FROM folders fo WHERE fo.owner = $1 AND fo.owner_key <> ALL($2)
                AND NOT EXISTS (SELECT 1 FROM flows f WHERE f.folder_id = fo.id)",
        )
        .bind(&d.owner)
        .bind(&kept)
        .execute(&mut *tx)
        .await?;
        guard_retired_folders(&mut tx, d, &kept).await?;
        let rows = sqlx::query(
            "SELECT owner_key, id::text AS id FROM flows WHERE owner = $1 AND owner_key = ANY($2)",
        )
        .bind(&d.owner)
        .bind(&keys)
        .fetch_all(&mut *tx)
        .await?;
        for r in rows {
            done.flows.insert(r.try_get("owner_key")?, r.try_get("id")?);
        }
        tx.commit().await?;
        Ok(done)
    }

    /// The id of the module `owner`'s flow `key`, if it is there.
    pub async fn module_flow(&self, owner: &str, key: &str) -> Result<Option<String>, StoreError> {
        let id =
            sqlx::query_scalar("SELECT id::text FROM flows WHERE owner = $1 AND owner_key = $2")
                .bind(owner)
                .bind(key)
                .fetch_optional(&self.pool)
                .await?;
        Ok(id)
    }

    /// Whether `flow_id` is a module's flow (its runs are the module's to
    /// start).
    pub async fn is_module_flow(&self, flow_id: &str) -> Result<bool, StoreError> {
        let owned: Option<bool> =
            sqlx::query_scalar("SELECT owner IS NOT NULL FROM flows WHERE id = $1::uuid")
                .bind(flow_id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(owned.unwrap_or(false))
    }

    /// What the people's views show of the modules' flows of a folder (or
    /// all), by flow id.
    pub async fn module_facts(
        &self,
        folder_id: Option<&str>,
    ) -> Result<HashMap<String, ModuleFacts>, StoreError> {
        let rows = sqlx::query(
            "SELECT f.id::text AS id, f.owner,
                    COALESCE(array_agg(w.id::text ORDER BY w.name)
                               FILTER (WHERE w.id IS NOT NULL), '{}') AS wait_ids,
                    COALESCE(array_agg(w.name ORDER BY w.name)
                               FILTER (WHERE w.id IS NOT NULL), '{}') AS wait_names
               FROM flows f
               LEFT JOIN flows w ON w.owner = f.owner AND w.owner_key = ANY(f.waits_for)
              WHERE f.owner IS NOT NULL AND ($1::uuid IS NULL OR f.folder_id = $1::uuid)
              GROUP BY f.id, f.owner",
        )
        .bind(folder_id)
        .fetch_all(&self.pool)
        .await?;
        let mut out = HashMap::new();
        for r in rows {
            let ids: Vec<String> = r.try_get("wait_ids")?;
            let names: Vec<String> = r.try_get("wait_names")?;
            out.insert(
                r.try_get("id")?,
                ModuleFacts {
                    owner: r.try_get("owner")?,
                    waits_for: ids.into_iter().zip(names).collect(),
                },
            );
        }
        Ok(out)
    }
}

/// What a module's retired folder that names no permission is given: the
/// broadest of the declared folders' (one on every resource, `*` or
/// `<kind>/*`, first; else the first one's action on every resource of its
/// kind). None when no declared folder names one.
#[must_use]
pub(crate) fn retired_permission(folders: &[DeclaredFolder]) -> Option<Permission> {
    let named: Vec<&Permission> = folders
        .iter()
        .filter_map(|f| f.permission.as_ref())
        .collect();
    if let Some(p) = named
        .iter()
        .find(|p| p.resource == "*" || p.resource.ends_with("/*"))
    {
        return Some((*p).clone());
    }
    let p = named.first()?;
    let resource = match p.resource.split_once('/') {
        Some((kind, _)) => format!("{kind}/*"),
        None => "*".to_owned(),
    };
    Some(Permission {
        action: p.action.clone(),
        resource,
    })
}

/// A retired folder kept for its flows' history that names no permission
/// (declared before permissions were) takes the declaration's broadest
/// one ([`retired_permission`]), so it is not left to every viewer.
async fn guard_retired_folders(
    tx: &mut sqlx::PgConnection,
    d: &Declared,
    kept: &[&str],
) -> Result<(), StoreError> {
    let Some(p) = retired_permission(&d.folders) else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE folders SET permission_action = $3, permission_resource = $4
          WHERE owner = $1 AND owner_key <> ALL($2) AND permission_action IS NULL",
    )
    .bind(&d.owner)
    .bind(kept)
    .bind(&p.action)
    .bind(&p.resource)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Retires `owner`'s flows not in `keys`.
async fn retire(
    tx: &mut sqlx::PgConnection,
    owner: &str,
    keys: &[&str],
    done: &mut DeclaredDone,
) -> Result<(), StoreError> {
    let rows = sqlx::query(
        "SELECT f.id::text AS id, f.enabled,
                EXISTS (SELECT 1 FROM runs r WHERE r.flow_id = f.id
                          AND r.state IN ('queued', 'running'))
                OR EXISTS (SELECT 1 FROM chains c WHERE c.flow_id = f.id
                             AND c.state = 'running') AS open,
                EXISTS (SELECT 1 FROM runs r WHERE r.flow_id = f.id)
                OR EXISTS (SELECT 1 FROM chains c WHERE c.flow_id = f.id) AS used
           FROM flows f WHERE f.owner = $1 AND f.owner_key <> ALL($2)
          FOR UPDATE OF f",
    )
    .bind(owner)
    .bind(keys)
    .fetch_all(&mut *tx)
    .await?;
    for r in rows {
        let id: String = r.try_get("id")?;
        if r.try_get("open")? {
            add(&mut done.kept_open);
        } else if !r.try_get::<bool, _>("used")? {
            sqlx::query("DELETE FROM flows WHERE id = $1::uuid")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            add(&mut done.deleted);
        } else if r.try_get("enabled")? {
            sqlx::query("UPDATE flows SET enabled = false, updated_at = now() WHERE id = $1::uuid")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            add(&mut done.retired);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder(key: &str, resource: Option<&str>) -> DeclaredFolder {
        DeclaredFolder {
            key: key.into(),
            name: key.into(),
            permission: resource.map(|r| Permission {
                action: "quality:ViewSources".into(),
                resource: r.into(),
            }),
        }
    }

    #[test]
    fn a_retired_folder_takes_the_broadest_declared_permission() {
        let all = [
            folder("a", Some("source/a")),
            folder("platform", Some("source/*")),
        ];
        assert_eq!(
            retired_permission(&all).map(|p| p.resource),
            Some("source/*".to_owned())
        );
        let some = [folder("x", None), folder("a", Some("source/a"))];
        assert_eq!(
            retired_permission(&some).map(|p| (p.action, p.resource)),
            Some(("quality:ViewSources".to_owned(), "source/*".to_owned()))
        );
        assert_eq!(retired_permission(&[folder("x", None)]), None);
        assert_eq!(
            retired_permission(&[folder("y", Some("thing"))]).map(|p| p.resource),
            Some("*".to_owned())
        );
    }
}
