//! What a person must hold to see a module's folder or flow (quality
//! decision 0118, "Permissions"), as the module declared it: read in one go,
//! and checked by the server against what the core says the person holds.

use sqlx::Row;

use crate::{PgStore, StoreError};

/// An action of the declaring module on one of its resources
/// (`quality:ViewSources` on `source/erp`; `source/*`: every source).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Permission {
    pub action: String,
    pub resource: String,
}

/// A folder or flow that asks for a permission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Guard {
    Folder { id: String, permission: Permission },
    Flow { id: String, permission: Permission },
}

impl PgStore {
    /// Every folder and flow that asks for a permission.
    pub async fn guards(&self) -> Result<Vec<Guard>, StoreError> {
        let rows = sqlx::query(
            "SELECT 'folder' AS what, id::text AS id, permission_action, permission_resource
               FROM folders WHERE permission_action IS NOT NULL
             UNION ALL
             SELECT 'flow', id::text, permission_action, permission_resource
               FROM flows WHERE permission_action IS NOT NULL",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let id: String = r.try_get("id")?;
            let permission = Permission {
                action: r.try_get("permission_action")?,
                resource: r.try_get("permission_resource")?,
            };
            let what: String = r.try_get("what")?;
            out.push(if what == "folder" {
                Guard::Folder { id, permission }
            } else {
                Guard::Flow { id, permission }
            });
        }
        Ok(out)
    }
}
