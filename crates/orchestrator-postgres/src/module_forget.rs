//! A module's folder forgotten for good (quality decision 0118, amended
//! 2026-12-26): what its module deleted on a person's word (a source
//! deleted, confirmed and audited there) goes from the orchestrator with
//! its flows, their runs and logs. A declaration alone never deletes
//! history: a folder no longer declared keeps its retired flows until its
//! module forgets it.

use sqlx::Row;

use crate::{PgStore, StoreError};

/// What forgetting a module's folders did, by folder key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ForgetDone {
    /// Gone: deleted now, or not there.
    pub forgotten: Vec<String>,
    /// A run or chain of its flows still open: kept, asked again later.
    pub kept_open: Vec<String>,
    /// One of its flows is declared (enabled): never deleted.
    pub declared: Vec<String>,
    /// Flows and runs deleted with them.
    pub flows: u64,
    pub runs: u64,
}

impl PgStore {
    /// Deletes each of `owner`'s folders of `keys` with its flows (their
    /// runs, chains, logs and schedules go with them), when none of its
    /// flows is enabled and none has an open run or chain; one module's
    /// declarations and forgets at a time.
    pub async fn forget_module_folders(
        &self,
        owner: &str,
        keys: &[String],
    ) -> Result<ForgetDone, StoreError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('module-flows:' || $1))")
            .bind(owner)
            .execute(&mut *tx)
            .await?;
        let mut done = ForgetDone::default();
        for key in keys {
            let row = sqlx::query(
                "SELECT fo.id::text AS id,
                        EXISTS (SELECT 1 FROM flows f WHERE f.folder_id = fo.id AND f.enabled)
                          AS declared,
                        EXISTS (SELECT 1 FROM flows f JOIN runs r ON r.flow_id = f.id
                                 WHERE f.folder_id = fo.id AND r.state IN ('queued', 'running'))
                        OR EXISTS (SELECT 1 FROM flows f JOIN chains c ON c.flow_id = f.id
                                    WHERE f.folder_id = fo.id AND c.state = 'running') AS open,
                        (SELECT count(*) FROM flows f WHERE f.folder_id = fo.id) AS flows,
                        (SELECT count(*) FROM flows f JOIN runs r ON r.flow_id = f.id
                          WHERE f.folder_id = fo.id) AS runs
                   FROM folders fo WHERE fo.owner = $1 AND fo.owner_key = $2
                  FOR UPDATE OF fo",
            )
            .bind(owner)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(row) = row else {
                done.forgotten.push(key.clone());
                continue;
            };
            // Open first: a flow no longer declared stays enabled while its
            // run or chain is open, until the next declaration retires it.
            if row.try_get("open")? {
                done.kept_open.push(key.clone());
                continue;
            }
            if row.try_get("declared")? {
                done.declared.push(key.clone());
                continue;
            }
            let id: String = row.try_get("id")?;
            sqlx::query("DELETE FROM flows WHERE folder_id = $1::uuid")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM folders WHERE id = $1::uuid")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            done.flows += u64::try_from(row.try_get::<i64, _>("flows")?).unwrap_or(0);
            done.runs += u64::try_from(row.try_get::<i64, _>("runs")?).unwrap_or(0);
            done.forgotten.push(key.clone());
        }
        tx.commit().await?;
        Ok(done)
    }
}
