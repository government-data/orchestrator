//! A setup's fingerprint forgotten (core decision 0090, point 2; ruling
//! 66): what a setup step made is gone (a dataset deleted with its lake
//! tables, a source's catalog dropped), so the next chain naming its key
//! runs it again, even with the same fingerprint. A setup done after the
//! module asked (made again since) is kept.

use chrono::{DateTime, Utc};

use crate::{PgStore, StoreError};

/// What forgetting setups did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetupsForgotten {
    /// Gone: deleted now, or not there.
    pub forgotten: Vec<String>,
    /// Done again after it was asked: kept, nothing more to do.
    pub newer: Vec<String>,
}

impl PgStore {
    /// Deletes each setup of `asked` (its key, and when the module asked)
    /// done at or before it was asked.
    pub async fn forget_setups(
        &self,
        asked: &[(String, DateTime<Utc>)],
    ) -> Result<SetupsForgotten, StoreError> {
        let mut done = SetupsForgotten::default();
        let mut tx = self.pool.begin().await?;
        for (key, before) in asked {
            let kept: Option<bool> = sqlx::query_scalar(
                "WITH gone AS (DELETE FROM setups WHERE key = $1 AND done_at <= $2 RETURNING key)
                 SELECT EXISTS (SELECT 1 FROM setups s WHERE s.key = $1
                                   AND NOT EXISTS (SELECT 1 FROM gone))",
            )
            .bind(key)
            .bind(before)
            .fetch_optional(&mut *tx)
            .await?;
            if kept == Some(true) {
                done.newer.push(key.clone());
            } else {
                done.forgotten.push(key.clone());
            }
        }
        tx.commit().await?;
        Ok(done)
    }
}
