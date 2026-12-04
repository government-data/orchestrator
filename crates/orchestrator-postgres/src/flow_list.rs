//! What the flow list shows of each flow besides the flow (decision 0011,
//! step 6): how many runs it has in each state, its last run, its next
//! fire and its schedules, and what its last deploy left on the cluster.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use orchestration_model::RunState;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::{corrupt, PgStore, StoreError};

/// A flow's last run, queued last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastRun {
    pub id: String,
    pub state: RunState,
    pub queued_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// What its last deploy that succeeded left: the artefact's path, its
/// version as the engine names it, and its digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deployed {
    pub path: String,
    pub version: Option<String>,
    pub sha256: Option<String>,
    pub at: Option<DateTime<Utc>>,
}

/// A flow's line in the list, besides the flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowSummary {
    pub flow_id: String,
    /// Its runs in each state; a state with none is left out.
    pub counts: HashMap<RunState, u64>,
    pub last_run: Option<LastRun>,
    /// The soonest fire of its enabled schedules.
    pub next_run_at: Option<DateTime<Utc>>,
    pub schedules_active: u64,
    pub schedules_paused: u64,
    pub deployed: Option<Deployed>,
}

const SUMMARY: &str = "SELECT f.id::text AS flow_id,
    COALESCE((SELECT jsonb_object_agg(c.state, c.n)
                FROM (SELECT state, count(*) AS n FROM runs
                       WHERE flow_id = f.id GROUP BY state) c), '{}') AS counts,
    l.id::text AS last_id, l.state AS last_state, l.queued_at AS last_queued_at,
    l.started_at AS last_started_at, l.finished_at AS last_finished_at,
    (SELECT min(next_fire_at) FROM schedules WHERE flow_id = f.id AND enabled) AS next_run_at,
    (SELECT count(*) FROM schedules WHERE flow_id = f.id AND enabled) AS schedules_active,
    (SELECT count(*) FROM schedules WHERE flow_id = f.id AND NOT enabled) AS schedules_paused,
    d.path AS deployed_path, d.version AS deployed_version, d.sha256 AS deployed_sha256,
    d.finished_at AS deployed_at
  FROM flows f
  LEFT JOIN LATERAL (SELECT id, state, queued_at, started_at, finished_at FROM runs
                      WHERE flow_id = f.id ORDER BY queued_at DESC, id DESC LIMIT 1) l ON true
  LEFT JOIN LATERAL (SELECT COALESCE(path, source_path) AS path, version, sha256, finished_at
                       FROM deploys WHERE flow_id = f.id AND state = 'succeeded'
                      ORDER BY finished_at DESC NULLS LAST LIMIT 1) d ON true
  WHERE $1::uuid IS NULL OR f.folder_id = $1::uuid";

fn count(r: &PgRow, column: &str) -> Result<u64, StoreError> {
    let n: i64 = r.try_get(column)?;
    u64::try_from(n).map_err(|_| corrupt("a count"))
}

fn summary(r: &PgRow) -> Result<FlowSummary, StoreError> {
    let raw: Value = r.try_get("counts")?;
    let mut counts = HashMap::new();
    for (state, n) in raw
        .as_object()
        .ok_or_else(|| corrupt("a flow's run counts"))?
    {
        let state = RunState::parse(state).map_err(|_| corrupt("a run's state"))?;
        let n = n.as_u64().ok_or_else(|| corrupt("a flow's run counts"))?;
        counts.insert(state, n);
    }
    let last_run = match r.try_get::<Option<String>, _>("last_id")? {
        None => None,
        Some(id) => {
            let state: String = r.try_get("last_state")?;
            Some(LastRun {
                id,
                state: RunState::parse(&state).map_err(|_| corrupt("a run's state"))?,
                queued_at: r.try_get("last_queued_at")?,
                started_at: r.try_get("last_started_at")?,
                finished_at: r.try_get("last_finished_at")?,
            })
        }
    };
    let deployed = r
        .try_get::<Option<String>, _>("deployed_path")?
        .map(|path| -> Result<Deployed, StoreError> {
            Ok(Deployed {
                path,
                version: r.try_get("deployed_version")?,
                sha256: r.try_get("deployed_sha256")?,
                at: r.try_get("deployed_at")?,
            })
        })
        .transpose()?;
    Ok(FlowSummary {
        flow_id: r.try_get("flow_id")?,
        counts,
        last_run,
        next_run_at: r.try_get("next_run_at")?,
        schedules_active: count(r, "schedules_active")?,
        schedules_paused: count(r, "schedules_paused")?,
        deployed,
    })
}

impl PgStore {
    /// The summaries of a folder's flows, or of every flow, in no order.
    pub async fn flow_summaries(
        &self,
        folder_id: Option<&str>,
    ) -> Result<Vec<FlowSummary>, StoreError> {
        let rows = sqlx::query(SUMMARY)
            .bind(folder_id)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(summary).collect()
    }
}
