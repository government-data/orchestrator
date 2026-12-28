//! What the orchestrator's notifications read (core decision 0113): the
//! runs people started, the scheduled runs that failed, the fires a
//! schedule did not run and the schedules that stopped; and what the core
//! was last told. The core's own flow and every chain are left out: they
//! are the quality module's cuts, which it notifies itself.

use chrono::{DateTime, NaiveDate, Utc};
use orchestration_model::RunState;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::{corrupt, Permission, PgStore, StoreError};

/// A run as its notification needs it: the newest attempt of a run and
/// its repetitions, with the first attempt's id (`root`).
#[derive(Debug, Clone, PartialEq)]
pub struct NoticeRun {
    pub root: String,
    pub id: String,
    pub flow_id: String,
    pub flow_name: String,
    pub folder_name: String,
    pub engine: String,
    pub cluster: Option<String>,
    pub state: RunState,
    pub schedule_id: Option<String>,
    pub attempt: u32,
    pub queued_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub progress_fraction: Option<f64>,
    pub interruption: Option<String>,
    pub error_class: Option<String>,
    pub counts: Value,
    /// A failed run's newest line of the system log naming the engine's
    /// own words (`…: <engine> says: …`), else its newest system line.
    pub cause: Option<String>,
    /// What a person must hold to see its flow (the flow's, else its
    /// folder's, quality decision 0118); `None`: whoever sees flows.
    pub permission: Option<Permission>,
}

/// A schedule of a person whose runs failed: the newest failure, how many
/// failed in a row before it, and the first success after it.
#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleFailures {
    pub failed: NoticeRun,
    pub in_a_row: u32,
    pub recovered: Option<(String, DateTime<Utc>)>,
}

/// The fires of a schedule not run on one day (UTC).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedFires {
    pub schedule_id: String,
    pub flow_id: String,
    pub flow_name: String,
    pub core_id: Option<String>,
    pub day: NaiveDate,
    /// Skipped by a maintenance window that skips, and its name.
    pub window_fires: u32,
    pub window_name: Option<String>,
    /// Not run by the missed-fire policy.
    pub missed_fires: u32,
    pub first_fire: Option<DateTime<Utc>>,
    pub last_fire: Option<DateTime<Utc>>,
    /// What a person must hold to see its flow; `None`: whoever sees flows.
    pub permission: Option<Permission>,
}

/// A schedule the scheduler stopped: its next fire could not be computed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoppedSchedule {
    pub schedule_id: String,
    pub flow_id: String,
    pub flow_name: String,
    pub core_id: Option<String>,
    pub detail: String,
    pub noted_at: DateTime<Utc>,
    /// What a person must hold to see its flow; `None`: whoever sees flows.
    pub permission: Option<Permission>,
}

/// A note of the scheduler about a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleNote {
    pub schedule_id: String,
    /// `window`, `missed` or `stopped`.
    pub kind: &'static str,
    pub fires: u32,
    pub window_id: Option<String>,
    pub first_fire: Option<DateTime<Utc>>,
    pub last_fire: Option<DateTime<Utc>>,
    pub detail: Option<String>,
}

/// A row of `notifications_sent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Told {
    pub key: String,
    pub digest: String,
    pub removable: bool,
}

const NOTICE_COLUMNS: &str = "r.id::text AS id, r.flow_id::text AS flow_id, f.name AS flow_name,
    fo.name AS folder_name, r.engine, r.cluster, r.state, r.schedule_id::text AS schedule_id,
    r.attempt, r.queued_at, r.started_at, r.finished_at, r.progress_fraction, r.interruption,
    r.error_class, r.counts, CASE WHEN f.permission_action IS NOT NULL THEN f.permission_action
         ELSE fo.permission_action END AS permission_action,
    CASE WHEN f.permission_action IS NOT NULL THEN f.permission_resource
         ELSE fo.permission_resource END AS permission_resource,
    CASE WHEN r.state IN ('failed', 'timed_out', 'lost') THEN COALESCE(
        (SELECT g.line FROM run_logs g WHERE g.run_id = r.id AND g.stream = 'system'
            AND g.line LIKE '% says: %' ORDER BY g.seq DESC LIMIT 1),
        (SELECT g.line FROM run_logs g WHERE g.run_id = r.id AND g.stream = 'system'
            ORDER BY g.seq DESC LIMIT 1)) END AS cause";

/// The chain of attempts from each root in `roots` (a query naming
/// `root`), and the newest of each.
const LAST_ATTEMPT: &str = "chain AS (
        SELECT root, root AS id, 1 AS depth FROM roots
        UNION ALL
        SELECT c.root, n.id, c.depth + 1 FROM chain c JOIN runs n ON n.retry_of = c.id
         WHERE c.depth < 100
    ), last AS (
        SELECT DISTINCT ON (root) root, id FROM chain ORDER BY root, depth DESC
    )";

fn notice_run(r: &PgRow, root: String) -> Result<NoticeRun, StoreError> {
    let state: String = r.try_get("state")?;
    let attempt: i32 = r.try_get("attempt")?;
    Ok(NoticeRun {
        root,
        id: r.try_get("id")?,
        flow_id: r.try_get("flow_id")?,
        flow_name: r.try_get("flow_name")?,
        folder_name: r.try_get("folder_name")?,
        engine: r.try_get("engine")?,
        cluster: r.try_get("cluster")?,
        state: RunState::parse(&state).map_err(|_| corrupt("a run's state"))?,
        schedule_id: r.try_get("schedule_id")?,
        attempt: u32::try_from(attempt).map_err(|_| corrupt("a run's attempt"))?,
        queued_at: r.try_get("queued_at")?,
        started_at: r.try_get("started_at")?,
        finished_at: r.try_get("finished_at")?,
        progress_fraction: r.try_get("progress_fraction")?,
        interruption: r.try_get("interruption")?,
        error_class: r.try_get("error_class")?,
        counts: r.try_get("counts")?,
        cause: r.try_get("cause")?,
        permission: permission(r)?,
    })
}

/// The `permission_action` and `permission_resource` of a row, if any.
fn permission(r: &PgRow) -> Result<Option<Permission>, StoreError> {
    let action: Option<String> = r.try_get("permission_action")?;
    let resource: Option<String> = r.try_get("permission_resource")?;
    Ok(action
        .zip(resource)
        .map(|(action, resource)| Permission { action, resource }))
}

fn count(n: i64) -> u32 {
    u32::try_from(n.max(0)).unwrap_or(u32::MAX)
}

impl PgStore {
    /// The runs people started (not a chain's, not on the core's flow nor a
    /// module's)
    /// queued since `since` or still open, each at its newest attempt.
    pub async fn notice_manual_runs(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<NoticeRun>, StoreError> {
        let sql = format!(
            "WITH RECURSIVE roots AS (
                SELECT r.id AS root FROM runs r CROSS JOIN settings s
                 WHERE r.retry_of IS NULL AND r.chain_id IS NULL AND r.trigger = 'manual'
                   AND r.flow_id IS DISTINCT FROM s.core_flow_id
                   AND NOT EXISTS (SELECT 1 FROM flows mf
                                    WHERE mf.id = r.flow_id AND mf.owner IS NOT NULL)
                   AND (r.queued_at >= $1 OR r.state IN ('queued', 'running'))
            ), {LAST_ATTEMPT}
            SELECT l.root::text AS root, {NOTICE_COLUMNS}
              FROM last l JOIN runs r ON r.id = l.id JOIN flows f ON f.id = r.flow_id
              JOIN folders fo ON fo.id = f.folder_id
             ORDER BY r.queued_at DESC LIMIT 500"
        );
        let rows = sqlx::query(&sql).bind(since).fetch_all(&self.pool).await?;
        rows.iter()
            .map(|r| notice_run(r, r.try_get("root")?))
            .collect()
    }

    /// The schedules of people whose newest failed run (not repeated)
    /// finished since `since`, with the failures in a row and the first
    /// success after it.
    pub async fn notice_schedule_failures(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<ScheduleFailures>, StoreError> {
        let sql = format!(
            "WITH ended AS (
                SELECT r.id, r.schedule_id, r.state, r.finished_at FROM runs r
                  JOIN schedules sc ON sc.id = r.schedule_id
                 WHERE sc.core_id IS NULL AND r.chain_id IS NULL AND r.trigger = 'schedule'
                   AND r.queued_at >= $1 - interval '1 day' AND r.finished_at >= $1
                   AND r.state NOT IN ('queued', 'running', 'cancelled')
                   AND NOT EXISTS (SELECT 1 FROM runs n WHERE n.retry_of = r.id)
            ), bad AS (
                SELECT DISTINCT ON (schedule_id) schedule_id, id, finished_at FROM ended
                 WHERE state <> 'succeeded' ORDER BY schedule_id, finished_at DESC
            )
            SELECT {NOTICE_COLUMNS}, b.id::text AS root,
                (SELECT count(*) FROM ended e WHERE e.schedule_id = b.schedule_id
                    AND e.state <> 'succeeded' AND e.finished_at <= b.finished_at
                    AND e.finished_at > COALESCE((SELECT max(o.finished_at) FROM ended o
                        WHERE o.schedule_id = b.schedule_id AND o.state = 'succeeded'
                          AND o.finished_at < b.finished_at), '-infinity')) AS in_a_row,
                (SELECT o.id::text FROM ended o WHERE o.schedule_id = b.schedule_id
                    AND o.state = 'succeeded' AND o.finished_at > b.finished_at
                  ORDER BY o.finished_at LIMIT 1) AS recovered_id,
                (SELECT min(o.finished_at) FROM ended o WHERE o.schedule_id = b.schedule_id
                    AND o.state = 'succeeded' AND o.finished_at > b.finished_at) AS recovered_at
              FROM bad b JOIN runs r ON r.id = b.id JOIN flows f ON f.id = r.flow_id
              JOIN folders fo ON fo.id = f.folder_id
             LIMIT 500"
        );
        let rows = sqlx::query(&sql).bind(since).fetch_all(&self.pool).await?;
        rows.iter()
            .map(|r| {
                let id: Option<String> = r.try_get("recovered_id")?;
                let at: Option<DateTime<Utc>> = r.try_get("recovered_at")?;
                Ok(ScheduleFailures {
                    failed: notice_run(r, r.try_get("root")?)?,
                    in_a_row: count(r.try_get("in_a_row")?),
                    recovered: id.zip(at),
                })
            })
            .collect()
    }

    /// The fires not run since `since`, per schedule and day (UTC).
    pub async fn notice_skipped_fires(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<SkippedFires>, StoreError> {
        let rows = sqlx::query(
            "SELECT n.schedule_id::text AS schedule_id, sc.flow_id::text AS flow_id,
                    f.name AS flow_name, sc.core_id, (n.noted_at AT TIME ZONE 'UTC')::date AS day,
                    COALESCE(sum(n.fires) FILTER (WHERE n.kind = 'window'), 0) AS window_fires,
                    COALESCE(sum(n.fires) FILTER (WHERE n.kind = 'missed'), 0) AS missed_fires,
                    max(w.name) AS window_name, min(n.first_fire) AS first_fire,
                    max(n.last_fire) AS last_fire,
                    CASE WHEN f.permission_action IS NOT NULL THEN f.permission_action
                        ELSE fo.permission_action END AS permission_action,
                   CASE WHEN f.permission_action IS NOT NULL THEN f.permission_resource
                        ELSE fo.permission_resource END AS permission_resource
               FROM schedule_notes n JOIN schedules sc ON sc.id = n.schedule_id
               JOIN flows f ON f.id = sc.flow_id JOIN folders fo ON fo.id = f.folder_id
               LEFT JOIN maintenance_windows w ON w.id = n.window_id
              WHERE n.kind IN ('window', 'missed') AND n.noted_at >= $1
              GROUP BY n.schedule_id, sc.flow_id, f.name, sc.core_id, day,
                       f.permission_action, f.permission_resource,
                       fo.permission_action, fo.permission_resource
              ORDER BY day DESC LIMIT 500",
        )
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(SkippedFires {
                    schedule_id: r.try_get("schedule_id")?,
                    flow_id: r.try_get("flow_id")?,
                    flow_name: r.try_get("flow_name")?,
                    core_id: r.try_get("core_id")?,
                    day: r.try_get("day")?,
                    window_fires: count(r.try_get("window_fires")?),
                    window_name: r.try_get("window_name")?,
                    missed_fires: count(r.try_get("missed_fires")?),
                    first_fire: r.try_get("first_fire")?,
                    last_fire: r.try_get("last_fire")?,
                    permission: permission(r)?,
                })
            })
            .collect()
    }

    /// The schedules stopped since `since` and not enabled again since.
    pub async fn notice_stopped_schedules(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<StoppedSchedule>, StoreError> {
        let rows = sqlx::query(
            "SELECT DISTINCT ON (n.schedule_id) n.schedule_id::text AS schedule_id,
                    sc.flow_id::text AS flow_id, f.name AS flow_name, sc.core_id,
                    COALESCE(n.detail, '') AS detail, n.noted_at,
                    CASE WHEN f.permission_action IS NOT NULL THEN f.permission_action
                        ELSE fo.permission_action END AS permission_action,
                   CASE WHEN f.permission_action IS NOT NULL THEN f.permission_resource
                        ELSE fo.permission_resource END AS permission_resource
               FROM schedule_notes n JOIN schedules sc ON sc.id = n.schedule_id
               JOIN flows f ON f.id = sc.flow_id JOIN folders fo ON fo.id = f.folder_id
              WHERE n.kind = 'stopped' AND n.noted_at >= $1 AND NOT sc.enabled
              ORDER BY n.schedule_id, n.noted_at DESC",
        )
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(StoppedSchedule {
                    schedule_id: r.try_get("schedule_id")?,
                    flow_id: r.try_get("flow_id")?,
                    flow_name: r.try_get("flow_name")?,
                    core_id: r.try_get("core_id")?,
                    detail: r.try_get("detail")?,
                    noted_at: r.try_get("noted_at")?,
                    permission: permission(r)?,
                })
            })
            .collect()
    }

    /// Of `runs` and `schedules` (ids as text), those that are not there
    /// any more (deleted with their flow, or by a person): their
    /// notifications leave the bell.
    pub async fn notice_subjects_gone(
        &self,
        runs: &[String],
        schedules: &[String],
    ) -> Result<(Vec<String>, Vec<String>), StoreError> {
        if runs.is_empty() && schedules.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let gone_runs: Vec<String> = sqlx::query_scalar(
            "SELECT x FROM unnest($1::text[]) x
              WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.id::text = x)",
        )
        .bind(runs)
        .fetch_all(&self.pool)
        .await?;
        let gone_schedules: Vec<String> = sqlx::query_scalar(
            "SELECT x FROM unnest($1::text[]) x
              WHERE NOT EXISTS (SELECT 1 FROM schedules s WHERE s.id::text = x)",
        )
        .bind(schedules)
        .fetch_all(&self.pool)
        .await?;
        Ok((gone_runs, gone_schedules))
    }

    /// Notes what a schedule's fire did not do.
    pub async fn note_schedule(&self, n: &ScheduleNote) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO schedule_notes
                (schedule_id, kind, fires, window_id, first_fire, last_fire, detail)
             VALUES ($1::uuid, $2, $3, $4::uuid, $5, $6, left($7, 500))",
        )
        .bind(&n.schedule_id)
        .bind(n.kind)
        .bind(i32::try_from(n.fires).unwrap_or(i32::MAX))
        .bind(&n.window_id)
        .bind(n.first_fire)
        .bind(n.last_fire)
        .bind(&n.detail)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// What the core was last told.
    pub async fn notices_told(&self) -> Result<Vec<Told>, StoreError> {
        let rows = sqlx::query("SELECT key, digest, removable FROM notifications_sent")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|r| {
                Ok(Told {
                    key: r.try_get("key")?,
                    digest: r.try_get("digest")?,
                    removable: r.try_get("removable")?,
                })
            })
            .collect()
    }

    /// Keeps what the core was told of `key`.
    pub async fn notice_told(
        &self,
        key: &str,
        digest: &str,
        removable: bool,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO notifications_sent (key, digest, removable) VALUES ($1, $2, $3)
             ON CONFLICT (key) DO UPDATE SET digest = EXCLUDED.digest,
                    removable = EXCLUDED.removable, sent_at = now()",
        )
        .bind(key)
        .bind(digest)
        .bind(removable)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Forgets every told key whose digest starts with `prefix`.
    pub async fn notices_forget_digest_prefix(&self, prefix: &str) -> Result<u64, StoreError> {
        let done = sqlx::query("DELETE FROM notifications_sent WHERE starts_with(digest, $1)")
            .bind(prefix)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected())
    }

    /// Forgets `key` (removed from the bell).
    pub async fn notice_forget(&self, key: &str) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM notifications_sent WHERE key = $1")
            .bind(key)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Forgets what the core forgot by its retention (3 days) and the
    /// scheduler's notes older than `before`.
    pub async fn notices_prune(&self, before: DateTime<Utc>) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM notifications_sent WHERE NOT removable AND sent_at < $1")
            .bind(before)
            .execute(&self.pool)
            .await?;
        sqlx::query("DELETE FROM schedule_notes WHERE noted_at < $1")
            .bind(before)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
