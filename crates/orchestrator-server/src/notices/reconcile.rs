//! One round of the bell: what every producer wants now, against what the
//! core was told (`notifications_sent`). A body whose digest is the one
//! told is not sent again; a removable notification no longer wanted is
//! removed; a call that fails is left untold, so the next round sends it
//! again. Best effort: nothing else waits for it.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use orchestration_model::{open_windows, RunState};
use orchestrator_postgres::{PgStore, StoreError};
use schedule::Calendar;
use serde_json::Value;

use super::{digest, runs, schedules, Notice};

/// How far back the producers look: the core keeps a finished
/// notification 3 days.
pub const LOOK_BACK_DAYS: i64 = 3;

/// What the core answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BellError {
    /// The core has no notifications (no feature `notifications`).
    Missing,
    /// The core refused the body (its words): sending it again is useless.
    Refused(String),
    /// No answer: worth trying again.
    Down(String),
}

/// The port to the core's `PUT/DELETE /v1/notifications/{key}`.
#[async_trait]
pub trait Bell: Send + Sync {
    async fn put(&self, key: &str, body: &Value) -> Result<(), BellError>;
    async fn remove(&self, key: &str) -> Result<(), BellError>;
}

/// What a round did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Round {
    pub sent: usize,
    pub removed: usize,
    pub failed: usize,
    /// The core has no notifications: the caller waits before the next.
    pub missing: bool,
}

/// Everything the orchestrator wants in the bell at `now`, one per key.
pub async fn wanted(store: &PgStore, now: DateTime<Utc>) -> Result<Vec<Notice>, StoreError> {
    let since = now - Duration::days(LOOK_BACK_DAYS);
    let windows = store.maintenance_windows().await?;
    let open = open_windows(&windows, &Calendar, now);
    let window_of = |cluster: Option<&String>| {
        let o = open.iter().find(|o| Some(&o.cluster) == cluster)?;
        windows
            .iter()
            .find(|w| w.id == o.window_id)
            .map(|w| w.name.clone())
    };
    let mut out: Vec<Notice> = Vec::new();
    for r in store.notice_manual_runs(since).await? {
        let window = match r.state {
            RunState::Queued => window_of(r.cluster.as_ref()),
            _ => None,
        };
        out.push(runs::manual(&r, window.as_deref()));
    }
    out.extend(
        store
            .notice_schedule_failures(since)
            .await?
            .iter()
            .filter_map(runs::schedule),
    );
    out.extend(
        store
            .notice_skipped_fires(since)
            .await?
            .iter()
            .filter_map(schedules::skipped),
    );
    out.extend(
        store
            .notice_stopped_schedules(since)
            .await?
            .iter()
            .map(schedules::stopped),
    );
    let mut keys = HashSet::new();
    out.retain(|n| keys.insert(n.key.clone()));
    Ok(out)
}

/// One round at `now`: sends what changed, removes what went.
pub async fn round(
    store: &PgStore,
    bell: &dyn Bell,
    now: DateTime<Utc>,
) -> Result<Round, StoreError> {
    let told: HashMap<String, (String, bool)> = store
        .notices_told()
        .await?
        .into_iter()
        .map(|t| (t.key, (t.digest, t.removable)))
        .collect();
    let wanted = wanted(store, now).await?;
    let mut done = Round::default();
    for n in &wanted {
        let d = digest(&n.body);
        if told.get(&n.key).is_some_and(|(t, _)| *t == d) {
            continue;
        }
        match bell.put(&n.key, &n.body).await {
            Ok(()) => {
                store.notice_told(&n.key, &d, n.removable).await?;
                done.sent += 1;
            }
            Err(BellError::Missing) => {
                done.missing = true;
                return Ok(done);
            }
            Err(BellError::Refused(why)) => {
                // Not sent again until the body changes.
                tracing::warn!(key = n.key, why, "the bell refused a notification");
                store.notice_told(&n.key, &d, n.removable).await?;
                done.failed += 1;
            }
            Err(BellError::Down(why)) => {
                tracing::warn!(key = n.key, why, "the bell was not told: tried again later");
                done.failed += 1;
                return Ok(done);
            }
        }
    }
    let wanted_keys: HashSet<&str> = wanted.iter().map(|n| n.key.as_str()).collect();
    for (key, (_, removable)) in &told {
        if wanted_keys.contains(key.as_str()) || !removable {
            continue;
        }
        match bell.remove(key).await {
            Ok(()) => {
                store.notice_forget(key).await?;
                done.removed += 1;
            }
            Err(BellError::Missing) => {
                done.missing = true;
                return Ok(done);
            }
            Err(BellError::Refused(why)) => {
                tracing::warn!(key, why, "the bell refused a removal");
                store.notice_forget(key).await?;
            }
            Err(BellError::Down(why)) => {
                tracing::warn!(key, why, "the bell was not told of a removal: later");
                done.failed += 1;
                return Ok(done);
            }
        }
    }
    // What the core forgot by its retention (3 days), a day later.
    store
        .notices_prune(now - Duration::days(LOOK_BACK_DAYS + 1))
        .await?;
    Ok(done)
}
