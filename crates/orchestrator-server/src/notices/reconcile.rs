//! One round of the bell: what every producer wants now, against what the
//! core was told (`notifications_sent`). A body whose digest is the one
//! told is not sent again; a removable notification no longer wanted is
//! removed; a call that fails is left untold, so the next round sends it
//! again. One whose run or schedule is gone (deleted with its flow, or by
//! a person) is removed too, whatever it was; so is one the core refused
//! (an older core that does not take its audience: better none than one
//! seen by whom it was before). Best effort: nothing else waits for it.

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

/// How a body the core refused is kept told (`refused:<digest>`): not sent
/// again until it changes, or until the hourly [`retry_refused`] (the core
/// may have been updated to take it).
pub const REFUSED: &str = "refused:";

/// Forgets the refused bodies, so the next round sends them again.
pub async fn retry_refused(store: &PgStore) -> Result<u64, StoreError> {
    store.notices_forget_digest_prefix(REFUSED).await
}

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

/// What a notification's key is about: a run (by its first attempt) or a
/// schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subject {
    Run(String),
    Schedule(String),
}

/// The subject of one of the orchestrator's keys
/// (`orchestrator:run:<root>`, `…:schedule-failed:<s>`,
/// `…:schedule-stopped:<s>`, `…:skipped:<s>:<day>`), if it names one.
#[must_use]
pub fn subject(key: &str) -> Option<Subject> {
    let rest = key.strip_prefix("orchestrator:")?;
    let (kind, rest) = rest.split_once(':')?;
    let id = rest
        .split(':')
        .next()
        .filter(|id| !id.is_empty())?
        .to_owned();
    match kind {
        "run" => Some(Subject::Run(id)),
        "schedule-failed" | "schedule-stopped" | "skipped" => Some(Subject::Schedule(id)),
        _ => None,
    }
}

/// The told keys not wanted now whose run or schedule is gone.
async fn gone(
    store: &PgStore,
    told: &HashMap<String, (String, bool)>,
    wanted: &HashSet<&str>,
) -> Result<HashSet<String>, StoreError> {
    let mut runs = Vec::new();
    let mut schedules = Vec::new();
    let mut of = Vec::new();
    for key in told.keys().filter(|k| !wanted.contains(k.as_str())) {
        match subject(key) {
            Some(Subject::Run(id)) => {
                runs.push(id.clone());
                of.push((key.clone(), Subject::Run(id)));
            }
            Some(Subject::Schedule(id)) => {
                schedules.push(id.clone());
                of.push((key.clone(), Subject::Schedule(id)));
            }
            None => {}
        }
    }
    let (gone_runs, gone_schedules) = store.notice_subjects_gone(&runs, &schedules).await?;
    let gone_runs: HashSet<String> = gone_runs.into_iter().collect();
    let gone_schedules: HashSet<String> = gone_schedules.into_iter().collect();
    Ok(of
        .into_iter()
        .filter(|(_, s)| match s {
            Subject::Run(id) => gone_runs.contains(id),
            Subject::Schedule(id) => gone_schedules.contains(id),
        })
        .map(|(k, _)| k)
        .collect())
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
        if told
            .get(&n.key)
            .is_some_and(|(t, _)| *t == d || t.strip_prefix(REFUSED) == Some(d.as_str()))
        {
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
                // Not sent again until the body changes; what the bell had
                // under the key (an earlier body, maybe for a wider
                // audience) leaves it.
                tracing::warn!(key = n.key, why, "the bell refused a notification");
                if let Err(e) = bell.remove(&n.key).await {
                    tracing::warn!(key = n.key, error = ?e, "the refused notification was not removed");
                }
                store
                    .notice_told(&n.key, &format!("{REFUSED}{d}"), n.removable)
                    .await?;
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
    let gone = gone(store, &told, &wanted_keys).await?;
    for (key, (_, removable)) in &told {
        if wanted_keys.contains(key.as_str()) || !(*removable || gone.contains(key.as_str())) {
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
