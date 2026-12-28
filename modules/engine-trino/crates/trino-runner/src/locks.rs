//! The per-table mutex (core decision 0090, point 4; ruling 92(b)): the
//! core marks each statement that needs one writer per table with a signed
//! `lock`, the table's name `<catalog>.<schema>.<table>` (for gold,
//! `lake_<bucket>.quality_gold.<table>`). One writer per table at a time, held only
//! around the writes (point 4: "only the final insert, flip and delete of
//! a job wait for the lock"): a statement takes its table's lock just
//! before it runs and gives it back right after; statements in order one
//! right after another that name the same lock (a delete, then the insert
//! that replaces its rows) hold it from the first to the last. A run holds
//! at most one table's lock at a time, so two runs never wait on each
//! other's. Within the runner a table's lock is first a mutex its runs
//! share, then the orchestrator's (across runners); one not granted is
//! asked again after a wait, the run's lease renewed meanwhile.
//!
//! A run that writes a locked table also holds its dataset's lock,
//! `dataset:<d>`, from its start to its end: two runs of one dataset (an
//! evaluate and the cut's evaluate run again, a retract) never interleave
//! their writes, as when a run held every table's lock for its whole
//! length. What a run holds when it fails or is cancelled is given back at
//! its end.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use engine_port::{is_lock_name, LogStream};
use engine_runner::{CallError, Outcome, RunContext};
use orchestration_model::Interruption;
use tokio::sync::OwnedMutexGuard;

use crate::bundle::Bundle;

/// How long a run waits before it asks again for a lock not granted.
pub(crate) const LOCK_WAIT: Duration = Duration::from_secs(5);

/// Whether `name` is a statement's lock: three parts `[a-z0-9_]` joined
/// by `.`, the catalog 1 to 80 bytes (a layers bucket's `lake_<b>` or
/// `lake_maint_<b>`), schema and table 1 to 63, a lock name the engine
/// port takes.
pub(crate) fn is_table_lock(name: &str) -> bool {
    let parts: Vec<&str> = name.split('.').collect();
    is_lock_name(name)
        && parts.len() == 3
        && parts.iter().enumerate().all(|(i, p)| {
            (1..=if i == 0 { 80 } else { 63 }).contains(&p.len())
                && p.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
}

/// The tables' mutexes of this runner, shared by its runs.
#[derive(Debug, Default)]
pub(crate) struct Tables(Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>);

impl Tables {
    fn of(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(lock(&self.0).entry(name.to_string()).or_default())
    }
}

/// A run's context and the locks its bundle names.
pub(crate) struct Locks<'a> {
    pub(crate) ctx: &'a RunContext,
    wait: Duration,
    /// Per statement, its lock's stretch: first and last statement, name.
    stretch: Vec<Option<(usize, usize, String)>>,
    tables: Arc<Tables>,
    /// The dataset's lock, when the run writes a locked table.
    dataset: Option<String>,
    /// The orchestrator's locks asked for and not given back, shared with
    /// the run's end.
    held: Arc<Mutex<BTreeSet<String>>>,
    /// The runner's table mutexes held, by their stretch's first statement.
    guards: Mutex<BTreeMap<usize, OwnedMutexGuard<()>>>,
}

impl<'a> Locks<'a> {
    pub(crate) fn new(
        bundle: &Bundle,
        ctx: &'a RunContext,
        (wait, tables): (Duration, Arc<Tables>),
        held: Arc<Mutex<BTreeSet<String>>>,
    ) -> Self {
        let mut stretch: Vec<Option<(usize, usize, String)>> = Vec::new();
        for (i, st) in bundle.statements.iter().enumerate() {
            let Some(name) = &st.lock else {
                stretch.push(None);
                continue;
            };
            // In order right after a statement in order of the same lock:
            // the same stretch.
            let joins = i > 0
                && st.needs.is_none()
                && bundle.statements[i - 1].needs.is_none()
                && stretch[i - 1].as_ref().is_some_and(|s| &s.2 == name);
            let first = if joins {
                stretch[i - 1].as_ref().map_or(i, |s| s.0)
            } else {
                i
            };
            for s in stretch.iter_mut().flatten().filter(|s| s.0 == first) {
                s.1 = i;
            }
            stretch.push(Some((first, i, name.clone())));
        }
        let dataset = bundle
            .dataset
            .as_deref()
            .filter(|_| stretch.iter().any(Option::is_some))
            .map(|d| format!("dataset:{d}"))
            .filter(|n| is_lock_name(n));
        Self {
            ctx,
            wait,
            stretch,
            tables,
            dataset,
            held,
            guards: Mutex::default(),
        }
    }

    /// At the run's start: its dataset's lock, if it writes a locked table.
    pub(crate) async fn whole(&self) -> Result<(), Outcome> {
        match &self.dataset {
            Some(name) => self.take(name, false).await,
            None => Ok(()),
        }
    }

    /// Before statement `i`: its lock, unless its stretch holds it already
    /// (a repeated attempt may start within a stretch).
    pub(crate) async fn before(&self, i: usize) -> Result<(), Outcome> {
        let Some((first, _, name)) = self.stretch.get(i).cloned().flatten() else {
            return Ok(());
        };
        if lock(&self.guards).contains_key(&first) {
            return Ok(());
        }
        let mutex = self.tables.of(&name);
        let (guard, waited) = match Arc::clone(&mutex).try_lock_owned() {
            Ok(g) => (g, false),
            Err(_) => {
                self.waiting(&name);
                (mutex.lock_owned().await, true)
            }
        };
        self.take(&name, waited).await?;
        lock(&self.guards).insert(first, guard);
        Ok(())
    }

    fn waiting(&self, name: &str) {
        self.ctx
            .log(LogStream::System, &format!("waiting for lock {name}"));
    }

    async fn take(&self, name: &str, logged: bool) -> Result<(), Outcome> {
        // Recorded before asking: one granted to an ask a cancel cut short
        // is given back too.
        lock(&self.held).insert(name.to_string());
        let mut logged = logged;
        loop {
            match self.ctx.lock(name).await {
                Ok(true) => return Ok(()),
                Ok(false) | Err(CallError::Unreachable(_)) => {
                    if !logged {
                        self.waiting(name);
                        logged = true;
                    }
                    tokio::time::sleep(self.wait).await;
                }
                // The orchestrator gave the run's lease away: the runner fences it.
                Err(CallError::Lease) => {
                    return Err(Outcome {
                        interruption: Some(Interruption::RunnerIsolated),
                        ..Outcome::failed("lease_lost")
                    })
                }
                Err(CallError::Refused(..)) => return Err(Outcome::failed("lock_refused")),
            }
        }
    }

    /// After statement `i` (done or skipped): the lock of the stretch it
    /// ends is given back. One the orchestrator did not take back now is at
    /// the run's end.
    pub(crate) async fn after(&self, i: usize) {
        let Some((first, last, name)) = self.stretch.get(i).cloned().flatten() else {
            return;
        };
        if last != i {
            return;
        }
        let Some(guard) = lock(&self.guards).remove(&first) else {
            return;
        };
        if lock(&self.held).contains(&name) && self.ctx.unlock(&name).await.is_ok() {
            lock(&self.held).remove(&name);
        }
        drop(guard);
    }
}

impl Locks<'_> {
    /// Statement `i` failed: the lock it holds is given back now, wherever
    /// it is in its stretch, so a statement beside it that waits for the
    /// same table does not wait for ever (the run ends only once every
    /// statement under way has).
    pub(crate) async fn release(&self, i: usize) {
        let Some((first, _, name)) = self.stretch.get(i).cloned().flatten() else {
            return;
        };
        let Some(guard) = lock(&self.guards).remove(&first) else {
            return;
        };
        if lock(&self.held).contains(&name) && self.ctx.unlock(&name).await.is_ok() {
            lock(&self.held).remove(&name);
        }
        drop(guard);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// At the run's end: gives back every lock it still holds.
pub(crate) async fn give_back(ctx: &RunContext, held: &Mutex<BTreeSet<String>>) {
    let names = std::mem::take(&mut *lock(held));
    for name in names {
        let _ = ctx.unlock(&name).await;
    }
}

#[cfg(test)]
mod bucket_lock_tests {
    use super::is_table_lock;

    #[test]
    fn a_layers_bucket_s_tables_take_locks() {
        assert!(is_table_lock("lake_qd_lake.quality_gold.run_summary"));
        let long = format!("lake_maint_{}.ventas_bronze.ventas", "a".repeat(63));
        assert!(is_table_lock(&long));
        assert!(!is_table_lock(&format!("lake_{}.s.t", "a".repeat(76))));
        assert!(!is_table_lock(&format!("lake.{}.t", "a".repeat(64))));
        assert!(!is_table_lock("lake.s"));
    }
}
