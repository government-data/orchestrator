//! A run's statements (core decision 0090, points 6.2 and 7.3; amendment
//! A1's skipped deletes and placeholders): in order, or side by side where
//! the bundle says a statement needs only some earlier ones (see
//! [`crate::plan`]). Statements side by side hold a slot of the runner's
//! rule statements while Trino runs them (its `rules` group admits that
//! many at once), at most that many of a run waiting for one, so runs
//! take turns; each holds its table's lock only around itself.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::Poll;
use std::time::{Duration, Instant};

use engine_port::LogStream;
use engine_runner::{Outcome, RunContext};
use serde_json::Value;
use tokio::sync::Semaphore;

use crate::bundle::{Bundle, Expects, PlaceholderType, RunAs, Statement};
use crate::check::{class, fits, Answer};
use crate::document::Texts;
use crate::engine::{core_down, transient, TrinoEngine};
use crate::locks::Locks;
use crate::mismatch::names;
use crate::plan::Plan;
use crate::ports::{Core, Trino, TrinoFailure, TrinoUser};
use crate::report::{StatementState, Trail};
use crate::steps::{checked, column, fill, Known};
use crate::tokens::Tokens;

/// A statement's end: Trino's answer, or the outcome and Trino's message.
type Ran = Result<Answer, (Outcome, Option<String>)>;

/// A statement under way: its index, its end and how long Trino took.
type Under<'f> = Pin<Box<dyn Future<Output = (usize, Ran, Duration)> + Send + 'f>>;

/// The statements under way, polled together in the run's task.
struct Running<'f> {
    list: Vec<Under<'f>>,
}

impl<'f> Running<'f> {
    fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    async fn next(&mut self) -> Option<(usize, Ran, Duration)> {
        if self.list.is_empty() {
            return None;
        }
        std::future::poll_fn(|cx| {
            for i in 0..self.list.len() {
                if let Poll::Ready(v) = self.list[i].as_mut().poll(cx) {
                    drop(self.list.swap_remove(i));
                    return Poll::Ready(Some(v));
                }
            }
            Poll::Pending
        })
        .await
    }
}

/// The Trino queries a run has under way, by statement: its engine
/// reference names them all (`id,id,…`), so a repeated attempt stops each.
#[derive(Default)]
pub(crate) struct Queries(Mutex<BTreeMap<usize, String>>);

impl Queries {
    fn joined(m: &BTreeMap<usize, String>) -> String {
        m.values().cloned().collect::<Vec<_>>().join(",")
    }

    fn started(&self, i: usize, id: &str, ctx: &RunContext) {
        let mut m = self.0.lock().unwrap_or_else(|e| e.into_inner());
        m.insert(i, id.to_string());
        ctx.engine_ref(&Self::joined(&m));
    }

    /// Statement `i` ended: the reference names the others still under
    /// way, or this one when none is (it sends the renewal now).
    fn ended(&self, i: usize, ctx: &RunContext) {
        let mut m = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = m.remove(&i) {
            if m.is_empty() {
                ctx.engine_ref(&id);
            } else {
                ctx.engine_ref(&Self::joined(&m));
            }
        }
    }
}

/// The error of a statement that got its lock after another failed: it
/// started nothing, so it is not the run's failure.
const NOT_STARTED: &str = "not_started";

/// Statement `i` failed (or started nothing): the run stops starting
/// statements and `i`'s lock is given back, so one beside it that waits for
/// that table ends too.
async fn stop(shared: &Shared<'_, '_>, i: usize) {
    shared
        .stopped
        .store(true, std::sync::atomic::Ordering::SeqCst);
    shared.locks.release(i).await;
}

/// What every statement of the run shares while it runs.
struct Shared<'s, 't> {
    job: &'s str,
    tokens: tokio::sync::Mutex<&'s mut Tokens<'t>>,
    user: TrinoUser,
    locks: &'s Locks<'s>,
    queries: Queries,
    /// The run's own share of the runner's slots: at most this many of its
    /// statements wait for one.
    own: Semaphore,
    /// A statement failed: one that gets its lock after that starts
    /// nothing.
    stopped: std::sync::atomic::AtomicBool,
}

impl<C: Core, T: Trino> TrinoEngine<C, T> {
    #[allow(clippy::too_many_lines)] // one loop: launch what is ready, take what ended
    pub(crate) async fn statements(
        &self,
        bundle: &Bundle,
        (from, mut known, mut texts): (usize, Known, Texts),
        tokens: &mut Tokens<'_>,
        locks: &Locks<'_>,
        trail: &mut Trail,
    ) -> Outcome {
        let ctx = locks.ctx;
        let total = bundle.statements.len();
        let Some(plan) = Plan::of(bundle) else {
            return Outcome::failed("bundle_invalid");
        };
        let (mut written, mut skipped) = (0u64, 0u64);
        let mut tally = None;
        let mut ended = vec![false; total];
        let mut launched = vec![false; total];
        // Done by an earlier attempt: their rows are not read again.
        for (i, st) in bundle.statements.iter().enumerate().take(from) {
            trail.push(&st.id, StatementState::Done);
            ended[i] = true;
            launched[i] = true;
        }
        if let Some(st) = bundle.statements.get(from) {
            if let Err(o) = locks.whole().await {
                return failed(trail, st, o);
            }
        }
        let shared = Shared {
            job: tokens.job(),
            user: tokens.user(),
            tokens: tokio::sync::Mutex::new(tokens),
            locks,
            queries: Queries::default(),
            own: Semaphore::new(self.statement_slots()),
            stopped: std::sync::atomic::AtomicBool::new(false),
        };
        let shared = &shared;
        let mut running = Running { list: Vec::new() };
        let mut prefix = from;
        let mut failure: Option<Outcome> = None;
        let finish = |i: usize, ended: &mut [bool], prefix: &mut usize| {
            ended[i] = true;
            while *prefix < total && ended[*prefix] {
                *prefix += 1;
            }
        };
        loop {
            // Start every statement that may start now, in order.
            let mut i = prefix;
            while failure.is_none() && i < total {
                if launched[i] {
                    i += 1;
                    continue;
                }
                if !plan.ready(i, &ended, prefix) {
                    // Nothing after a barrier that waits may start.
                    if plan.is_barrier(i) {
                        break;
                    }
                    i += 1;
                    continue;
                }
                launched[i] = true;
                let st = &bundle.statements[i];
                match skips(st, &known).map(|s| s || empty_domains(bundle, st, &texts)) {
                    Ok(false) => {}
                    Ok(true) => {
                        ctx.log(LogStream::System, &format!("statement {} skipped", st.id));
                        trail.push(&st.id, StatementState::Skipped);
                        skipped += 1;
                        finish(i, &mut ended, &mut prefix);
                        ctx.progress(Some(fraction(&ended)), Some(&known.detail(prefix)));
                        locks.after(i).await;
                        // What waited on it may start now.
                        i = prefix;
                        continue;
                    }
                    Err(o) => {
                        failure = Some(failed(trail, st, o));
                        break;
                    }
                }
                let Some(sql) = fill(&st.sql, &known, &texts) else {
                    failure = Some(failed(trail, st, Outcome::failed("step_value_missing")));
                    break;
                };
                running.list.push(Box::pin(self.launch(i, st, sql, shared)));
                i += 1;
            }
            let Some((i, ran, elapsed)) = running.next().await else {
                break;
            };
            let st = &bundle.statements[i];
            shared.queries.ended(i, ctx);
            let answer = match ran {
                Ok(a) => a,
                Err((o, message)) => {
                    if failure.is_none() && o.error_class.as_deref() != Some(NOT_STARTED) {
                        trail.message = message;
                        failure = Some(failed(trail, st, o));
                    }
                    stop(shared, i).await;
                    continue;
                }
            };
            ctx.timed(stage(&st.expects), elapsed);
            let Some(n) = fits(&answer, &st.expects) else {
                ctx.log(
                    LogStream::System,
                    &format!("statement {} answered another shape", st.id),
                );
                if failure.is_none() {
                    failure = Some(failed(trail, st, Outcome::failed("unexpected_answer")));
                }
                stop(shared, i).await;
                continue;
            };
            written += n;
            if let Err(o) = learn(bundle, st, &answer, &mut known) {
                if failure.is_none() {
                    failure = Some(failed(trail, st, o));
                }
                stop(shared, i).await;
                continue;
            }
            if matches!(st.expects, Expects::Domains { .. }) {
                let clock = Instant::now();
                let budget = self.dns_budget;
                let (fills, t) =
                    crate::domains::check(&self.resolver, (bundle, st), &answer, ctx, budget).await;
                ctx.timed("dns", clock.elapsed());
                for (name, rows) in fills {
                    texts.insert(name, rows);
                }
                tally = Some(t);
            }
            // Before its progress: a repeated attempt reads it again.
            if let Err(o) = self.values(shared.job, st, &answer, ctx).await {
                if failure.is_none() {
                    failure = Some(failed(trail, st, o));
                }
                stop(shared, i).await;
                continue;
            }
            trail.done(&st.id, &st.expects, &answer.rows);
            finish(i, &mut ended, &mut prefix);
            ctx.progress(Some(fraction(&ended)), Some(&known.detail(prefix)));
            locks.after(i).await;
        }
        debug_assert!(running.is_empty());
        if let Some(o) = failure {
            return o;
        }
        trail.filled(bundle, &known);
        let mut counts = BTreeMap::from([
            ("statements".into(), (total - from) as u64 - skipped),
            ("statements_skipped".into(), skipped),
            ("rows_written".into(), written),
        ]);
        if let Some(t) = tally {
            t.counts(&mut counts);
        }
        // The snapshots the job pinned, for the core's manifest.
        for p in bundle
            .placeholders
            .iter()
            .filter(|p| p.kind == PlaceholderType::SnapshotId)
        {
            if let Some(v) = known.0.get(&p.name).and_then(|v| v.parse().ok()) {
                counts.insert(format!("snapshot_{}", p.name), v);
            }
        }
        Outcome {
            counts,
            ..Outcome::succeeded()
        }
    }

    /// One statement under way: its table's lock, its token, a slot of
    /// Trino's `rules` group when it goes there, then Trino.
    async fn launch(
        &self,
        i: usize,
        st: &Statement,
        sql: String,
        shared: &Shared<'_, '_>,
    ) -> (usize, Ran, Duration) {
        let ctx = shared.locks.ctx;
        // The lock first: a statement holding a slot never waits for one.
        if let Err(o) = shared.locks.before(i).await {
            return (i, Err((o, None)), Duration::ZERO);
        }
        // A statement beside it failed while it waited: nothing more starts.
        if shared.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            shared.locks.release(i).await;
            return (i, Err((Outcome::failed(NOT_STARTED), None)), Duration::ZERO);
        }
        // After the lock: waiting for one uses a token's time.
        let token = {
            let mut tokens = shared.tokens.lock().await;
            match self.token_for(&mut tokens, st.run_as).await {
                Ok(t) => t,
                Err(e) => return (i, Err((core_down(ctx, &e), None)), Duration::ZERO),
            }
        };
        let rules = st.run_as == RunAs::Report || shared.user == TrinoUser::Rules;
        let _slot = if rules {
            let own = shared.own.acquire().await.ok();
            let slot = self.slots.acquire().await.ok();
            Some((own, slot))
        } else {
            None
        };
        let clock = Instant::now();
        let ran = self
            .step(shared.job, (i, st), &sql, &token, (ctx, &shared.queries))
            .await;
        (i, ran, clock.elapsed())
    }

    /// One statement filled and run, its failure classed, with Trino's
    /// message when it gave one.
    #[allow(clippy::result_large_err)] // once per failed job, moved straight on
    async fn step(
        &self,
        job: &str,
        (i, st): (usize, &Statement),
        sql: &str,
        token: &str,
        (ctx, queries): (&RunContext, &Queries),
    ) -> Ran {
        ctx.log(LogStream::System, &format!("statement {} started", st.id));
        // The query's id in the run's log too: what Trino's own lines name.
        let started = |id: &str| {
            ctx.log(
                LogStream::System,
                &format!("statement {} is Trino query {id}", st.id),
            );
            queries.started(i, id, ctx);
        };
        self.run_one(job, st, sql, token, &started)
            .await
            .map_err(|f| {
                let c = class(&f.kind);
                ctx.log(
                    LogStream::System,
                    &format!("statement {} failed: {}: {}", st.id, f.named(), c.class),
                );
                // Trino's own words, for whoever runs the ETL (the user's
                // ruling of 2026-12-07).
                let message = f.message.as_deref().and_then(crate::ports::one_line);
                if let Some(m) = &message {
                    ctx.log(LogStream::System, &format!("statement {}: Trino says: {m}", st.id));
                }
                // On stdout too, under the run's span (run, kind, attempt):
                // the platform's logs (Loki, Grafana) keep the cause beside
                // the Trino query's own lines.
                tracing::warn!(
                    statement = %st.id,
                    error = %f.named(),
                    class = c.class,
                    cause = message.as_deref().unwrap_or(""),
                    "statement failed"
                );
                for (column, read, table) in f.mismatch.iter().flat_map(|m| m.columns(sql)) {
                    ctx.log(
                        LogStream::System,
                        &format!(
                            "statement {}: column {column} is read as {read}, its table has {table}",
                            st.id
                        ),
                    );
                }
                if let Some(column) = f.missing.as_deref().filter(|c| names(sql, c)) {
                    ctx.log(
                        LogStream::System,
                        &format!("statement {}: column {column} is not in the table it reads", st.id),
                    );
                }
                let o = if c.transient {
                    transient(c.class)
                } else {
                    Outcome::failed(c.class)
                };
                (o, message)
            })
    }

    /// One statement; a source's statement is tried once more with the
    /// previous secrets if it failed for good with the current ones.
    #[allow(clippy::result_large_err)] // a failure is rare and moved straight on
    async fn run_one(
        &self,
        job: &str,
        st: &Statement,
        sql: &str,
        token: &str,
        started: &(dyn for<'q> Fn(&'q str) + Send + Sync),
    ) -> Result<Answer, TrinoFailure> {
        if !st.reads_source {
            return self.trino.run(token, sql, &[], started).await;
        }
        let creds = self
            .core
            .credentials(job)
            .await
            .map_err(|_| TrinoFailure::of_kind("unavailable"))?;
        let current: Vec<(String, String)> = creds
            .iter()
            .map(|c| (c.name.clone(), c.current.clone()))
            .collect();
        match self.trino.run(token, sql, &current, started).await {
            Ok(a) => Ok(a),
            Err(f) if class(&f.kind).transient || creds.iter().all(|c| c.previous.is_none()) => {
                Err(f)
            }
            Err(_) => {
                let previous: Vec<(String, String)> = creds
                    .iter()
                    .map(|c| {
                        (
                            c.name.clone(),
                            c.previous.clone().unwrap_or_else(|| c.current.clone()),
                        )
                    })
                    .collect();
                self.trino.run(token, sql, &previous, started).await
            }
        }
    }
}

/// Whether `st` is skipped: the count its `only_if_rows` names was 0.
fn skips(st: &Statement, known: &Known) -> Result<bool, Outcome> {
    let Some(o) = &st.only_if_rows else {
        return Ok(false);
    };
    match known.0.get(&format!("c.{}", o.after)).map(String::as_str) {
        Some("0") => Ok(true),
        Some(_) => Ok(false),
        None => Err(Outcome::failed("step_value_missing")),
    }
}

/// Whether `st` writes a domains read's outcome that holds no domain: it
/// is skipped, as nothing would be written.
fn empty_domains(bundle: &Bundle, st: &Statement, texts: &Texts) -> bool {
    bundle
        .placeholders
        .iter()
        .filter(|p| p.kind == PlaceholderType::Domains)
        .any(|p| st.sql.contains(&format!("{{{{{}}}}}", p.name)) && texts.get(&p.name) == Some(""))
}

/// A statement's stage in the runner's metrics, by what it answers: a
/// fixed name, never its id.
fn stage(expects: &Expects) -> &'static str {
    match expects {
        Expects::Count { .. } => "write",
        Expects::Rows { .. } | Expects::Domains { .. } => "read",
        Expects::Values { .. } | Expects::Text { .. } => "values",
        Expects::Done => "layout",
    }
}

/// The job's end at `st`: a failure for good marks it failed in the
/// report; one cut, to be repeated, is not reported.
fn failed(trail: &mut Trail, st: &Statement, o: Outcome) -> Outcome {
    if o.interruption.is_none() {
        trail.push(&st.id, StatementState::Failed);
    }
    o
}

#[allow(clippy::cast_precision_loss)]
fn fraction(ended: &[bool]) -> f64 {
    ended.iter().filter(|e| **e).count() as f64 / ended.len() as f64
}

/// What a later step needs from `st`'s answer: a count an `only_if_rows`
/// waits on, and the placeholders it is the source of, checked by type.
fn learn(
    bundle: &Bundle,
    st: &Statement,
    answer: &Answer,
    known: &mut Known,
) -> Result<(), Outcome> {
    let counted = bundle
        .statements
        .iter()
        .any(|s| s.only_if_rows.as_ref().is_some_and(|o| o.after == st.id));
    if counted {
        let n = answer
            .rows
            .first()
            .and_then(|r| r.first())
            .and_then(Value::as_u64);
        let n = n.ok_or_else(|| Outcome::failed("step_value_invalid"))?;
        known.0.insert(format!("c.{}", st.id), n.to_string());
    }
    for (p, from) in bundle
        .placeholders
        .iter()
        .filter(|p| p.kind != PlaceholderType::Domains)
        .filter_map(|p| Some((p, p.from.as_ref()?)))
        .filter(|(_, from)| from.statement == st.id)
    {
        let value = column(answer, &from.column)
            .and_then(|v| checked(v, p.kind))
            .ok_or_else(|| Outcome::failed("step_value_invalid"))?;
        known.0.insert(p.name.clone(), value);
    }
    Ok(())
}
