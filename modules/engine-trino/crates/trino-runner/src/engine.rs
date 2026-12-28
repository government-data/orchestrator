//! The engine `trino` as engine-runner drives it (decision 0011): a run is
//! a job of the core; its parameters are the job's id and its bundle's
//! digest. The runner verifies the bundle, then runs its statements in
//! order, each with the job's token (asked again when it has less than
//! five minutes left, core decision 0062 point 5), checking each answer
//! before the next (core decision 0090, points 2, 6.2 and 7.3).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use engine_port::{Claimed, Descriptor, LogStream, RunKind, PORT};
use engine_runner::{Engine, EngineError, Outcome, Refused, RunContext, RunRef};
use orchestration_model::{EngineName, Interruption, Line};
use serde_json::{json, Value};
use tokio::sync::{Notify, Semaphore};

use crate::bundle::{bundle_kid, Bundle, BundleRefused, Expects, Keys, RunAs, SignedBundle};
use crate::domains::{NoResolver, Resolver};
use crate::locks::{give_back, Locks, Tables};
use crate::plan::Plan;
use crate::ports::{Core, CoreError, JobRequest, Trino, TrinoUser};
use crate::report::Trail;
use crate::steps::Known;
use crate::tokens::Tokens;

/// The job kinds of core decision 0090 (point 2), with `prepare` (ruling
/// 66), `rule_test` (ruling 54), `backfill` (ruling 77), `query`, a
/// person's console statement (rulings 80 and 84), and `entity_key`, a
/// person's lookup by a typed document (rulings 81, 85 and 102), and
/// `install`, gold's install as `qd-admin` (ruling of 2026-12-01 on gap B),
/// and `domains`, a cut's e-mail domains checked by DNS (core decision 0097).
pub const KINDS: [&str; 23] = [
    "catalog",
    "install",
    "tables",
    "map",
    "records",
    "prepare",
    "extract",
    "derive",
    "evaluate",
    "backfill",
    "test_rule",
    "rule_test",
    "retract",
    "slas",
    // A campaign's numbers at a cut already evaluated (quality decision
    // 0098, point 8): gold written as the rules user, read back as report.
    "campaign_progress",
    // A dataset's own dashboard row in gold (quality decision 0111, point
    // 5), written as the rules user.
    "dataset_dashboard",
    "maintain",
    "reindex",
    "query",
    "entity_key",
    "domains",
    // The owners' directory read (quality decision 0112; core decision 0098,
    // ruling 8): values reads as its own user, `job_directory_<d>`.
    "directory",
    // A source's fingerprint per day before an incremental extract
    // (quality decision 0109), as the extract user.
    "fingerprint",
];

/// A name the core gives a dataset or a source: `[a-z0-9_]`, 1 to 63.
fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// How long a retry waits for the previous attempt's query to end.
const KILL_WAIT: Duration = Duration::from_secs(60);

/// The engine of engine-trino's job runner.
pub struct TrinoEngine<C, T> {
    pub(crate) core: C,
    pub(crate) trino: T,
    /// The provider's keys, fetched again for a `kid` they lack.
    keys: Mutex<Keys>,
    version: String,
    concurrency: u32,
    kill_poll: Duration,
    /// How long a report's first retry waits.
    pub(crate) report_wait: Duration,
    /// How long a lock not granted waits before it is asked again.
    lock_wait: Duration,
    /// Per running run: the job's token and its cancel signal.
    running: Mutex<HashMap<String, (String, Arc<Notify>)>>,
    /// The DNS a `domains` job asks (core decision 0097); none by default:
    /// every domain unknown.
    pub(crate) resolver: Arc<dyn Resolver>,
    /// How long a `domains` job's lookups may take together.
    pub(crate) dns_budget: Duration,
    /// The rule statements Trino's `rules` group runs at once: every run's
    /// statements that go there share these slots.
    pub(crate) slots: Arc<Semaphore>,
    slot_count: usize,
    /// The tables' locks within the runner, shared by its runs.
    tables: Arc<Tables>,
}

impl<C, T> std::fmt::Debug for TrinoEngine<C, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrinoEngine")
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// A run cut because a service it needs (the core, Trino) did not answer:
/// failed with `c`, to be repeated as its flow says.
pub(crate) fn transient(c: &str) -> Outcome {
    Outcome {
        interruption: Some(Interruption::Dependency),
        ..Outcome::failed(c)
    }
}

/// A core call that failed: its error (the call and an HTTP status or a
/// shape, never a body) goes to the run's log. A refusal for good fails
/// the run as `core_refused`, not repeated; anything else cuts it as
/// `core_unavailable`, to be repeated.
pub(crate) fn core_down(ctx: &RunContext, e: &CoreError) -> Outcome {
    if e.refused {
        ctx.log(LogStream::System, &format!("core refused: {e}"));
        return Outcome::failed("core_refused");
    }
    ctx.log(LogStream::System, &format!("core did not answer: {e}"));
    transient("core_unavailable")
}

/// The bundle route's failure: a 422 is the core refusing to build the
/// job's bundle (a job that does not compile), failed as `bundle_refused`.
fn bundle_failed(ctx: &RunContext, e: &CoreError) -> Outcome {
    if e.refused && e.status == Some(422) {
        ctx.log(LogStream::System, &format!("bundle refused: {e}"));
        return Outcome::failed("bundle_refused");
    }
    core_down(ctx, e)
}

impl<C: Core, T: Trino> TrinoEngine<C, T> {
    /// The engine for Trino `version` (the coordinator's release).
    pub fn new(core: C, trino: T, version: &str, concurrency: u32) -> Self {
        Self {
            core,
            trino,
            keys: Mutex::new(Keys::default()),
            version: version.to_string(),
            concurrency,
            kill_poll: Duration::from_secs(1),
            report_wait: crate::report::REPORT_WAIT,
            lock_wait: crate::locks::LOCK_WAIT,
            running: Mutex::new(HashMap::new()),
            resolver: Arc::new(NoResolver),
            dns_budget: crate::domains::BUDGET,
            slots: Arc::new(Semaphore::new(concurrency.max(1) as usize)),
            slot_count: concurrency.max(1) as usize,
            tables: Arc::default(),
        }
    }

    /// The rule statements it hands Trino at once, across its runs: the
    /// `rules` pool's size, which Trino's `rules` group admits (`R`). A
    /// run's statements that may run side by side take turns for them.
    #[must_use]
    pub fn with_statements(mut self, slots: u32) -> Self {
        let n = slots.max(1) as usize;
        self.slots = Arc::new(Semaphore::new(n));
        self.slot_count = n;
        self
    }

    /// How many slots one run's statements may wait for at once.
    pub(crate) fn statement_slots(&self) -> usize {
        self.slot_count
    }

    /// The DNS a `domains` job asks.
    #[must_use]
    pub fn with_resolver(mut self, resolver: Arc<dyn Resolver>) -> Self {
        self.resolver = resolver;
        self
    }

    /// How long a `domains` job's lookups may take together (tests).
    #[must_use]
    pub fn dns_budget(mut self, budget: Duration) -> Self {
        self.dns_budget = budget;
        self
    }

    /// Polls a killed query, retries a report and asks again for a lock
    /// faster (tests).
    #[must_use]
    pub fn polling_every(mut self, every: Duration) -> Self {
        self.kill_poll = every;
        self.report_wait = every;
        self.lock_wait = every;
        self
    }

    /// The job the operator handed out: the run's kind and attempt, and
    /// its dataset, cut and source from the parameters.
    fn request(run: &Claimed) -> Option<JobRequest> {
        let text = |k: &str| match run.parameters.get(k) {
            None | Some(Value::Null) => Some(None),
            Some(Value::String(s)) => Some(Some(s.clone())),
            Some(_) => None,
        };
        let dataset = text("dataset")?;
        let cut = text("cut")?;
        let source = text("source")?;
        let names_ok =
            dataset.as_deref().is_none_or(is_name) && source.as_deref().is_none_or(is_name);
        let cut_ok = cut.as_deref().is_none_or(|c| {
            c.len() == 10
                && c.bytes().enumerate().all(|(i, b)| {
                    if i == 4 || i == 7 {
                        b == b'-'
                    } else {
                        b.is_ascii_digit()
                    }
                })
        });
        let known = run.parameters.as_object().is_some_and(|o| {
            o.keys()
                .all(|k| ["dataset", "cut", "source"].contains(&k.as_str()))
        });
        (names_ok && cut_ok && known).then(|| JobRequest {
            kind: run.kind.clone(),
            dataset,
            cut,
            source,
            attempt: run.attempt,
        })
    }

    /// The bundle verified with the provider's keys, fetched again once
    /// when its `kid` is not among those held (a rotated key).
    async fn verified(
        &self,
        signed: &SignedBundle,
        job: &str,
        ctx: &RunContext,
    ) -> Result<Bundle, Outcome> {
        let kid = bundle_kid(&signed.jws).map_err(|r| Outcome::failed(r.class()))?;
        let held = self
            .keys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .has(&kid);
        if !held {
            match self.core.keys().await {
                Ok(k) => *self.keys.lock().unwrap_or_else(|e| e.into_inner()) = k,
                Err(e) => return Err(core_down(ctx, &e)),
            }
        }
        let keys = self.keys.lock().unwrap_or_else(|e| e.into_inner()).clone();
        signed
            .verify(&keys, job)
            .map_err(|r: BundleRefused| Outcome::failed(r.class()))
    }

    /// The previous attempt's query, ended before anything runs again, so
    /// that two attempts never write one cut (point 6.2.3).
    /// Statements side by side name every query under way (`id,id,…`).
    async fn end_previous(&self, run: &Claimed, token: &str) -> Result<(), Outcome> {
        let Some(ids) = run.resume.as_ref().and_then(|r| r.engine_ref.as_deref()) else {
            return Ok(());
        };
        let mut left: Vec<&str> = ids.split(',').filter(|id| !id.is_empty()).collect();
        let start = tokio::time::Instant::now();
        for id in &left {
            let _ = self.trino.kill(token, id).await;
        }
        while start.elapsed() < KILL_WAIT {
            let mut still = Vec::new();
            for id in left {
                if !matches!(self.trino.ended(token, id).await, Ok(true)) {
                    still.push(id);
                }
            }
            if still.is_empty() {
                return Ok(());
            }
            left = still;
            tokio::time::sleep(self.kill_poll).await;
        }
        Err(transient("previous_query_running"))
    }

    /// `token` is the one a cancel of `run` kills its query with.
    pub(crate) fn holds(&self, run: &str, token: &str) {
        self.running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(run.to_string())
            .and_modify(|e| e.0 = token.to_string());
    }

    async fn job(&self, run: &Claimed, ctx: &RunContext, cancel: &Notify) -> Outcome {
        let Some(request) = Self::request(run) else {
            return Outcome::failed("invalid_parameters");
        };
        let Some(user) = TrinoUser::of_kind(&run.kind) else {
            return Outcome::failed("kind_not_on_trino");
        };
        // The core's job is the operator's run (core decision 0090, step
        // 18), the first of its line for a repetition (ruling 25): a retry
        // asks for the same pinned bundle, and a job the core keeps by its
        // id (a rule's test, a page of records) is found again.
        let job = run.first_run.clone().unwrap_or_else(|| run.run.clone());
        let mut clock = Instant::now();
        let mut lap = |stage: &'static str| {
            ctx.timed(stage, clock.elapsed());
            clock = Instant::now();
        };
        let signed = match self.core.bundle(&job, &request).await {
            Ok(b) => b,
            Err(e) => return bundle_failed(ctx, &e),
        };
        let bundle = match self.verified(&signed, &job, ctx).await {
            Ok(b) if b.kind == run.kind => b,
            Ok(_) => return Outcome::failed("bundle_invalid"),
            Err(o) => return o,
        };
        lap("bundle");
        let mut tokens = Tokens::new(&job, &run.run, user);
        let token = match self.token_for(&mut tokens, RunAs::Job).await {
            Ok(t) => t,
            Err(e) => return core_down(ctx, &e),
        };
        lap("token");
        if run.resume.as_ref().is_some_and(|r| r.engine_ref.is_some()) {
            if let Err(o) = self.end_previous(run, &token).await {
                return o;
            }
            lap("previous_query");
        }
        let texts = match self.texts(&job, &bundle, ctx).await {
            Ok(t) => t,
            Err(o) => return o,
        };
        // A domains job starts over: its outcome is held in memory only,
        // and each of its statements can run twice (core decision 0097).
        let checks_domains = bundle
            .statements
            .iter()
            .any(|s| matches!(s.expects, Expects::Domains { .. }));
        let (from, known) = if checks_domains {
            (0, Known::default())
        } else {
            Known::parse(run.resume.as_ref().and_then(|r| r.last_detail.as_deref()))
        };
        // Within statements side by side, some after `from` may have run.
        let resumed = Plan::of(&bundle).map_or(from, |p| p.resume(&bundle, from));
        let known = if resumed == 0 {
            Known::default()
        } else {
            known
        };
        if resumed != from {
            ctx.log(
                LogStream::System,
                &format!("statements side by side: resumed at statement {resumed}, not {from}"),
            );
        }
        let from = resumed;
        let mut trail = Trail::default();
        let held = Arc::default();
        let tables = Arc::clone(&self.tables);
        let locks = Locks::new(&bundle, ctx, (self.lock_wait, tables), Arc::clone(&held));
        let outcome = tokio::select! {
            o = self.statements(&bundle, (from, known, texts), &mut tokens, &locks, &mut trail) => o,
            () = cancel.notified() => {
                give_back(ctx, &held).await;
                return Outcome::cancelled();
            }
        };
        give_back(ctx, &held).await;
        drop(locks);
        trail.in_order(&bundle);
        let Some(report) = trail.report(&signed.digest, &outcome) else {
            return outcome;
        };
        let clock = Instant::now();
        let outcome = self.deliver(&job, &report, outcome, ctx).await;
        ctx.timed("report", clock.elapsed());
        outcome
    }
}

#[async_trait]
impl<C: Core, T: Trino> Engine for TrinoEngine<C, T> {
    fn descriptor(&self) -> Descriptor {
        let parameters = json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "dataset": {"type": "string", "pattern": "^[a-z0-9_]{1,63}$"},
                "cut": {"type": "string", "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"},
                "source": {"type": "string", "pattern": "^[a-z0-9_]{1,63}$"}
            }
        });
        Descriptor {
            engine: EngineName::new("trino").unwrap_or_else(|_| unreachable!()),
            line: Line::new(Line::SINGLE).unwrap_or_else(|_| unreachable!()),
            engine_version: self.version.clone(),
            port: PORT,
            kinds: KINDS
                .iter()
                .map(|k| RunKind {
                    name: (*k).to_string(),
                    parameters: parameters.clone(),
                })
                .collect(),
            concurrency: self.concurrency,
        }
    }

    async fn validate(&self, run: &Claimed) -> Result<(), Refused> {
        match Self::request(run) {
            Some(_) if KINDS.contains(&run.kind.as_str()) => Ok(()),
            _ => Err(Refused {
                class: "invalid_parameters".into(),
            }),
        }
    }

    async fn run(&self, run: Claimed, ctx: RunContext) -> Outcome {
        let cancel = Arc::new(Notify::new());
        self.running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(run.run.clone(), (String::new(), Arc::clone(&cancel)));
        let outcome = self.job(&run, &ctx, &cancel).await;
        self.running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&run.run);
        outcome
    }

    async fn cancel(&self, run: &RunRef) -> Result<(), EngineError> {
        let entry = self
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&run.run)
            .cloned();
        let Some((token, cancel)) = entry else {
            return Ok(());
        };
        cancel.notify_one();
        let (Some(ids), false) = (&run.engine_ref, token.is_empty()) else {
            return Ok(());
        };
        // Side by side, the reference names each query under way.
        for id in ids.split(',').filter(|id| !id.is_empty()) {
            self.trino
                .kill(&token, id)
                .await
                .map_err(|f| EngineError(format!("kill: {}", f.kind)))?;
        }
        Ok(())
    }
}

/// The parameters of a run of a dataset's cut.
#[must_use]
pub fn parameters(dataset: &str, cut: &str) -> Value {
    json!({"dataset": dataset, "cut": cut})
}
