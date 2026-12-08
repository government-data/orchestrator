//! A run's statements in order (core decision 0090, points 6.2 and 7.3;
//! amendment A1's skipped deletes and placeholders).

use std::collections::BTreeMap;
use std::time::Instant;

use engine_port::LogStream;
use engine_runner::{Outcome, RunContext};
use serde_json::Value;

use crate::bundle::{Bundle, Expects, PlaceholderType, Statement};
use crate::check::{class, fits, Answer};
use crate::document::Texts;
use crate::engine::{core_down, transient, TrinoEngine};
use crate::locks::Locks;
use crate::mismatch::names;
use crate::ports::{Core, Trino, TrinoFailure};
use crate::report::{StatementState, Trail};
use crate::steps::{checked, column, fill, Known};
use crate::tokens::Tokens;

impl<C: Core, T: Trino> TrinoEngine<C, T> {
    pub(crate) async fn statements(
        &self,
        bundle: &Bundle,
        (from, mut known, mut texts): (usize, Known, Texts),
        tokens: &mut Tokens<'_>,
        locks: &mut Locks<'_>,
        trail: &mut Trail,
    ) -> Outcome {
        let ctx = locks.ctx;
        let total = bundle.statements.len();
        let (mut written, mut skipped) = (0u64, 0u64);
        let mut tally = None;
        // Done by an earlier attempt: their rows are not read again.
        for st in bundle.statements.iter().take(from) {
            trail.push(&st.id, StatementState::Done);
        }
        for (i, st) in bundle.statements.iter().enumerate().skip(from) {
            if let Err(o) = locks.before(i).await {
                return failed(trail, st, o);
            }
            match skips(st, &known).map(|s| s || empty_domains(bundle, st, &texts)) {
                Ok(false) => {}
                Ok(true) => {
                    ctx.log(LogStream::System, &format!("statement {} skipped", st.id));
                    trail.push(&st.id, StatementState::Skipped);
                    skipped += 1;
                    ctx.progress(Some(fraction(i + 1, total)), Some(&known.detail(i + 1)));
                    locks.after(i).await;
                    continue;
                }
                Err(o) => return failed(trail, st, o),
            }
            // After the locks: waiting for one uses a token's time.
            let token = match self.token_for(tokens, st.run_as).await {
                Ok(t) => t,
                Err(e) => return core_down(ctx, &e),
            };
            let job = tokens.job();
            let clock = Instant::now();
            let answer = match self.step(job, st, (&known, &texts), &token, ctx).await {
                Ok(a) => a,
                Err((o, message)) => {
                    trail.message = message;
                    return failed(trail, st, o);
                }
            };
            ctx.timed(stage(&st.expects), clock.elapsed());
            let Some(n) = fits(&answer, &st.expects) else {
                ctx.log(
                    LogStream::System,
                    &format!("statement {} answered another shape", st.id),
                );
                return failed(trail, st, Outcome::failed("unexpected_answer"));
            };
            written += n;
            if let Err(o) = learn(bundle, st, &answer, &mut known) {
                return failed(trail, st, o);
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
            if let Err(o) = self.values(job, st, &answer, ctx).await {
                return failed(trail, st, o);
            }
            trail.done(&st.id, &st.expects, &answer.rows);
            ctx.progress(Some(fraction(i + 1, total)), Some(&known.detail(i + 1)));
            locks.after(i).await;
            // Sends "statement i done" with the renewal now, not in 30 s.
            if let Some(id) = &answer.query_id {
                ctx.engine_ref(id);
            }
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

    /// One statement filled and run, its failure classed, with Trino's
    /// message when it gave one.
    #[allow(clippy::result_large_err)] // once per failed job, moved straight on
    async fn step(
        &self,
        job: &str,
        st: &Statement,
        (known, texts): (&Known, &Texts),
        token: &str,
        ctx: &RunContext,
    ) -> Result<Answer, (Outcome, Option<String>)> {
        let Some(sql) = fill(&st.sql, known, texts) else {
            return Err((Outcome::failed("step_value_missing"), None));
        };
        ctx.log(LogStream::System, &format!("statement {} started", st.id));
        // The query's id in the run's log too: what Trino's own lines name.
        let started = |id: &str| {
            ctx.log(
                LogStream::System,
                &format!("statement {} is Trino query {id}", st.id),
            );
            ctx.engine_ref(id);
        };
        self.run_one(job, st, &sql, token, &started)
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
                for (column, read, table) in f.mismatch.iter().flat_map(|m| m.columns(&sql)) {
                    ctx.log(
                        LogStream::System,
                        &format!(
                            "statement {}: column {column} is read as {read}, its table has {table}",
                            st.id
                        ),
                    );
                }
                if let Some(column) = f.missing.as_deref().filter(|c| names(&sql, c)) {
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
fn fraction(done: usize, total: usize) -> f64 {
    done as f64 / total as f64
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
