//! Statements side by side (`needs`): those that need only some earlier
//! ones run at once, up to the runner's rule statement slots; each starts
//! after what it needs and the barrier before it; two of one table's lock
//! never meet; a failure lets the others end and the report keeps the
//! bundle's order; a repeated attempt within them starts again where it is
//! safe; a `needs` that names no earlier statement, or a count or value
//! that may not have ended, refuses the bundle.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::{bundle, key, keys, sign, write, FakeCore, FakeTrino, Script};
use engine_port::Resume;
use engine_runner::contract::FakeOrchestrator;
use engine_runner::{NoGuard, Runner};
use orchestration_model::RunState;
use serde_json::{json, Value};
use trino_runner::{
    parameters, Answer, BundleRefused, StatementState, Trino, TrinoEngine, TrinoFailure,
};

const RESULTS: &str = "lake.quality_gold.rule_results";

fn beside(id: &str, sql: &str, needs: &[&str]) -> Value {
    let mut st = write(id, sql);
    st["needs"] = json!(needs);
    st
}

/// When each statement ran, and how many ran at once at most.
#[derive(Default)]
struct Clock {
    spans: Vec<(String, Instant, Instant)>,
    now: usize,
    most: usize,
}

/// A Trino whose every statement takes a while, timed.
#[derive(Clone)]
struct Slow {
    trino: FakeTrino,
    clock: Arc<Mutex<Clock>>,
}

#[async_trait]
impl Trino for Slow {
    async fn run(
        &self,
        token: &str,
        sql: &str,
        extra: &[(String, String)],
        started: &(dyn for<'q> Fn(&'q str) + Send + Sync),
    ) -> Result<Answer, TrinoFailure> {
        let start = Instant::now();
        {
            let mut c = self.clock.lock().unwrap();
            c.now += 1;
            c.most = c.most.max(c.now);
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        let answer = self.trino.run(token, sql, extra, started).await;
        let mut c = self.clock.lock().unwrap();
        c.now -= 1;
        c.spans.push((sql.to_string(), start, Instant::now()));
        answer
    }
    async fn kill(&self, token: &str, id: &str) -> Result<(), TrinoFailure> {
        self.trino.kill(token, id).await
    }
    async fn ended(&self, token: &str, id: &str) -> Result<bool, TrinoFailure> {
        self.trino.ended(token, id).await
    }
}

type Tested = Runner<TrinoEngine<FakeCore, Slow>, FakeOrchestrator, NoGuard>;

fn setup(payload: Value, slots: u32) -> (Tested, FakeOrchestrator, Slow, FakeCore) {
    let slow = Slow {
        trino: FakeTrino::default(),
        clock: Arc::default(),
    };
    let core = FakeCore::new(payload, vec![]);
    let engine = TrinoEngine::new(core.clone(), slow.clone(), "484", 2)
        .with_statements(slots)
        .polling_every(Duration::from_millis(10));
    let fake = FakeOrchestrator::default();
    let runner =
        Runner::new(engine, fake.clone(), NoGuard, "r").renewing_every(Duration::from_millis(50));
    (runner, fake, slow, core)
}

async fn drive(runner: &Tested) {
    runner.register().await.unwrap();
    let task = runner.claim_once().await.unwrap().expect("claimed");
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
}

fn span(s: &Slow, sql: &str) -> (Instant, Instant) {
    let c = s.clock.lock().unwrap();
    let (_, a, b) = c.spans.iter().find(|x| x.0 == sql).expect(sql);
    (*a, *b)
}

fn four_then_one() -> Value {
    bundle(json!([
        beside("a", "INSERT a", &[]),
        beside("b", "INSERT b", &[]),
        beside("c", "INSERT c", &[]),
        beside("d", "INSERT d", &[]),
        write("e", "INSERT e"),
    ]))
}

fn script(s: &Slow, sqls: &[&str]) {
    for sql in sqls {
        s.trino.on(sql, vec![Script::Count(1)]);
    }
}

#[tokio::test]
async fn independent_statements_run_at_once_up_to_the_slots_then_the_barrier() {
    for (slots, most) in [(2, 2), (4, 4), (1, 1)] {
        let (runner, fake, slow, core) = setup(four_then_one(), slots);
        script(
            &slow,
            &["INSERT a", "INSERT b", "INSERT c", "INSERT d", "INSERT e"],
        );
        let run = fake.queue_run("evaluate", parameters("loans", "2026-10-31"));
        drive(&runner).await;
        assert_eq!(fake.run(&run).unwrap().state, RunState::Succeeded);
        assert_eq!(slow.clock.lock().unwrap().most, most, "{slots} slots");
        let e = span(&slow, "INSERT e").0;
        for x in ["INSERT a", "INSERT b", "INSERT c", "INSERT d"] {
            assert!(span(&slow, x).1 <= e, "{x} ended before the barrier");
        }
        let reports = core.reports.lock().unwrap();
        let ids: Vec<&str> = reports[0]
            .1
            .statements
            .iter()
            .map(|s| s.id.as_str())
            .collect();
        assert_eq!(ids, ["a", "b", "c", "d", "e"], "the bundle's order");
    }
}

#[tokio::test]
async fn a_statement_starts_after_what_it_needs() {
    let p = bundle(json!([
        beside("a", "INSERT a", &[]),
        beside("b", "INSERT b", &["a"]),
        beside("c", "INSERT c", &[]),
    ]));
    let (runner, fake, slow, _) = setup(p, 4);
    script(&slow, &["INSERT a", "INSERT b", "INSERT c"]);
    let run = fake.queue_run("evaluate", parameters("loans", "2026-10-31"));
    drive(&runner).await;
    assert_eq!(fake.run(&run).unwrap().state, RunState::Succeeded);
    assert!(span(&slow, "INSERT a").1 <= span(&slow, "INSERT b").0);
    // c ran beside a.
    assert!(span(&slow, "INSERT c").0 < span(&slow, "INSERT a").1);
}

#[tokio::test]
async fn two_writes_of_one_tables_lock_never_meet() {
    let locked = |id: &str, sql: &str| {
        let mut st = beside(id, sql, &[]);
        st["lock"] = json!(RESULTS);
        st
    };
    let p = bundle(json!([
        locked("a", "INSERT results a"),
        locked("b", "INSERT results b"),
        beside("c", "INSERT c", &[]),
    ]));
    let (runner, fake, slow, _) = setup(p, 4);
    script(&slow, &["INSERT results a", "INSERT results b", "INSERT c"]);
    let run = fake.queue_run("evaluate", parameters("loans", "2026-10-31"));
    drive(&runner).await;
    assert_eq!(fake.run(&run).unwrap().state, RunState::Succeeded);
    let (a, b) = (
        span(&slow, "INSERT results a"),
        span(&slow, "INSERT results b"),
    );
    assert!(a.1 <= b.0 || b.1 <= a.0, "one after the other");
    assert_eq!(slow.clock.lock().unwrap().most, 2, "c beside one of them");
    assert_eq!(fake.lock_holder(RESULTS), None);
}

#[tokio::test]
async fn a_failure_lets_the_others_end_and_starts_nothing_more() {
    let p = bundle(json!([
        beside("a", "INSERT a", &[]),
        beside("b", "INSERT b", &[]),
        beside("c", "INSERT c", &["a"]),
        write("d", "INSERT d"),
    ]));
    let (runner, fake, slow, core) = setup(p, 4);
    script(&slow, &["INSERT b", "INSERT c", "INSERT d"]);
    slow.trino
        .on("INSERT a", vec![Script::Fail("TABLE_NOT_FOUND")]);
    let run = fake.queue_run("evaluate", parameters("loans", "2026-10-31"));
    drive(&runner).await;
    assert_eq!(fake.run(&run).unwrap().state, RunState::Failed);
    let ran: Vec<String> = slow
        .clock
        .lock()
        .unwrap()
        .spans
        .iter()
        .map(|s| s.0.clone())
        .collect();
    assert!(ran.contains(&"INSERT b".to_string()), "b ended: {ran:?}");
    assert!(!ran.contains(&"INSERT c".to_string()) && !ran.contains(&"INSERT d".to_string()));
    let reports = core.reports.lock().unwrap();
    let lines: Vec<(&str, StatementState)> = reports[0]
        .1
        .statements
        .iter()
        .map(|s| (s.id.as_str(), s.state))
        .collect();
    assert_eq!(
        lines,
        [("a", StatementState::Failed), ("b", StatementState::Done)]
    );
}

/// Seen on the dev VMs (2026-12-14): a statement that failed kept its
/// table's lock, a statement beside it waited for that lock for ever and
/// the run never ended. The failed statement gives its lock back; one that
/// got a lock after the failure starts nothing.
#[tokio::test]
async fn a_failure_gives_its_lock_back_and_the_run_ends() {
    let locked = |id: &str, sql: &str| {
        let mut st = beside(id, sql, &[]);
        st["lock"] = json!(RESULTS);
        st
    };
    let p = bundle(json!([
        locked("a", "INSERT results a"),
        locked("b", "INSERT results b"),
        beside("c", "INSERT c", &[]),
    ]));
    let (runner, fake, slow, _) = setup(p, 4);
    script(&slow, &["INSERT results b", "INSERT c"]);
    slow.trino
        .on("INSERT results a", vec![Script::Fail("TABLE_NOT_FOUND")]);
    let run = fake.queue_run("evaluate", parameters("loans", "2026-10-31"));
    drive(&runner).await;
    assert_eq!(fake.run(&run).unwrap().state, RunState::Failed);
    let ran: Vec<String> = slow
        .clock
        .lock()
        .unwrap()
        .spans
        .iter()
        .map(|s| s.0.clone())
        .collect();
    assert!(
        !ran.contains(&"INSERT results b".to_string()),
        "b waited for a's lock and started nothing after the failure: {ran:?}"
    );
    assert_eq!(fake.lock_holder(RESULTS), None);
}

fn resumed(p: Value, done: usize) -> (Tested, FakeOrchestrator, Slow, String) {
    let (runner, fake, slow, _) = setup(p, 4);
    let resume = Resume {
        previous_run: "run-0".into(),
        engine_ref: Some("q_7,q_8".into()),
        last_detail: Some(format!("done:{done}")),
    };
    let run = fake.queue_attempt(
        "evaluate",
        parameters("loans", "2026-10-31"),
        2,
        Some(resume),
    );
    (runner, fake, slow, run)
}

#[tokio::test]
async fn a_repeated_attempt_within_inserts_side_by_side_starts_over() {
    let (runner, fake, slow, run) = resumed(four_then_one(), 2);
    script(
        &slow,
        &["INSERT a", "INSERT b", "INSERT c", "INSERT d", "INSERT e"],
    );
    drive(&runner).await;
    assert_eq!(fake.run(&run).unwrap().state, RunState::Succeeded);
    assert_eq!(
        slow.clock.lock().unwrap().spans.len(),
        5,
        "every statement again"
    );
    let kills = slow.trino.seen.lock().unwrap().kills.clone();
    assert_eq!(kills, ["q_7", "q_8"], "each query under way stopped");
    let said = |l: &engine_port::LogLine| l.line.contains("resumed at statement 0, not 2");
    assert!(fake.run(&run).unwrap().logs.iter().any(said));
}

#[tokio::test]
async fn a_repeated_attempt_within_reads_and_deletes_starts_at_their_first() {
    let count = |id: &str, sql: &str, needs: &[&str]| {
        json!({"id": id, "sql": sql, "needs": needs,
            "expects": {"kind": "rows", "columns": [["n", "bigint"]], "max_rows": 1}})
    };
    let delete = |id: &str, sql: &str, after: &str| {
        json!({"id": id, "sql": sql, "needs": [after], "only_if_rows": {"after": after},
            "expects": {"kind": "count", "update_types": ["DELETE"]}})
    };
    let p = bundle(json!([
        write("flip", "INSERT flip"),
        count("a_rows", "SELECT a", &[]),
        delete("a", "DELETE a", "a_rows"),
        count("b_rows", "SELECT b", &[]),
        delete("b", "DELETE b", "b_rows"),
    ]));
    let (runner, fake, slow, run) = resumed(p, 3);
    slow.trino.on(
        "SELECT a",
        vec![Script::Read(vec![("n", "bigint")], json!([1]))],
    );
    slow.trino.on(
        "SELECT b",
        vec![Script::Read(vec![("n", "bigint")], json!([0]))],
    );
    slow.trino.on("DELETE a", vec![Script::Deleted(1)]);
    drive(&runner).await;
    assert_eq!(fake.run(&run).unwrap().state, RunState::Succeeded);
    let mut ran: Vec<String> = slow
        .clock
        .lock()
        .unwrap()
        .spans
        .iter()
        .map(|s| s.0.clone())
        .collect();
    ran.sort();
    assert_eq!(
        ran,
        ["DELETE a", "SELECT a", "SELECT b"],
        "from a_rows, not the flip"
    );
}

#[test]
fn a_needs_or_a_source_that_may_not_have_ended_refuses_the_bundle() {
    let k = key();
    let ks = keys(&k, "k1");
    let count = |needs: Value| {
        json!({"id": "rows", "sql": "SELECT n", "needs": needs,
            "expects": {"kind": "rows", "columns": [["n", "bigint"]], "max_rows": 1}})
    };
    let delete = |needs: Value| {
        json!({"id": "gone", "sql": "DELETE x", "needs": needs, "only_if_rows": {"after": "rows"},
            "expects": {"kind": "count", "update_types": ["DELETE"]}})
    };
    let verdict = |statements: Value| sign(&bundle(statements), &k).verify(&ks, common::JOB);
    assert!(verdict(json!([count(json!([])), delete(json!(["rows"]))])).is_ok());
    assert!(verdict(json!([count(json!([])), delete(Value::Null)])).is_ok());
    for bad in [
        // The count it waits on may still be running.
        json!([count(json!([])), delete(json!([]))]),
        // A later or unknown statement.
        json!([count(json!(["gone"])), delete(json!(["rows"]))]),
        json!([count(json!(["nope"])), delete(json!(["rows"]))]),
    ] {
        assert_eq!(verdict(bad.clone()), Err(BundleRefused::Content), "{bad}");
    }
}
