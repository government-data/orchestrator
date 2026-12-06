//! A job's Trino tokens asked again (core decision 0062, point 5): a
//! statement starts with a token that has at least five minutes left; with
//! less, the runner asks the core for a new one, for the job's user and the
//! report user alike. A token with time left serves every statement.

mod common;

use std::time::Duration;

use common::{bundle, write, FakeCore, FakeTrino, Script};
use engine_runner::contract::{FakeOrchestrator, FakeRun};
use engine_runner::{NoGuard, Runner};
use serde_json::json;
use trino_runner::{TrinoEngine, TrinoUser};

type Tested = Runner<TrinoEngine<FakeCore, FakeTrino>, FakeOrchestrator, NoGuard>;

/// Three statements, the last one run as the report user.
fn three() -> FakeCore {
    let mut report = write("c", "INSERT c");
    report["run_as"] = json!("report");
    FakeCore::new(
        bundle(json!([
            write("a", "INSERT a"),
            write("b", "INSERT b"),
            report
        ])),
        vec![],
    )
}

async fn run_with(core: FakeCore) -> (FakeRun, FakeTrino) {
    let trino = FakeTrino::default();
    for sql in ["INSERT a", "INSERT b", "INSERT c"] {
        trino.on(sql, vec![Script::Count(1)]);
    }
    let engine =
        TrinoEngine::new(core, trino.clone(), "484", 1).polling_every(Duration::from_millis(5));
    let fake = FakeOrchestrator::default();
    let runner: Tested =
        Runner::new(engine, fake.clone(), NoGuard, "r").renewing_every(Duration::from_millis(50));
    let run = fake.queue_run("evaluate", json!({"dataset": "loans", "cut": "2026-11-30"}));
    runner.register().await.unwrap();
    let task = runner.claim_once().await.unwrap().expect("claimed");
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
    (fake.run(&run).unwrap(), trino)
}

#[tokio::test]
async fn a_token_with_time_left_serves_every_statement() {
    let core = three();
    let (r, trino) = run_with(core.clone()).await;
    assert_eq!(r.error_class, None);
    assert_eq!(
        *core.token_asks.lock().unwrap(),
        [TrinoUser::Rules, TrinoUser::Report]
    );
    let tokens: Vec<_> = trino
        .seen
        .lock()
        .unwrap()
        .runs
        .iter()
        .map(|r| r.1.clone())
        .collect();
    assert_eq!(tokens, ["job-token", "job-token", "report-token"]);
}

#[tokio::test]
async fn a_token_with_less_than_five_minutes_left_is_asked_again() {
    let core = three();
    // Given with 4:59 left: under the margin at every statement.
    *core.token_life.lock().unwrap() = Duration::from_secs(299);
    let (r, trino) = run_with(core.clone()).await;
    assert_eq!(r.error_class, None);
    // The job's at its start and before each of its two statements, the
    // report user's before its one.
    assert_eq!(
        *core.token_asks.lock().unwrap(),
        [
            TrinoUser::Rules,
            TrinoUser::Rules,
            TrinoUser::Rules,
            TrinoUser::Report
        ]
    );
    assert_eq!(trino.seen.lock().unwrap().runs.len(), 3);
}

#[tokio::test]
async fn a_token_with_five_minutes_left_is_kept() {
    let core = three();
    // Five minutes and a few seconds: still at least five at each start.
    *core.token_life.lock().unwrap() = Duration::from_secs(310);
    let (r, _) = run_with(core.clone()).await;
    assert_eq!(r.error_class, None);
    assert_eq!(core.token_asks.lock().unwrap().len(), 2);
}
