//! A run that does not succeed ends its log with a runner's line saying how
//! it ended, so that its log is never empty, even when the engine logged
//! nothing (a refused run, an engine that failed before its first line).

use engine_port::{LogLine, LogStream};
use engine_runner::contract::{FakeEngine, FakeOrchestrator};
use engine_runner::{NoGuard, Runner};
use serde_json::{json, Value};

async fn logs_of(parameters: Value) -> Vec<LogLine> {
    let fake = FakeOrchestrator::default();
    let runner = Runner::new(FakeEngine::default(), fake.clone(), NoGuard, "r-1");
    runner.register().await.unwrap();
    let run = fake.queue_run("job", parameters);
    runner
        .claim_once()
        .await
        .unwrap()
        .expect("a run")
        .await
        .unwrap();
    fake.run(&run).expect("the run").logs
}

#[tokio::test]
async fn a_failed_run_says_its_class_last() {
    let logs = logs_of(json!({"behave": "fail"})).await;
    let last = logs.last().expect("lines");
    assert_eq!(last.stream, LogStream::System);
    assert_eq!(last.line, "run ended: failed, error fake_failure");
    assert_eq!(logs.len(), 2, "the engine's line, then the runner's");
}

#[tokio::test]
async fn a_refused_run_has_a_log_too() {
    let logs = logs_of(json!({"behave": "nonsense"})).await;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].stream, LogStream::System);
    assert_eq!(logs[0].line, "run ended: failed, error invalid_parameters");
    assert_eq!(logs[0].seq, 1);
}

#[tokio::test]
async fn a_succeeded_run_adds_nothing() {
    let logs = logs_of(json!({"behave": "succeed"})).await;
    assert!(logs.iter().all(|l| l.stream != LogStream::System));
}
