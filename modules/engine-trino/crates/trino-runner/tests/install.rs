//! Gold's install (core decision 0090, ruling of 2026-12-01 on gap B): an
//! `install` run's statements go as `qd-admin`, and its one `key`
//! placeholder is filled with the findings key from the run's secrets,
//! written as one `X'<hex>'` literal into its write; the key never reaches
//! a log, the progress detail or the report. A key placeholder in another
//! kind, or outside a write, runs nothing. Synthetic values only.

mod common;

use std::time::Duration;

use common::{bundle, write, FakeCore, FakeTrino, Script};
use engine_runner::contract::FakeOrchestrator;
use engine_runner::{NoGuard, Runner};
use orchestration_model::RunState;
use serde_json::{json, Value};
use trino_runner::{Credential, TrinoEngine};

type Tested = Runner<TrinoEngine<FakeCore, FakeTrino>, FakeOrchestrator, NoGuard>;

const KEY: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
const INSERT: &str =
    "INSERT INTO k (\"key\") SELECT {{findings_key}} WHERE NOT EXISTS (SELECT 1 FROM k)";

fn filled() -> String {
    INSERT.replace("{{findings_key}}", &format!("X'{KEY}'"))
}

fn install(kind: &str, statements: Value) -> Value {
    let mut b = bundle(statements);
    b["kind"] = json!(kind);
    b["dataset"] = Value::Null;
    b["cut"] = Value::Null;
    b["placeholders"] = json!([{"name": "findings_key", "type": "key"}]);
    b
}

fn setup(core: FakeCore) -> (Tested, FakeOrchestrator, FakeTrino) {
    let trino = FakeTrino::default();
    trino.on(&filled(), vec![Script::Count(1)]);
    let engine =
        TrinoEngine::new(core, trino.clone(), "484", 1).polling_every(Duration::from_millis(5));
    let fake = FakeOrchestrator::default();
    let runner =
        Runner::new(engine, fake.clone(), NoGuard, "r").renewing_every(Duration::from_millis(50));
    (runner, fake, trino)
}

fn secret(value: &str) -> Vec<Credential> {
    vec![Credential {
        name: "findings_key".into(),
        current: value.into(),
        previous: None,
    }]
}

async fn run_one(runner: &Tested) {
    runner.register().await.unwrap();
    let task = runner.claim_once().await.unwrap().expect("claimed");
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn the_key_is_written_once_as_qd_admin_and_shown_nowhere() {
    let payload = install("install", json!([write("findings_key", INSERT)]));
    let core = FakeCore::new(payload, secret(KEY));
    let (runner, fake, trino) = setup(core.clone());
    let run = fake.queue_run("install", json!({}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.state, RunState::Succeeded, "{r:?}");
    let seen = trino.seen.lock().unwrap();
    assert_eq!(seen.runs.len(), 1);
    assert_eq!(
        (seen.runs[0].0.as_str(), seen.runs[0].1.as_str()),
        (filled().as_str(), "admin-token")
    );
    assert!(seen.runs[0].2.is_empty(), "no extra credentials");
    let report = serde_json::to_string(&core.reports.lock().unwrap()[0].1).unwrap();
    for shown in [report, format!("{r:?}")] {
        assert!(!shown.contains(KEY), "no key in {shown}");
    }
    assert!(r.logs.iter().all(|l| !l.line.contains(KEY)), "none logged");
}

#[tokio::test]
async fn a_bad_key_or_a_key_placeholder_elsewhere_runs_nothing() {
    for (what, kind, key, class) in [
        (
            "upper case",
            "install",
            KEY.to_uppercase(),
            "findings_key_invalid",
        ),
        (
            "short",
            "install",
            "00ff".to_string(),
            "findings_key_invalid",
        ),
        (
            "another kind",
            "maintain",
            KEY.to_string(),
            "bundle_invalid",
        ),
    ] {
        let payload = install(kind, json!([write("findings_key", INSERT)]));
        let (runner, fake, trino) = setup(FakeCore::new(payload, secret(&key)));
        let run = fake.queue_run(kind, json!({}));
        run_one(&runner).await;
        let r = fake.run(&run).unwrap();
        assert_eq!(r.error_class.as_deref(), Some(class), "{what}");
        assert!(trino.seen.lock().unwrap().runs.is_empty(), "{what}");
    }
    let read = json!([{"id": "findings_key", "sql": INSERT,
        "expects": {"kind": "rows", "columns": [["n", "bigint"]], "max_rows": 1}}]);
    let (runner, fake, trino) = setup(FakeCore::new(install("install", read), secret(KEY)));
    let run = fake.queue_run("install", json!({}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.error_class.as_deref(), Some("bundle_invalid"), "a read");
    assert!(trino.seen.lock().unwrap().runs.is_empty());
}
