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

/// A layers bucket's catalog (quality decision 0114, amendment of
/// 2026-12-22): its keys are `secret` placeholders, each filled from the
/// run's secret of its name as a quoted literal, only into a statement with
/// no rows; never logged nor reported.
const CATALOG: &str = "CREATE CATALOG \"lake_datos_a\" USING iceberg WITH \
    (\"s3.aws-access-key\" = {{lake_datos_a_access_key}}, \
    \"s3.aws-secret-key\" = {{lake_datos_a_secret_key}})";
const ACCESS: &str = "qd-engine-datos-a-AKEXAMPLE";
const SECRET: &str = "c2VjcmV0LWV4YW1wbGUtb25seS10ZXN0+/=";

fn catalog_bundle(kind: &str, expects: Value) -> Value {
    let mut b = bundle(json!([{"id": "catalog_datos_a", "sql": CATALOG, "expects": expects}]));
    b["kind"] = json!(kind);
    b["dataset"] = Value::Null;
    b["cut"] = Value::Null;
    b["placeholders"] = json!([
        {"name": "lake_datos_a_access_key", "type": "secret"},
        {"name": "lake_datos_a_secret_key", "type": "secret"}
    ]);
    b
}

fn bucket_secrets(secret: &str) -> Vec<Credential> {
    [
        ("lake_datos_a_access_key", ACCESS),
        ("lake_datos_a_secret_key", secret),
    ]
    .into_iter()
    .map(|(n, v)| Credential {
        name: n.into(),
        current: v.into(),
        previous: None,
    })
    .collect()
}

fn catalog_filled() -> String {
    CATALOG
        .replace("{{lake_datos_a_access_key}}", &format!("'{ACCESS}'"))
        .replace("{{lake_datos_a_secret_key}}", &format!("'{SECRET}'"))
}

#[tokio::test]
async fn a_bucket_s_keys_go_into_its_catalog_and_are_shown_nowhere() {
    let payload = catalog_bundle("install", json!({"kind": "done"}));
    let core = FakeCore::new(payload, bucket_secrets(SECRET));
    let (runner, fake, trino) = setup(core.clone());
    trino.on(&catalog_filled(), vec![Script::Read(vec![], json!([]))]);
    let run = fake.queue_run("install", json!({}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.state, RunState::Succeeded, "{r:?}");
    let seen = trino.seen.lock().unwrap();
    assert_eq!(seen.runs[0].0, catalog_filled());
    assert_eq!(seen.runs[0].1, "admin-token");
    let report = serde_json::to_string(&core.reports.lock().unwrap()[0].1).unwrap();
    for shown in [report, format!("{r:?}")] {
        assert!(
            !shown.contains(SECRET) && !shown.contains(ACCESS),
            "{shown}"
        );
    }
    assert!(r
        .logs
        .iter()
        .all(|l| !l.line.contains(SECRET) && !l.line.contains(ACCESS)));
}

#[tokio::test]
async fn a_bad_secret_or_one_elsewhere_runs_nothing() {
    let done = json!({"kind": "done"});
    let count = json!({"kind": "count", "update_types": ["INSERT"]});
    for (what, kind, expects, secret, class) in [
        ("a quote", "install", &done, "x' OR '1", "secret_invalid"),
        ("empty", "install", &done, "", "secret_invalid"),
        ("into a write", "install", &count, SECRET, "bundle_invalid"),
        ("another kind", "maintain", &done, SECRET, "bundle_invalid"),
    ] {
        let payload = catalog_bundle(kind, expects.clone());
        let (runner, fake, trino) = setup(FakeCore::new(payload, bucket_secrets(secret)));
        let run = fake.queue_run(kind, json!({}));
        run_one(&runner).await;
        let r = fake.run(&run).unwrap();
        assert_eq!(r.error_class.as_deref(), Some(class), "{what}");
        assert!(trino.seen.lock().unwrap().runs.is_empty(), "{what}");
    }
}
