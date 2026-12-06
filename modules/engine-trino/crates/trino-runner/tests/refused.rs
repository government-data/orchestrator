//! A core that refuses for good (decision 0011, ruling of 2026-12-01): the
//! bundle route's 422 (a job that does not compile) fails the run as
//! `bundle_refused`, another lasting 4xx as `core_refused`, neither cut to
//! be repeated; a core that does not answer, or a 401, 408 or 429, cuts it
//! as `core_unavailable`, interrupted by a `dependency`.

mod common;

use std::time::Duration;

use common::{bundle, write, FakeCore, FakeTrino, Script};
use engine_runner::contract::{FakeOrchestrator, FakeRun};
use engine_runner::{NoGuard, Runner};
use serde_json::json;
use trino_runner::{CoreError, TrinoEngine};

type Tested = Runner<TrinoEngine<FakeCore, FakeTrino>, FakeOrchestrator, NoGuard>;

async fn run_with(core: FakeCore) -> FakeRun {
    let trino = FakeTrino::default();
    trino.on("INSERT a", vec![Script::Count(1)]);
    let engine = TrinoEngine::new(core, trino, "484", 1).polling_every(Duration::from_millis(5));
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
    fake.run(&run).unwrap()
}

fn fresh() -> FakeCore {
    FakeCore::new(bundle(json!([write("a", "INSERT a")])), vec![])
}

fn said(r: &FakeRun) -> Vec<&str> {
    r.logs.iter().map(|l| l.line.as_str()).collect()
}

#[test]
fn only_a_plain_class_reaches_the_log() {
    let e = |class| CoreError::answered("bundle", 422).with_class(Some(class));
    assert_eq!(
        e("rules_invalid").to_string(),
        "bundle: HTTP 422, rules_invalid"
    );
    for odd in ["", "Rules", "a value 'x'", &"x".repeat(65)] {
        assert_eq!(e(odd).to_string(), "bundle: HTTP 422", "{odd:?}");
    }
}

#[tokio::test]
async fn a_bundle_the_core_will_not_build_fails_for_good() {
    let core = fresh();
    *core.bundle_error.lock().unwrap() =
        Some(CoreError::answered("bundle", 422).with_class(Some("rules_invalid")));
    let r = run_with(core).await;
    assert_eq!(r.error_class.as_deref(), Some("bundle_refused"));
    let said = said(&r);
    assert!(
        said.contains(&"bundle refused: bundle: HTTP 422, rules_invalid"),
        "{said:?}"
    );
    assert_eq!(
        said.last(),
        Some(&"run ended: failed, error bundle_refused")
    );
}

#[tokio::test]
async fn another_lasting_refusal_fails_as_core_refused() {
    for status in [400, 403, 404, 409, 422] {
        let core = fresh();
        *core.token_error.lock().unwrap() = Some(CoreError::answered("trino-token", status));
        let r = run_with(core).await;
        assert_eq!(r.error_class.as_deref(), Some("core_refused"), "{status}");
        assert_eq!(
            said(&r).last(),
            Some(&"run ended: failed, error core_refused"),
            "not repeated: {status}"
        );
    }
    let core = fresh();
    *core.bundle_error.lock().unwrap() = Some(CoreError::answered("bundle", 403));
    let r = run_with(core).await;
    assert_eq!(r.error_class.as_deref(), Some("core_refused"));
    let core = fresh();
    *core.bundle_error.lock().unwrap() = Some(CoreError::invalid("not a run id"));
    assert_eq!(
        run_with(core).await.error_class.as_deref(),
        Some("core_refused")
    );
}

#[tokio::test]
async fn a_core_that_does_not_answer_cuts_the_run_by_a_dependency() {
    let errors = [
        CoreError::down("bundle: connection refused"),
        CoreError::down("bundle: shape"),
        CoreError::answered("bundle", 401),
        CoreError::answered("bundle", 408),
        CoreError::answered("bundle", 429),
        CoreError::answered("bundle", 500),
        CoreError::answered("bundle", 503),
    ];
    for e in errors {
        let core = fresh();
        *core.bundle_error.lock().unwrap() = Some(e.clone());
        let r = run_with(core).await;
        assert_eq!(r.error_class.as_deref(), Some("core_unavailable"), "{e}");
        let said = said(&r);
        let why = format!("core did not answer: {e}");
        assert!(said.contains(&why.as_str()), "{said:?}");
        assert_eq!(
            said.last(),
            Some(&"run ended: failed, error core_unavailable, interrupted: dependency")
        );
    }
}
