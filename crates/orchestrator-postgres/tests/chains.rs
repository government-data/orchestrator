//! Chains: one chain per origin, each step's run queued once and only
//! after the step before it succeeded, a setup skipped while its
//! fingerprint is done, a failed step failing the chain until a repetition
//! of it succeeds.

mod common;

use chrono::{DateTime, Duration, Utc};
use common::{at, descriptor, new_flow};
use engine_port::Finish;
use orchestration_model::{
    retry, ChainStep, EngineLine, EngineName, FinalState, Line, Setup, Trigger,
};
use orchestrator_postgres::{ChainsMoved, ClaimFor, NewChain, PgStore};
use serde_json::json;

fn step(kind: &str, setup: Option<&str>) -> ChainStep {
    ChainStep {
        kind: kind.into(),
        parameters: json!({"dataset": "sales", "cut": "2026-11-25"}),
        setup: setup.map(|fingerprint| Setup {
            key: "dataset:sales".into(),
            fingerprint: fingerprint.into(),
        }),
        engine: None,
    }
}

async fn flow(store: &PgStore) -> String {
    let now = at("2026-11-25T10:00:00Z");
    store
        .register(&descriptor("an-engine", "-"), "r1", now)
        .await
        .unwrap();
    let folder = store.create_folder("chains").await.unwrap();
    store
        .create_flow(&new_flow(&folder.id, "cut"))
        .await
        .unwrap()
        .id
}

fn chain(flow: &str, origin: &str, fingerprint: &str, now: DateTime<Utc>) -> NewChain {
    NewChain {
        flow_id: flow.into(),
        origin: origin.into(),
        trigger: Trigger::Manual("person-1".into()),
        steps: vec![
            step("prepare", Some(fingerprint)),
            step("extract", None),
            step("evaluate", None),
        ],
        labels: json!({}),
        now,
    }
}

/// Claims the next run and ends it as `state`: its id, kind and parameters.
async fn run_one(
    store: &PgStore,
    now: DateTime<Utc>,
    state: FinalState,
) -> (String, String, serde_json::Value) {
    let e = EngineLine {
        engine: EngineName::new("an-engine").unwrap(),
        line: Line::new("-").unwrap(),
    };
    let lease = format!("l-{}", now.timestamp());
    let claimed = store
        .claim(&ClaimFor {
            engine: &e,
            runner: "r1",
            cluster: "machine-1",
            lease: &lease,
            lease_until: now + Duration::minutes(2),
            now,
        })
        .await
        .unwrap()
        .expect("a run is queued");
    let finish = Finish {
        lease,
        state,
        counts: Default::default(),
        error_class: (state != FinalState::Succeeded).then(|| "an_error".into()),
        interruption: None,
    };
    store.finish(&claimed.run, &finish, now).await.unwrap();
    (claimed.run, claimed.kind, claimed.parameters)
}

#[tokio::test]
async fn a_chain_runs_its_steps_in_order_once() {
    let db = common::database().await;
    let store = db.store();
    let flow = flow(&store).await;
    let now = at("2026-11-25T10:00:00Z");
    let id = store
        .start_chain(&chain(&flow, "fire-1", "f1", now))
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .start_chain(&chain(&flow, "fire-1", "f1", now))
            .await
            .unwrap()
            .is_none(),
        "one chain per origin"
    );
    let mut kinds = Vec::new();
    for i in 0..3 {
        let t = now + Duration::minutes(i);
        let moved = store.move_chains(t).await.unwrap();
        assert_eq!(moved.queued, 1);
        assert_eq!(
            store.move_chains(t).await.unwrap(),
            ChainsMoved::default(),
            "waits"
        );
        let (_, kind, parameters) = run_one(&store, t, FinalState::Succeeded).await;
        assert_eq!(parameters["dataset"], "sales", "the step's over the flow's");
        assert_eq!(parameters["day"], "today");
        kinds.push(kind);
    }
    assert_eq!(kinds, ["prepare", "extract", "evaluate"]);
    let moved = store.move_chains(now + Duration::minutes(5)).await.unwrap();
    assert_eq!(moved.succeeded, 1);
    assert_eq!(
        store.chain_state(&id).await.unwrap(),
        Some(("succeeded".into(), 3))
    );

    // The next fire with the same fingerprint skips its setup; a new
    // fingerprint (the columns changed) runs it again.
    let later = now + Duration::hours(1);
    store
        .start_chain(&chain(&flow, "fire-2", "f1", later))
        .await
        .unwrap();
    store.move_chains(later).await.unwrap();
    assert_eq!(
        run_one(&store, later, FinalState::Succeeded).await.1,
        "extract"
    );
    let next = later + Duration::hours(1);
    store
        .start_chain(&chain(&flow, "fire-3", "f2", next))
        .await
        .unwrap();
    store.move_chains(next).await.unwrap();
    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT r.kind FROM runs r JOIN chains c ON c.id = r.chain_id
          WHERE c.origin = 'fire-3' AND r.state = 'queued'",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(queued, ["prepare"]);
}

#[tokio::test]
async fn a_failed_step_stops_the_chain_until_its_repetition_succeeds() {
    let db = common::database().await;
    let store = db.store();
    let flow = flow(&store).await;
    let now = at("2026-11-25T10:00:00Z");
    let mut c = chain(&flow, "fire-1", "f1", now);
    c.steps.remove(0);
    let id = store.start_chain(&c).await.unwrap().unwrap();
    store.move_chains(now).await.unwrap();
    let (run, kind, _) = run_one(&store, now, FinalState::Failed).await;
    assert_eq!(kind, "extract");
    let t = now + Duration::minutes(1);
    assert_eq!(store.move_chains(t).await.unwrap().failed, 1);
    assert_eq!(
        store.chain_state(&id).await.unwrap(),
        Some(("failed".into(), 0))
    );
    assert_eq!(
        store.move_chains(t).await.unwrap(),
        ChainsMoved::default(),
        "failed once"
    );

    // A repetition of the step (the reaper's, here by hand) keeps the
    // chain's step and, once it succeeds, the chain goes on.
    sqlx::query("UPDATE runs SET interruption = 'runner_lost' WHERE id = $1::uuid")
        .bind(&run)
        .execute(&db.pool)
        .await
        .unwrap();
    let (_, interrupted) = store.interrupted(t, true).await.unwrap().remove(0);
    let r = retry(&interrupted, t).expect("the flow repeats it");
    store.queue_retry(&run, &r, t).await.unwrap().unwrap();
    store.move_chains(t).await.unwrap();
    assert_eq!(
        store.chain_state(&id).await.unwrap(),
        Some(("running".into(), 0))
    );
    let after = r.not_before + Duration::seconds(1);
    run_one(&store, after, FinalState::Succeeded).await;
    assert_eq!(store.move_chains(after).await.unwrap().queued, 1);
    assert_eq!(
        run_one(&store, after, FinalState::Succeeded).await.1,
        "evaluate"
    );
}

#[tokio::test]
async fn a_chain_with_steps_that_do_not_hold_is_refused() {
    let db = common::database().await;
    let store = db.store();
    let flow = flow(&store).await;
    let mut c = chain(&flow, "fire-1", "f1", at("2026-11-25T10:00:00Z"));
    c.steps[1].kind = "Not A Kind".into();
    assert!(store.start_chain(&c).await.is_err());
    c.steps.clear();
    assert!(store.start_chain(&c).await.is_err());
}

#[tokio::test]
async fn a_core_job_s_last_step_runs_as_the_job() {
    let db = common::database().await;
    let store = db.store();
    let flow = flow(&store).await;
    let now = at("2026-11-25T10:00:00Z");
    let job = "6e2acaab-9e9c-4725-98b6-80a9065912eb";
    let mut c = chain(&flow, &format!("core-job:{job}"), "f1", now);
    c.steps.remove(0);
    store.start_chain(&c).await.unwrap().unwrap();
    store.move_chains(now).await.unwrap();
    let (first, kind, _) = run_one(&store, now, FinalState::Succeeded).await;
    assert_eq!(kind, "extract");
    assert_ne!(first, job, "only the job's own step takes its id");
    let t = now + Duration::minutes(1);
    store.move_chains(t).await.unwrap();
    let (last, kind, _) = run_one(&store, t, FinalState::Succeeded).await;
    assert_eq!((last.as_str(), kind.as_str()), (job, "evaluate"));

    // Any other origin, or a job id that is not a UUID, keeps its own ids.
    for origin in ["fire-9", "core-job:not-a-uuid"] {
        let mut c = chain(&flow, origin, "f1", t);
        c.steps.drain(..2);
        store.start_chain(&c).await.unwrap().unwrap();
        store.move_chains(t).await.unwrap();
        let (run, _, _) = run_one(&store, t, FinalState::Succeeded).await;
        assert_ne!(run, job);
        uuid::Uuid::parse_str(&run).unwrap();
    }
}

#[tokio::test]
async fn a_step_of_another_engine_is_queued_for_that_engine_s_runners() {
    let db = common::database().await;
    let store = db.store();
    let flow = flow(&store).await;
    let now = at("2026-11-25T10:00:00Z");
    store
        .register(&descriptor("files", "-"), "c1", now)
        .await
        .unwrap();
    let mut convert = step("convert", None);
    convert.engine = Some("files".into());
    let c = NewChain {
        steps: vec![convert, step("extract", None)],
        ..chain(&flow, "fire-files", "f1", now)
    };
    store.start_chain(&c).await.unwrap().unwrap();
    store.move_chains(now).await.unwrap();
    let queued: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT kind, engine, line FROM runs WHERE state = 'queued' ORDER BY queued_at",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(queued, [("convert".into(), "files".into(), "-".into())]);
    // Whichever machine runs that engine takes it, not the flow's cluster.
    let clusters: Vec<Option<String>> =
        sqlx::query_scalar("SELECT cluster FROM runs WHERE kind = 'convert'")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(clusters, [None]);
    // The flow's own engine's runner gets nothing; the files engine's does.
    let files = EngineLine {
        engine: EngineName::new("files").unwrap(),
        line: Line::new("-").unwrap(),
    };
    let claimed = store
        .claim(&ClaimFor {
            engine: &files,
            runner: "c1",
            cluster: "machine-1",
            lease: "l-files",
            lease_until: now + Duration::minutes(2),
            now,
        })
        .await
        .unwrap()
        .expect("the convert run");
    assert_eq!(claimed.kind, "convert");
    let finish = Finish {
        lease: "l-files".into(),
        state: FinalState::Succeeded,
        counts: Default::default(),
        error_class: None,
        interruption: None,
    };
    store.finish(&claimed.run, &finish, now).await.unwrap();
    let t = now + Duration::minutes(1);
    store.move_chains(t).await.unwrap();
    assert_eq!(run_one(&store, t, FinalState::Succeeded).await.1, "extract");
}

#[test]
fn a_step_s_engine_must_be_well_formed() {
    let mut s = step("convert", None);
    s.engine = Some("Files!".into());
    assert!(orchestration_model::validate_steps(&[s]).is_err());
}

#[tokio::test]
async fn a_forgotten_setup_runs_again_with_the_same_fingerprint() {
    let db = common::database().await;
    let store = db.store();
    let flow = flow(&store).await;
    let now = at("2026-11-25T10:00:00Z");
    store
        .start_chain(&chain(&flow, "fire-1", "f1", now))
        .await
        .unwrap();
    store.move_chains(now).await.unwrap();
    assert_eq!(
        run_one(&store, now, FinalState::Succeeded).await.1,
        "prepare"
    );
    let t = now + Duration::minutes(1);
    store.move_chains(t).await.unwrap();

    // Asked before the setup was done: kept, as made again since.
    let early = store
        .forget_setups(&[("dataset:sales".into(), now - Duration::minutes(1))])
        .await
        .unwrap();
    assert_eq!(early.newer, ["dataset:sales"]);
    assert!(early.forgotten.is_empty());

    // The dataset deleted: forgotten, and a key never done is gone too.
    let asked = t + Duration::minutes(1);
    let done = store
        .forget_setups(&[
            ("dataset:sales".into(), asked),
            ("dataset:never".into(), asked),
        ])
        .await
        .unwrap();
    assert_eq!(done.forgotten, ["dataset:sales", "dataset:never"]);
    assert!(done.newer.is_empty());

    // Made again with the same columns: its tables are prepared again.
    let next = asked + Duration::hours(1);
    store
        .start_chain(&chain(&flow, "fire-2", "f1", next))
        .await
        .unwrap();
    store.move_chains(next).await.unwrap();
    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT r.kind FROM runs r JOIN chains c ON c.id = r.chain_id
          WHERE c.origin = 'fire-2' AND r.state = 'queued'",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(queued, ["prepare"]);
}
