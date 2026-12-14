//! The reaper, retries and cancels.

mod common;

use chrono::{Duration, Utc};
use common::{at, descriptor, new_flow};
use engine_port::Finish;
use orchestration_model::{
    retry, EngineName, FinalState, Interruption, OnInterrupt, Trigger, MAX_ATTEMPTS,
};
use orchestrator_postgres::{Cancelled, ClaimFor, NewCoreFlow, NewRun, PgStore};

async fn queue_one(store: &PgStore, name: &str) -> (String, NewRun) {
    let now = at("2026-11-25T10:00:00Z");
    store
        .register(&descriptor("an-engine", "-"), "r1", now)
        .await
        .unwrap();
    let folder = store.create_folder(name).await.unwrap();
    let flow = store.create_flow(&new_flow(&folder.id, "x")).await.unwrap();
    let run = NewRun {
        flow_id: flow.id.clone(),
        engine: flow.engine.clone(),
        kind: flow.kind.clone(),
        cluster: None,
        trigger: Trigger::Manual("person-1".into()),
        fire_at: None,
        parameters: flow.parameters.clone(),
        timeout_secs: flow.timeout_secs,
        lock_name: None,
        slot_pool: None,
        queued_at: now,
    };
    let id = store.enqueue(&run).await.unwrap().unwrap();
    (id, run)
}

async fn claim(store: &PgStore, lease: &str, now: chrono::DateTime<Utc>) -> Option<String> {
    let e = orchestration_model::EngineLine {
        engine: EngineName::new("an-engine").unwrap(),
        line: orchestration_model::Line::new("-").unwrap(),
    };
    let c = ClaimFor {
        engine: &e,
        runner: "r1",
        cluster: "machine-1",
        lease,
        lease_until: now + Duration::minutes(2),
        now,
    };
    store.claim(&c).await.unwrap().map(|c| c.run)
}

#[tokio::test]
async fn an_expired_lease_is_lost_and_repeated_once() {
    let db = common::database().await;
    let store = db.store();
    let (id, _) = queue_one(&store, "f").await;
    let now = at("2026-11-25T10:00:00Z");
    assert_eq!(claim(&store, "l1", now).await.as_deref(), Some(id.as_str()));
    assert!(store
        .reap(now + Duration::minutes(1))
        .await
        .unwrap()
        .is_empty());
    let later = now + Duration::minutes(3);
    assert_eq!(store.reap(later).await.unwrap(), std::slice::from_ref(&id));

    let cut = store.interrupted(later, true).await.unwrap();
    assert_eq!(cut.len(), 1);
    let (run, interrupted) = &cut[0];
    assert_eq!(run, &id);
    assert_eq!(interrupted.interruption, Interruption::RunnerLost);
    assert_eq!(
        interrupted.on_interrupt,
        OnInterrupt::Repeat,
        "the flow's own rule"
    );
    let r = retry(interrupted, later).expect("the flow repeats it");
    let again = store.queue_retry(run, &r, later).await.unwrap().unwrap();
    assert!(
        store.queue_retry(run, &r, later).await.unwrap().is_none(),
        "once"
    );
    assert!(store.interrupted(later, true).await.unwrap().is_empty());

    // Not before its delay; then claimed as attempt 2.
    assert_eq!(claim(&store, "l2", later).await, None);
    let claimed_at = r.not_before + Duration::seconds(1);
    let e = orchestration_model::EngineLine {
        engine: EngineName::new("an-engine").unwrap(),
        line: orchestration_model::Line::new("-").unwrap(),
    };
    let claimed = store
        .claim(&ClaimFor {
            engine: &e,
            runner: "r1",
            cluster: "machine-1",
            lease: "l3",
            lease_until: claimed_at + Duration::minutes(2),
            now: claimed_at,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!((claimed.run.as_str(), claimed.attempt), (again.as_str(), 2));
    assert!(claimed.resume.is_none(), "repeat, not continue");
    assert_eq!(
        claimed.first_run.as_deref(),
        Some(id.as_str()),
        "a repetition names the first run of its line"
    );
    assert!(r.attempt < MAX_ATTEMPTS);
}

/// A run of the core's flow cut because the engine (or the core) did not
/// answer: the flow has no rule of its own, the installation's is `none`,
/// and still it continues, attempt after attempt, its window counted from
/// the line's first cut.
#[tokio::test]
async fn the_core_s_run_cut_by_a_dependency_continues() {
    let db = common::database().await;
    let store = db.store();
    let now = at("2026-11-25T10:00:00Z");
    store
        .register(&descriptor("an-engine", "-"), "r1", now)
        .await
        .unwrap();
    let e = orchestration_model::EngineLine {
        engine: EngineName::new("an-engine").unwrap(),
        line: orchestration_model::Line::new("-").unwrap(),
    };
    let (flow, _) = store
        .make_core_flow(&NewCoreFlow {
            engine: e.clone(),
            timeout_secs: 3600,
        })
        .await
        .unwrap();
    assert_eq!(flow.on_interrupt, None, "no rule of its own");
    let run = NewRun {
        flow_id: flow.id.clone(),
        engine: flow.engine.clone(),
        kind: "extract".into(),
        cluster: None,
        trigger: Trigger::Manual("core".into()),
        fire_at: None,
        parameters: flow.parameters.clone(),
        timeout_secs: flow.timeout_secs,
        lock_name: None,
        slot_pool: None,
        queued_at: now,
    };
    let first = store.enqueue(&run).await.unwrap().unwrap();
    let cut_off = |lease: &str| Finish {
        lease: lease.into(),
        state: FinalState::Failed,
        counts: Default::default(),
        error_class: Some("engine_unavailable".into()),
        interruption: Some(Interruption::Dependency),
    };
    assert_eq!(
        claim(&store, "l1", now).await.as_deref(),
        Some(first.as_str())
    );
    let ended = now + Duration::seconds(10);
    store.finish(&first, &cut_off("l1"), ended).await.unwrap();

    let (run_id, cut) = store.interrupted(ended, true).await.unwrap().remove(0);
    assert_eq!(run_id, first);
    assert_eq!(cut.on_interrupt, OnInterrupt::Continue, "the core's flow");
    assert_eq!(cut.first_cut_at, ended);
    let r = retry(&cut, ended).expect("repeated");
    assert!(r.resume);
    let second = store.queue_retry(&first, &r, ended).await.unwrap().unwrap();

    let at2 = r.not_before + Duration::seconds(1);
    assert_eq!(
        claim(&store, "l2", at2).await.as_deref(),
        Some(second.as_str())
    );
    let ended2 = at2 + Duration::seconds(5);
    store.finish(&second, &cut_off("l2"), ended2).await.unwrap();
    let (run_id, cut) = store.interrupted(ended2, true).await.unwrap().remove(0);
    assert_eq!(run_id, second);
    assert_eq!(cut.attempt, 2);
    assert_eq!(cut.first_cut_at, ended, "the line's first cut");
    let r = retry(&cut, ended2).expect("still within its window");
    assert_eq!(r.attempt, 3);

    // A failure of the job itself is not repeated, the core's flow or not.
    let third = store
        .queue_retry(&second, &r, ended2)
        .await
        .unwrap()
        .unwrap();
    let at3 = r.not_before + Duration::seconds(1);
    assert_eq!(
        claim(&store, "l3", at3).await.as_deref(),
        Some(third.as_str())
    );
    let failed = Finish {
        error_class: Some("type_mismatch".into()),
        interruption: None,
        ..cut_off("l3")
    };
    store.finish(&third, &failed, at3).await.unwrap();
    assert!(store.interrupted(at3, true).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_run_that_failed_by_itself_is_not_repeated() {
    let db = common::database().await;
    let store = db.store();
    let (id, _) = queue_one(&store, "g").await;
    let now = at("2026-11-25T10:00:00Z");
    claim(&store, "l1", now).await.unwrap();
    let failed = Finish {
        lease: "l1".into(),
        state: FinalState::Failed,
        counts: Default::default(),
        error_class: Some("syntax".into()),
        interruption: None,
    };
    store.finish(&id, &failed, now).await.unwrap();
    assert!(store.interrupted(now, true).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_cancel_ends_a_queued_run_and_asks_a_running_one() {
    let db = common::database().await;
    let store = db.store();
    let (first, run) = queue_one(&store, "h").await;
    let now = at("2026-11-25T10:00:00Z");
    assert_eq!(store.cancel(&first, now).await.unwrap(), Cancelled::Now);
    assert_eq!(store.cancel(&first, now).await.unwrap(), Cancelled::Nothing);
    let second = store.enqueue(&run).await.unwrap().unwrap();
    claim(&store, "l1", now).await.unwrap();
    assert_eq!(
        store.cancel(&second, now).await.unwrap(),
        Cancelled::Requested
    );
    let renewal = store
        .renew(&second, "l1", None, None, now + Duration::minutes(2))
        .await
        .unwrap();
    assert!(renewal.cancel_requested);
}

#[tokio::test]
async fn a_queued_run_nobody_claims_is_cancelled_after_the_wait() {
    let db = common::database().await;
    let store = db.store();
    let (id, _) = queue_one(&store, "k").await;
    let now = at("2026-11-25T10:00:00Z");
    assert!(store.cancel_stale(now, now).await.unwrap().is_empty());
    let later = now + Duration::hours(2);
    assert_eq!(
        store
            .cancel_stale(now + Duration::hours(1), later)
            .await
            .unwrap(),
        [id]
    );
    let engine = EngineName::new("an-engine").unwrap();
    assert_eq!(store.running(&engine).await.unwrap(), 0);
}
