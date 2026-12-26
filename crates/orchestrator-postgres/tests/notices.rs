//! What the notifications read: people's runs at their newest attempt,
//! schedules failing, fires not run, stopped schedules, what was told.

mod common;

use chrono::{DateTime, Duration, Utc};
use common::{at, new_flow};
use orchestration_model::RunState;
use orchestrator_postgres::{NewSchedule, PgStore, ScheduleNote};
use schedule::ScheduleSpec;
use serde_json::json;
use sqlx::PgPool;

async fn run(
    pool: &PgPool,
    flow: &str,
    state: &str,
    trigger: &str,
    schedule: Option<&str>,
    queued: DateTime<Utc>,
    retry_of: Option<&str>,
) -> String {
    let finished =
        (!matches!(state, "queued" | "running")).then_some(queued + Duration::minutes(5));
    sqlx::query_scalar(
        "INSERT INTO runs (flow_id, engine, line, kind, state, trigger, schedule_id, timeout_secs,
                attempt, retry_of, queued_at, started_at, finished_at, error_class)
         VALUES ($1::uuid, 'an-engine', '-', 'load', $2, $3, $4::uuid, 600,
                CASE WHEN $5::uuid IS NULL THEN 1 ELSE 2 END, $5::uuid, $6, $6, $7,
                CASE WHEN $2 = 'failed' THEN 'boom' END)
         RETURNING id::text",
    )
    .bind(flow)
    .bind(state)
    .bind(trigger)
    .bind(schedule)
    .bind(retry_of)
    .bind(queued)
    .bind(finished)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn log(pool: &PgPool, run: &str, seq: i64, stream: &str, line: &str) {
    sqlx::query("INSERT INTO run_logs (run_id, seq, stream, line) VALUES ($1::uuid, $2, $3, $4)")
        .bind(run)
        .bind(seq)
        .bind(stream)
        .bind(line)
        .execute(pool)
        .await
        .unwrap();
}

async fn schedule(store: &PgStore, flow: &str) -> String {
    let s = store
        .create_schedule(&NewSchedule {
            flow_id: flow.into(),
            spec: ScheduleSpec {
                cron: "0 * * * *".into(),
                timezone: "UTC".into(),
                trigger: None,
            },
            parameters: json!({}),
            timeout_secs: None,
            next_fire_at: Some(at("2026-12-25T11:00:00Z")),
            created_by: None,
        })
        .await
        .unwrap();
    s.id
}

#[tokio::test]
async fn people_runs_at_their_newest_attempt_without_the_cores() {
    let db = common::database().await;
    let store = db.store();
    let folder = store.create_folder("sales").await.unwrap();
    let flow = store
        .create_flow(&new_flow(&folder.id, "load"))
        .await
        .unwrap();
    let core = store
        .create_flow(&new_flow(&folder.id, "chains"))
        .await
        .unwrap();
    sqlx::query("UPDATE settings SET core_flow_id = $1::uuid")
        .bind(&core.id)
        .execute(&db.pool)
        .await
        .unwrap();
    let t = at("2026-12-25T10:00:00Z");
    let first = run(&db.pool, &flow.id, "failed", "manual", None, t, None).await;
    let again = run(
        &db.pool,
        &flow.id,
        "failed",
        "manual",
        None,
        t,
        Some(&first),
    )
    .await;
    log(
        &db.pool,
        &again,
        1,
        "system",
        "statement a: Engine says: no table",
    )
    .await;
    log(&db.pool, &again, 2, "system", "the run ended").await;
    log(&db.pool, &again, 3, "stdout", "data line").await;
    let open = run(
        &db.pool,
        &flow.id,
        "queued",
        "manual",
        None,
        t - Duration::days(9),
        None,
    )
    .await;
    let _old = run(
        &db.pool,
        &flow.id,
        "succeeded",
        "manual",
        None,
        t - Duration::days(9),
        None,
    )
    .await;
    let _core = run(&db.pool, &core.id, "running", "manual", None, t, None).await;

    let runs = store
        .notice_manual_runs(t - Duration::days(3))
        .await
        .unwrap();
    assert_eq!(
        runs.len(),
        2,
        "the old finished one and the core's left out"
    );
    let failed = runs.iter().find(|r| r.root == first).unwrap();
    assert_eq!(failed.id, again);
    assert_eq!(failed.attempt, 2);
    assert_eq!(failed.state, RunState::Failed);
    assert_eq!(failed.folder_name, "sales");
    assert_eq!(
        failed.cause.as_deref(),
        Some("statement a: Engine says: no table")
    );
    let queued = runs.iter().find(|r| r.root == open).unwrap();
    assert_eq!(queued.cause, None);
}

#[tokio::test]
async fn a_schedules_failures_in_a_row_and_its_recovery() {
    let db = common::database().await;
    let store = db.store();
    let folder = store.create_folder("sales").await.unwrap();
    let flow = store
        .create_flow(&new_flow(&folder.id, "load"))
        .await
        .unwrap();
    let s = schedule(&store, &flow.id).await;
    let t = at("2026-12-25T10:00:00Z");
    let since = t - Duration::days(3);
    let p = &db.pool;
    run(p, &flow.id, "succeeded", "schedule", Some(&s), t, None).await;
    run(
        p,
        &flow.id,
        "failed",
        "schedule",
        Some(&s),
        t + Duration::hours(1),
        None,
    )
    .await;
    let lost = run(
        p,
        &flow.id,
        "lost",
        "schedule",
        Some(&s),
        t + Duration::hours(2),
        None,
    )
    .await;
    // A lost run repeated: its repetition counts, not it.
    let last = run(
        p,
        &flow.id,
        "failed",
        "schedule",
        Some(&s),
        t + Duration::hours(2),
        Some(&lost),
    )
    .await;
    let f = store.notice_schedule_failures(since).await.unwrap();
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].failed.id, last);
    assert_eq!(f[0].in_a_row, 2);
    assert_eq!(f[0].recovered, None);

    let ok = run(
        p,
        &flow.id,
        "succeeded",
        "schedule",
        Some(&s),
        t + Duration::hours(3),
        None,
    )
    .await;
    run(
        p,
        &flow.id,
        "succeeded",
        "schedule",
        Some(&s),
        t + Duration::hours(4),
        None,
    )
    .await;
    let f = store.notice_schedule_failures(since).await.unwrap();
    assert_eq!(f[0].failed.id, last);
    assert_eq!(f[0].recovered.as_ref().map(|r| r.0.clone()), Some(ok));
    assert!(store
        .notice_schedule_failures(t + Duration::days(1))
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn notes_are_summed_per_day_and_stops_last_while_disabled() {
    let db = common::database().await;
    let store = db.store();
    let folder = store.create_folder("sales").await.unwrap();
    let flow = store
        .create_flow(&new_flow(&folder.id, "load"))
        .await
        .unwrap();
    let s = schedule(&store, &flow.id).await;
    let note = |kind, fires| ScheduleNote {
        schedule_id: s.clone(),
        kind,
        fires,
        window_id: None,
        first_fire: Some(at("2026-12-25T01:00:00Z")),
        last_fire: Some(at("2026-12-25T02:00:00Z")),
        detail: (kind == "stopped").then(|| "invalid cron expression: x".into()),
    };
    store.note_schedule(&note("window", 2)).await.unwrap();
    store.note_schedule(&note("missed", 3)).await.unwrap();
    store.note_schedule(&note("window", 1)).await.unwrap();
    let since = Utc::now() - Duration::days(3);
    let skipped = store.notice_skipped_fires(since).await.unwrap();
    assert_eq!(skipped.len(), 1);
    assert_eq!((skipped[0].window_fires, skipped[0].missed_fires), (3, 3));
    assert_eq!(skipped[0].flow_name, "load");
    assert_eq!(skipped[0].permission, None);
    // A folder that asks for a permission: its schedules' notes carry it
    // (quality decision 0118), a flow's own before its folder's.
    sqlx::query(
        "UPDATE folders SET permission_action = 'quality:ViewSources',
                            permission_resource = 'source/s1'",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let guarded = store.notice_skipped_fires(since).await.unwrap();
    assert_eq!(
        guarded[0].permission,
        Some(orchestrator_postgres::Permission {
            action: "quality:ViewSources".into(),
            resource: "source/s1".into(),
        })
    );
    sqlx::query(
        "UPDATE flows SET permission_action = 'quality:ViewResults',
                          permission_resource = 'dataset/d'",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let own = store.notice_skipped_fires(since).await.unwrap();
    assert_eq!(
        own[0].permission.as_ref().map(|p| p.resource.as_str()),
        Some("dataset/d")
    );

    store.note_schedule(&note("stopped", 0)).await.unwrap();
    assert!(
        store
            .notice_stopped_schedules(since)
            .await
            .unwrap()
            .is_empty(),
        "still enabled"
    );
    sqlx::query("UPDATE schedules SET enabled = false")
        .execute(&db.pool)
        .await
        .unwrap();
    let stopped = store.notice_stopped_schedules(since).await.unwrap();
    assert_eq!(stopped[0].detail, "invalid cron expression: x");
    assert!(stopped[0].permission.is_some());

    store
        .notice_told("orchestrator:a", "d1", true)
        .await
        .unwrap();
    store
        .notice_told("orchestrator:a", "d2", true)
        .await
        .unwrap();
    let told = store.notices_told().await.unwrap();
    assert_eq!((told.len(), told[0].digest.as_str()), (1, "d2"));
    store
        .notice_told("orchestrator:b", "refused:d3", false)
        .await
        .unwrap();
    assert_eq!(
        store
            .notices_forget_digest_prefix("refused:")
            .await
            .unwrap(),
        1
    );
    store.notice_forget("orchestrator:a").await.unwrap();
    store
        .notices_prune(Utc::now() + Duration::days(1))
        .await
        .unwrap();
    assert!(store.notices_told().await.unwrap().is_empty());
    assert!(store.notice_skipped_fires(since).await.unwrap().is_empty());
}

#[tokio::test]
async fn runs_and_schedules_gone_are_named() {
    let db = common::database().await;
    let store = db.store();
    let folder = store.create_folder("sales").await.unwrap();
    let flow = store
        .create_flow(&new_flow(&folder.id, "load"))
        .await
        .unwrap();
    let s = schedule(&store, &flow.id).await;
    let t = at("2026-12-25T10:00:00Z");
    let r = run(&db.pool, &flow.id, "failed", "manual", None, t, None).await;
    let never = "55555555-5555-5555-5555-555555555555".to_owned();
    let (runs, schedules) = store
        .notice_subjects_gone(&[never.clone(), r.clone()], &[s.clone(), "x".into()])
        .await
        .unwrap();
    assert_eq!((runs, schedules), (vec![never], vec!["x".to_owned()]));
    // The flow deleted: its runs and schedules go with it.
    sqlx::query("DELETE FROM flows")
        .execute(&db.pool)
        .await
        .unwrap();
    let (runs, schedules) = store
        .notice_subjects_gone(std::slice::from_ref(&r), std::slice::from_ref(&s))
        .await
        .unwrap();
    assert_eq!((runs, schedules), (vec![r], vec![s]));
}
