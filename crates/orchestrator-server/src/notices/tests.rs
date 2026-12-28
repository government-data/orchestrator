use chrono::{DateTime, NaiveDate, Utc};
use orchestration_model::RunState;
use orchestrator_postgres::{
    NoticeRun, Permission, ScheduleFailures, SkippedFires, StoppedSchedule,
};
use serde_json::{json, Value};

use super::reconcile::{subject, Subject};
use super::runs::{engine_words, manual, schedule};
use super::schedules::{skipped, stopped};
use super::{digest, duration, key, Notice};

fn at(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn run(state: RunState) -> NoticeRun {
    NoticeRun {
        root: "11111111-1111-1111-1111-111111111111".into(),
        id: "22222222-2222-2222-2222-222222222222".into(),
        flow_id: "33333333-3333-3333-3333-333333333333".into(),
        flow_name: "daily load".into(),
        folder_name: "sales".into(),
        engine: "sql-engine".into(),
        cluster: Some("c-1".into()),
        state,
        schedule_id: None,
        attempt: 1,
        queued_at: at("2026-12-25T10:00:00Z"),
        started_at: None,
        finished_at: None,
        progress_fraction: None,
        interruption: None,
        error_class: None,
        counts: json!({}),
        cause: None,
        permission: None,
    }
}

/// What the core checks of every body (decision 0113's contract).
fn valid(n: &Notice) {
    assert!(
        n.key.starts_with("orchestrator:") && n.key.len() <= 200,
        "{}",
        n.key
    );
    assert!(n
        .key
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b".:_~-".contains(&b)));
    let b = &n.body;
    assert!(["running", "done", "failed", "notice"].contains(&b["state"].as_str().unwrap()));
    for l in ["es", "en"] {
        let t = b["title"][l].as_str().unwrap();
        assert!(!t.is_empty() && t.chars().count() <= 200);
    }
    assert!(b["audience"]["action"]
        .as_str()
        .is_some_and(|a| a.contains(':')));
    assert!(b["audience"]["resource"]
        .as_str()
        .is_some_and(|r| !r.is_empty()));
    if let Some(link) = b.get("link").and_then(Value::as_str) {
        assert!(link.starts_with("/apps/orchestrator/") && !link.contains(' '));
    }
    let facts = b["facts"].as_array().unwrap();
    assert!(facts.len() <= 12);
    for f in facts {
        assert!(f["label"]["es"].as_str().unwrap().chars().count() <= 60);
        assert!(!f["value"].as_str().unwrap().contains('\n'));
    }
}

#[test]
fn keys_escape_what_the_core_does_not_take() {
    assert_eq!(key("run", &["a b/é"]), "orchestrator:run:a~20b~2F~C3~A9");
    assert!(key("x", &[&"y".repeat(300)]).len() <= 200);
}

#[test]
fn a_queued_run_says_what_it_waits_for() {
    let n = manual(&run(RunState::Queued), Some("nightly"));
    valid(&n);
    assert_eq!(
        n.key,
        "orchestrator:run:11111111-1111-1111-1111-111111111111"
    );
    assert_eq!(n.body["state"], "running");
    assert_eq!(
        n.body["progress"]["stage"]["en"],
        "Waiting for the maintenance window “nightly”"
    );
    assert_eq!(
        n.body["link"],
        "/apps/orchestrator/runs/22222222-2222-2222-2222-222222222222"
    );
    let n = manual(&run(RunState::Queued), None);
    assert_eq!(n.body["progress"]["stage"]["es"], "En cola");
}

#[test]
fn a_running_run_carries_its_progress_in_hundredths() {
    let mut r = run(RunState::Running);
    r.progress_fraction = Some(0.426);
    let n = manual(&r, None);
    valid(&n);
    assert_eq!(n.body["progress"]["step"], 43);
    assert_eq!(n.body["progress"]["steps"], 100);
    r.progress_fraction = Some(0.0);
    assert_eq!(manual(&r, None).body["progress"]["step"], 1);
    r.progress_fraction = None;
    assert!(manual(&r, None).body["progress"].get("step").is_none());
}

#[test]
fn a_failed_run_names_its_class_and_the_engines_words() {
    let mut r = run(RunState::Failed);
    r.attempt = 2;
    r.started_at = Some(at("2026-12-25T10:00:00Z"));
    r.finished_at = Some(at("2026-12-25T10:03:04Z"));
    r.error_class = Some("table_not_found".into());
    r.interruption = Some("runner_lost".into());
    r.cause = Some("statement insert: Engine says: line 1:8: Table 'x' does not exist".into());
    r.counts = json!({"rows": 5, "note": "text"});
    let n = manual(&r, None);
    valid(&n);
    assert_eq!(n.body["state"], "failed");
    let en = n.body["detail"]["en"].as_str().unwrap();
    assert!(
        en.starts_with("It failed (table_not_found). Interrupted: its runner stopped answering.")
    );
    assert!(en.ends_with("The engine said: line 1:8: Table 'x' does not exist"));
    let facts = n.body["facts"].as_array().unwrap();
    let value = |label: &str| {
        facts
            .iter()
            .find(|f| f["label"]["en"] == label)
            .map(|f| f["value"].clone())
    };
    assert_eq!(value("Attempt"), Some(json!("2")));
    assert_eq!(value("Duration"), Some(json!("3 min 4 s")));
    assert_eq!(value("rows"), Some(json!("5")));
    assert_eq!(value("note"), None, "only numbers are counts");
}

#[test]
fn ended_runs_are_done_or_a_notice() {
    let n = manual(&run(RunState::Succeeded), None);
    valid(&n);
    assert_eq!(n.body["state"], "done");
    assert!(n.body.get("detail").is_none() && n.body.get("progress").is_none());
    let n = manual(&run(RunState::Cancelled), None);
    assert_eq!(n.body["state"], "notice");
    for s in [RunState::TimedOut, RunState::Lost] {
        let n = manual(&run(s), None);
        assert_eq!(n.body["state"], "failed");
        assert!(n.body["detail"]["es"].as_str().is_some());
    }
}

#[test]
fn the_engines_words_are_one_line() {
    assert_eq!(
        engine_words("statement a: Engine says: bad\tthing"),
        "bad thing"
    );
    assert_eq!(engine_words("runner gave up"), "runner gave up");
    assert_eq!(engine_words("x says: <b>"), "‹b>");
}

#[test]
fn a_failing_schedule_and_its_recovery() {
    let mut r = run(RunState::Failed);
    r.schedule_id = Some("44444444-4444-4444-4444-444444444444".into());
    r.finished_at = Some(at("2026-12-25T10:05:00Z"));
    let mut f = ScheduleFailures {
        failed: r,
        in_a_row: 3,
        recovered: None,
    };
    let n = schedule(&f).unwrap();
    valid(&n);
    assert_eq!(
        n.key,
        "orchestrator:schedule-failed:44444444-4444-4444-4444-444444444444"
    );
    assert_eq!(n.body["state"], "failed");
    assert!(n.body["detail"]["en"]
        .as_str()
        .unwrap()
        .starts_with("Its run of 2026-12-25 10:05 UTC failed (3 in a row)."));
    f.recovered = Some(("55".into(), at("2026-12-25T11:00:00Z")));
    let done = schedule(&f).unwrap();
    valid(&done);
    assert_eq!(done.key, n.key);
    assert_eq!(done.body["state"], "done");
    assert_eq!(done.body["link"], "/apps/orchestrator/runs/55");
    f.failed.schedule_id = None;
    assert!(schedule(&f).is_none());
}

fn skips(window: u32, missed: u32, core: Option<&str>) -> SkippedFires {
    SkippedFires {
        schedule_id: "44444444-4444-4444-4444-444444444444".into(),
        flow_id: "33333333-3333-3333-3333-333333333333".into(),
        flow_name: "daily load".into(),
        core_id: core.map(Into::into),
        day: NaiveDate::from_ymd_opt(2026, 12, 25).unwrap(),
        window_fires: window,
        window_name: Some("nightly".into()),
        missed_fires: missed,
        first_fire: Some(at("2026-12-25T01:00:00Z")),
        last_fire: Some(at("2026-12-25T03:00:00Z")),
        permission: None,
    }
}

#[test]
fn fires_not_run_are_counted_per_day() {
    let n = skipped(&skips(2, 1, None)).unwrap();
    valid(&n);
    assert_eq!(
        n.key,
        "orchestrator:skipped:44444444-4444-4444-4444-444444444444:2026-12-25"
    );
    assert_eq!(n.body["state"], "notice");
    assert_eq!(
        n.body["title"]["en"],
        "“daily load”'s schedule: 3 fires not run"
    );
    assert_eq!(
        n.body["title"]["es"],
        "La programación de «daily load»: 3 disparos sin ejecutar"
    );
    let d = n.body["detail"]["en"].as_str().unwrap();
    assert!(d.contains("2 skipped by the maintenance window “nightly”"));
    assert!(d.contains("1 not run by the missed-fire rule"));
    let core = skipped(&skips(0, 1, Some("cut-asesores"))).unwrap();
    valid(&core);
    assert_eq!(
        core.body["title"]["en"],
        "The quality schedule of “daily load”: 1 fire not run"
    );
    assert!(skipped(&skips(0, 0, None)).is_none());
}

#[test]
fn a_stopped_schedule_is_removable() {
    let n = stopped(&StoppedSchedule {
        schedule_id: "44444444-4444-4444-4444-444444444444".into(),
        flow_id: "33333333-3333-3333-3333-333333333333".into(),
        flow_name: "daily load".into(),
        core_id: None,
        detail: "invalid cron expression: x".into(),
        noted_at: at("2026-12-25T10:00:00Z"),
        permission: None,
    });
    valid(&n);
    assert!(n.removable);
    assert_eq!(n.body["state"], "failed");
    assert!(n.body["detail"]["en"]
        .as_str()
        .unwrap()
        .contains("(invalid cron expression: x)"));
}

#[test]
fn digests_and_durations() {
    assert_eq!(digest(&json!({"a": 1})), digest(&json!({"a": 1})));
    assert_ne!(digest(&json!({"a": 1})), digest(&json!({"a": 2})));
    assert_eq!(digest(&json!({})).len(), 64);
    assert_eq!(duration(12), "12 s");
    assert_eq!(duration(7_500), "2 h 5 min");
}

#[test]
fn a_notice_is_seen_by_whoever_may_see_its_flow() {
    let open = skipped(&skips(1, 0, None)).unwrap();
    assert_eq!(
        open.body["audience"],
        json!({"action": "orchestrator:ViewFlows", "resource": "*"})
    );
    let mut guarded = skips(1, 0, Some("cut-asesores"));
    guarded.permission = Some(Permission {
        action: "quality:ViewSources".into(),
        resource: "source/sqlserver".into(),
    });
    let n = skipped(&guarded).unwrap();
    valid(&n);
    assert_eq!(
        n.body["audience"],
        json!({"action": "quality:ViewSources", "resource": "source/sqlserver"})
    );
    let mut r = run(RunState::Failed);
    r.permission = guarded.permission.clone();
    assert_eq!(manual(&r, None).body["audience"], n.body["audience"]);
}

#[test]
fn a_key_names_its_run_or_schedule() {
    let s = "44444444-4444-4444-4444-444444444444";
    assert_eq!(
        subject(&format!("orchestrator:run:{s}")),
        Some(Subject::Run(s.into()))
    );
    for kind in ["schedule-failed", "schedule-stopped"] {
        assert_eq!(
            subject(&format!("orchestrator:{kind}:{s}")),
            Some(Subject::Schedule(s.into()))
        );
    }
    assert_eq!(
        subject(&format!("orchestrator:skipped:{s}:2026-12-25")),
        Some(Subject::Schedule(s.into()))
    );
    assert_eq!(subject("orchestrator:other:x"), None);
    assert_eq!(subject("quality:run:x"), None);
    assert_eq!(subject("orchestrator:run:"), None);
}
