//! The bell's rounds (core decision 0113): a person's run is sent once
//! per change, a refusal is not repeated, a core without notifications is
//! left alone, a stopped schedule is removed once enabled again.

mod common;

use std::sync::Mutex;

use async_trait::async_trait;
use chrono::Duration;
use common::harness;
use orchestrator_server::notices::{round, Bell, BellError};
use orchestrator_server::Clock;
use serde_json::Value;

#[derive(Default)]
struct FakeBell {
    answer: Mutex<Option<BellError>>,
    calls: Mutex<Vec<(String, String, Option<Value>)>>,
}

impl FakeBell {
    fn answer(&self, a: Option<BellError>) {
        *self.answer.lock().unwrap() = a;
    }
    fn calls(&self) -> Vec<(String, String, Option<Value>)> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
    fn reply(&self, method: &str, key: &str, body: Option<&Value>) -> Result<(), BellError> {
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), key.into(), body.cloned()));
        self.answer.lock().unwrap().clone().map_or(Ok(()), Err)
    }
}

#[async_trait]
impl Bell for FakeBell {
    async fn put(&self, key: &str, body: &Value) -> Result<(), BellError> {
        self.reply("PUT", key, Some(body))
    }
    async fn remove(&self, key: &str) -> Result<(), BellError> {
        self.reply("DELETE", key, None)
    }
}

#[tokio::test]
async fn a_persons_run_goes_to_the_bell_once_per_change() {
    let h = harness().await;
    h.register().await;
    let flow = h.flow("daily").await;
    let run = h.queue(&flow).await;
    let bell = FakeBell::default();
    let now = h.clock.now();

    let r = round(&h.store, &bell, now).await.unwrap();
    assert_eq!(r.sent, 1);
    let calls = bell.calls();
    assert_eq!(calls[0].1, format!("orchestrator:run:{run}"));
    let body = calls[0].2.clone().unwrap();
    assert_eq!(body["state"], "running");
    assert_eq!(body["link"], format!("/apps/orchestrator/runs/{run}"));
    assert_eq!(
        round(&h.store, &bell, now).await.unwrap().sent,
        0,
        "unchanged"
    );

    sqlx::query("UPDATE runs SET state = 'failed', started_at = $2, finished_at = $2, error_class = 'boom' WHERE id = $1::uuid")
        .bind(&run)
        .bind(now)
        .execute(h.store.pool())
        .await
        .unwrap();
    bell.answer(Some(BellError::Refused("422".into())));
    assert_eq!(round(&h.store, &bell, now).await.unwrap().failed, 1);
    assert_eq!(bell.calls()[0].2.as_ref().unwrap()["state"], "failed");
    assert_eq!(
        round(&h.store, &bell, now).await.unwrap().failed,
        0,
        "not again"
    );
    assert!(bell.calls().is_empty());
}

#[tokio::test]
async fn a_core_without_notifications_and_one_that_does_not_answer() {
    let h = harness().await;
    h.register().await;
    let flow = h.flow("daily").await;
    h.queue(&flow).await;
    let bell = FakeBell::default();
    let now = h.clock.now();
    bell.answer(Some(BellError::Missing));
    assert!(round(&h.store, &bell, now).await.unwrap().missing);
    bell.answer(Some(BellError::Down("no".into())));
    assert_eq!(round(&h.store, &bell, now).await.unwrap().failed, 1);
    bell.answer(None);
    assert_eq!(
        round(&h.store, &bell, now).await.unwrap().sent,
        1,
        "sent once it answers"
    );
    // Past the look back, a finished run is no longer read nor sent.
    sqlx::query("UPDATE runs SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    let later = now + Duration::days(4);
    assert_eq!(round(&h.store, &bell, later).await.unwrap().sent, 0);
}

#[tokio::test]
async fn a_stopped_schedule_is_removed_once_enabled_again() {
    let h = harness().await;
    let flow = h.flow("daily").await;
    sqlx::query(
        "INSERT INTO schedules (flow_id, cron, timezone, enabled) VALUES ($1::uuid, 'x', 'UTC', false)",
    )
    .bind(&flow.id)
    .execute(h.store.pool())
    .await
    .unwrap();
    sqlx::query("INSERT INTO schedule_notes (schedule_id, kind, detail) SELECT id, 'stopped', 'why' FROM schedules")
        .execute(h.store.pool())
        .await
        .unwrap();
    let bell = FakeBell::default();
    let now = chrono::Utc::now();
    assert_eq!(round(&h.store, &bell, now).await.unwrap().sent, 1);
    assert_eq!(bell.calls()[0].2.as_ref().unwrap()["state"], "failed");
    sqlx::query("UPDATE schedules SET enabled = true")
        .execute(h.store.pool())
        .await
        .unwrap();
    assert_eq!(round(&h.store, &bell, now).await.unwrap().removed, 1);
    let calls = bell.calls();
    assert_eq!(calls[0].0, "DELETE");
    assert!(calls[0].1.starts_with("orchestrator:schedule-stopped:"));
}
