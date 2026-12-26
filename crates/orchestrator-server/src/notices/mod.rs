//! The orchestrator's notifications in the platform's bell (core decision
//! 0113, slice 5), over the core's `PUT/DELETE /v1/notifications/{key}`:
//! one notification per operation, keyed `orchestrator:<kind>:<rest>` and
//! upserted as it advances.
//!
//! - A run a person started ([`runs::manual`]): queued or running (with
//!   its progress), done, failed with the cause, or cancelled.
//! - A person's schedule whose runs fail ([`runs::schedule`]): failed
//!   while its newest run failed, done once one ran well again.
//! - The fires of a schedule not run in a day ([`schedules::skipped`]): by
//!   a maintenance window that skips, or by the missed-fire policy.
//! - A schedule stopped because its next fire cannot be computed
//!   ([`schedules::stopped`]).
//!
//! The core's flow and every chain are left out: they are the quality
//! module's cuts, which it notifies itself; so are a module's flows' runs.
//! A notification is seen by whoever may see its flow (quality decision
//! 0118): the action its flow or folder names (`quality:ViewSources` on
//! `source/<s>` for quality's process of a source), else whoever sees
//! flows. One whose run or schedule is gone leaves the bell. Each producer is a pure
//! function of what the store reads; [`reconcile`] sends only what changed
//! (by digest, `notifications_sent`), best effort. The texts are the
//! product's own, in both languages, here: names, counts and codes only,
//! and the engine's one-line message of a failed run as its page shows it.

pub mod bell;
pub mod reconcile;
pub mod runs;
pub mod schedules;

#[cfg(test)]
mod tests;

use chrono::{DateTime, Utc};
use orchestrator_postgres::Permission;
use serde_json::{json, Value};

pub use bell::{spawn_notices, HttpBell};
pub use reconcile::{round, Bell, BellError, Round};

/// The longest key the core takes.
pub const MAX_KEY: usize = 200;

/// Who sees one of a flow that names no permission: whoever may see flows
/// and runs.
pub const AUDIENCE_ACTION: &str = crate::VIEW_FLOWS;

/// The shell's path of the orchestrator's pages.
pub const APP: &str = "/apps/orchestrator";

/// One notification as the orchestrator wants it now.
#[derive(Debug, Clone, PartialEq)]
pub struct Notice {
    /// `orchestrator:<kind>:<rest>`.
    pub key: String,
    /// The `PUT /v1/notifications/{key}` body.
    pub body: Value,
    /// Removed from the bell once no longer wanted; else left to the
    /// core's retention.
    pub removable: bool,
}

/// A notification's state in the core's words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Running,
    Done,
    Failed,
    Notice,
}

impl State {
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Notice => "notice",
        }
    }
}

/// `orchestrator:<kind>:<part>…`: every character the core does not take
/// as `~` and its hex, at most [`MAX_KEY`].
#[must_use]
pub fn key(kind: &str, parts: &[&str]) -> String {
    let mut out = format!("orchestrator:{kind}");
    for part in parts {
        out.push(':');
        for b in part.bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-') {
                out.push(char::from(b));
            } else {
                out.push_str(&format!("~{b:02X}"));
            }
        }
    }
    out.truncate(MAX_KEY);
    out
}

/// At most `max` characters, the last one `…` when cut.
#[must_use]
pub fn clip(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_owned();
    }
    let mut t: String = s.chars().take(max.saturating_sub(1)).collect();
    t.push('…');
    t
}

/// One line of plain text (controls to spaces, no tag, no Markdown link).
#[must_use]
pub fn plain(v: &str) -> String {
    v.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .replace('<', "‹")
        .replace("](", "] (")
        .trim()
        .to_owned()
}

/// `{es, en}`, each cut to `max` characters.
#[must_use]
pub fn both(es: &str, en: &str, max: usize) -> Value {
    json!({ "es": clip(es, max), "en": clip(en, max) })
}

/// A fact: its label in both languages and its value (one line, ≤ 300).
#[must_use]
pub fn fact(es: &str, en: &str, value: impl ToString) -> Value {
    json!({ "label": both(es, en, 60), "value": clip(&plain(&value.to_string()), 300) })
}

/// Who sees a notification of a flow that asks for `permission`: whoever
/// holds it; of one that asks for none, whoever sees flows.
#[must_use]
pub fn audience(permission: Option<&Permission>) -> Value {
    match permission {
        Some(p) => json!({ "action": p.action, "resource": p.resource }),
        None => json!({ "action": AUDIENCE_ACTION, "resource": "*" }),
    }
}

/// What every body carries; producers add the rest. `permission`: what
/// its flow asks for ([`audience`]).
#[must_use]
pub fn body(state: State, title: Value, permission: Option<&Permission>) -> Value {
    json!({
        "state": state.word(),
        "title": title,
        "audience": audience(permission),
    })
}

/// The lower-case hex SHA-256 of a body.
#[must_use]
pub fn digest(body: &Value) -> String {
    let d = ring::digest::digest(&ring::digest::SHA256, body.to_string().as_bytes());
    d.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// An instant as people read it in a fact or a detail.
#[must_use]
pub fn when(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%d %H:%M UTC").to_string()
}

/// A duration as people read it (`2 h 5 min`, `3 min 4 s`, `12 s`).
#[must_use]
pub fn duration(secs: i64) -> String {
    let s = secs.max(0);
    match (s / 3600, (s % 3600) / 60, s % 60) {
        (0, 0, s) => format!("{s} s"),
        (0, m, s) => format!("{m} min {s} s"),
        (h, m, _) => format!("{h} h {m} min"),
    }
}
