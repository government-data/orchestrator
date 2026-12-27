//! A run's notifications: a run a person started
//! (`orchestrator:run:<first attempt>`), and a person's schedule whose runs
//! fail (`orchestrator:schedule-failed:<schedule>`).

use orchestration_model::RunState;
use orchestrator_postgres::{NoticeRun, ScheduleFailures};
use serde_json::{json, Value};

use super::{body, both, clip, duration, fact, key, plain, when, Notice, State, APP};

/// The page of a run in the shell.
#[must_use]
pub fn run_link(id: &str) -> String {
    format!("{APP}/runs/{id}")
}

/// The page of a task in the shell.
#[must_use]
pub fn flow_link(id: &str) -> String {
    format!("{APP}/flows/{id}")
}

/// A run a person started, at its newest attempt; `window` names the
/// maintenance window its cluster is in while it waits in the queue.
#[must_use]
pub fn manual(r: &NoticeRun, window: Option<&str>) -> Notice {
    let name = clip(&plain(&r.flow_name), 120);
    let (state, es, en) = match r.state {
        RunState::Queued => (
            State::Running,
            format!("«{name}» en cola"),
            format!("“{name}” queued"),
        ),
        RunState::Running => (
            State::Running,
            format!("Ejecutando «{name}»"),
            format!("Running “{name}”"),
        ),
        RunState::Succeeded => (
            State::Done,
            format!("«{name}» terminó"),
            format!("“{name}” finished"),
        ),
        RunState::Cancelled => (
            State::Notice,
            format!("«{name}» se canceló"),
            format!("“{name}” was cancelled"),
        ),
        RunState::Failed | RunState::TimedOut | RunState::Lost => (
            State::Failed,
            format!("«{name}» falló"),
            format!("“{name}” failed"),
        ),
    };
    let mut b = body(state, both(&es, &en, 200), r.permission.as_ref());
    b["link"] = json!(run_link(&r.id));
    if let Some(p) = progress(r, window) {
        b["progress"] = p;
    }
    if let Some(d) = failure(r) {
        b["detail"] = d;
    }
    b["facts"] = Value::Array(facts(r));
    Notice {
        key: key("run", &[&r.root]),
        body: b,
        removable: false,
    }
}

/// A queued run's wait, a running one's progress (in hundredths).
fn progress(r: &NoticeRun, window: Option<&str>) -> Option<Value> {
    match r.state {
        RunState::Queued => Some(json!({
            "stage": match window {
                Some(w) => {
                    let w = clip(&plain(w), 50);
                    both(
                        &format!("Esperando la ventana de mantenimiento «{w}»"),
                        &format!("Waiting for the maintenance window “{w}”"),
                        100,
                    )
                }
                None => both("En cola", "Queued", 100),
            }
        })),
        RunState::Running => {
            let mut p = json!({ "stage": both("En ejecución", "Running", 100) });
            if let Some(f) = r.progress_fraction.filter(|f| f.is_finite()) {
                // Hundredths, at least the first: 0 % is still under way.
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let step = (f.clamp(0.0, 1.0) * 100.0).round() as u32;
                p["step"] = json!(step.max(1));
                p["steps"] = json!(100);
            }
            Some(p)
        }
        _ => None,
    }
}

/// The engine's own words in a log line (`…: <engine> says: <words>`), or
/// the line itself.
#[must_use]
pub fn engine_words(line: &str) -> String {
    let words = line.split_once(" says: ").map_or(line, |(_, w)| w);
    clip(&plain(words), 1000)
}

/// Why a failed run failed, in both languages; none when it did not.
fn failure(r: &NoticeRun) -> Option<Value> {
    let (mut es, mut en) = match r.state {
        RunState::Failed => match &r.error_class {
            Some(c) => (format!("Falló ({c})."), format!("It failed ({c}).")),
            None => ("Falló.".to_owned(), "It failed.".to_owned()),
        },
        RunState::TimedOut => (
            "Superó su tiempo máximo y se detuvo.".to_owned(),
            "It went past its maximum time and was stopped.".to_owned(),
        ),
        RunState::Lost => (
            "El ejecutor dejó de renovarla: se dio por perdida.".to_owned(),
            "Its runner stopped renewing it: it was given up as lost.".to_owned(),
        ),
        _ => return None,
    };
    if let Some((ies, ien)) = r.interruption.as_deref().map(interruption) {
        es.push_str(&format!(" Interrumpida: {ies}."));
        en.push_str(&format!(" Interrupted: {ien}."));
    }
    if let Some(cause) = r.cause.as_deref().map(engine_words) {
        es.push_str(&format!("\nEl motor dijo: {cause}"));
        en.push_str(&format!("\nThe engine said: {cause}"));
    }
    Some(both(&es, &en, 2000))
}

/// An interruption in both languages, as the run's page words it.
fn interruption(code: &str) -> (String, String) {
    let (es, en) = match code {
        "system" => (
            "el sistema detuvo el motor",
            "the system stopped the engine",
        ),
        "dependency" => (
            "un servicio que necesita no respondió",
            "a service it needs did not answer",
        ),
        "runner_stopped" => ("se detuvo el ejecutor", "its runner stopped"),
        "runner_restarted" => ("el ejecutor se reinició", "its runner restarted"),
        "runner_lost" => (
            "el ejecutor dejó de responder",
            "its runner stopped answering",
        ),
        "runner_isolated" => (
            "el ejecutor perdió el orquestador",
            "its runner lost the orchestrator",
        ),
        "low_disk" => (
            "el disco del ejecutor estaba demasiado lleno",
            "its runner's disk was too full",
        ),
        other => (other, other),
    };
    (es.to_owned(), en.to_owned())
}

/// What the run's page shows first, at most 12.
fn facts(r: &NoticeRun) -> Vec<Value> {
    let mut out = vec![
        fact("Tarea", "Task", &r.flow_name),
        fact("Carpeta", "Folder", &r.folder_name),
        fact("Motor", "Engine", &r.engine),
    ];
    if let Some(c) = &r.cluster {
        out.push(fact("Clúster", "Cluster", c));
    }
    if r.attempt > 1 {
        out.push(fact("Intento", "Attempt", r.attempt));
    }
    out.push(fact("En cola desde", "Queued at", when(r.queued_at)));
    if let Some(s) = r.started_at {
        out.push(fact("Inicio", "Started", when(s)));
        if let Some(f) = r.finished_at {
            out.push(fact("Fin", "Ended", when(f)));
            out.push(fact(
                "Duración",
                "Duration",
                duration((f - s).num_seconds()),
            ));
        }
    }
    if let Some(c) = &r.error_class {
        out.push(fact("Código del error", "Error code", c));
    }
    // The runner's named counts, as many as fit.
    if let Some(counts) = r.counts.as_object() {
        for (name, v) in counts.iter().filter(|(_, v)| v.is_number()) {
            if out.len() >= 12 {
                break;
            }
            out.push(fact(name, name, v));
        }
    }
    out.truncate(12);
    out
}

/// A person's schedule whose newest run failed, or that ran well since.
#[must_use]
pub fn schedule(f: &ScheduleFailures) -> Option<Notice> {
    let r = &f.failed;
    let schedule = r.schedule_id.as_deref()?;
    let name = clip(&plain(&r.flow_name), 120);
    let failed_at = when(r.finished_at.unwrap_or(r.queued_at));
    let n = f.in_a_row.max(1);
    let mut b = match &f.recovered {
        None => {
            let mut b = body(
                State::Failed,
                both(
                    &format!("La programación de «{name}» está fallando"),
                    &format!("“{name}”'s schedule is failing"),
                    200,
                ),
                r.permission.as_ref(),
            );
            b["link"] = json!(run_link(&r.id));
            let mut d = failure(r).unwrap_or_else(|| both("", "", 2000));
            let (es, en) = (
                d["es"].as_str().unwrap_or_default().to_owned(),
                d["en"].as_str().unwrap_or_default().to_owned(),
            );
            d = both(
                &format!("Su ejecución de {failed_at} falló ({n} seguidas). {es}"),
                &format!("Its run of {failed_at} failed ({n} in a row). {en}"),
                2000,
            );
            b["detail"] = d;
            b
        }
        Some((id, at)) => {
            let mut b = body(
                State::Done,
                both(
                    &format!("La programación de «{name}» volvió a funcionar"),
                    &format!("“{name}”'s schedule works again"),
                    200,
                ),
                r.permission.as_ref(),
            );
            b["link"] = json!(run_link(id));
            b["detail"] = both(
                &format!(
                    "Después de {n} ejecuciones fallidas, la de {} terminó bien.",
                    when(*at)
                ),
                &format!(
                    "After {n} failed runs, the one of {} ended well.",
                    when(*at)
                ),
                2000,
            );
            b
        }
    };
    let mut facts = vec![
        fact("Tarea", "Task", &r.flow_name),
        fact("Carpeta", "Folder", &r.folder_name),
        fact("Fallidas seguidas", "Failed in a row", n),
        fact("Última fallida", "Last failed", failed_at),
    ];
    if let Some(c) = &r.error_class {
        facts.push(fact("Código del error", "Error code", c));
    }
    if let Some((_, at)) = &f.recovered {
        facts.push(fact("Volvió a funcionar", "Worked again", when(*at)));
    }
    b["facts"] = Value::Array(facts);
    Some(Notice {
        key: key("schedule-failed", &[schedule]),
        body: b,
        removable: false,
    })
}
