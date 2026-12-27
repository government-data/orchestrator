//! A schedule's notifications: the fires not run in a day
//! (`orchestrator:skipped:<schedule>:<day>`) and a schedule stopped
//! because its next fire cannot be computed
//! (`orchestrator:schedule-stopped:<schedule>`).

use orchestrator_postgres::{SkippedFires, StoppedSchedule};
use serde_json::{json, Value};

use super::runs::flow_link;
use super::{body, both, clip, fact, key, plain, when, Notice, State};

/// What a schedule is called: by its task, the quality module's said so
/// (its own id is a fact).
fn named(flow: &str, core_id: Option<&str>) -> (String, String) {
    match core_id {
        Some(_) => {
            let f = clip(&plain(flow), 120);
            (
                format!("la programación de calidad de «{f}»"),
                format!("the quality schedule of “{f}”"),
            )
        }
        None => {
            let f = clip(&plain(flow), 120);
            (
                format!("la programación de «{f}»"),
                format!("“{f}”'s schedule"),
            )
        }
    }
}

fn capital(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_uppercase().chain(c).collect())
        .unwrap_or_default()
}

/// The fires of a schedule not run on one day; none when there were none.
#[must_use]
pub fn skipped(s: &SkippedFires) -> Option<Notice> {
    let total = s.window_fires.saturating_add(s.missed_fires);
    if total == 0 {
        return None;
    }
    let (es_name, en_name) = named(&s.flow_name, s.core_id.as_deref());
    let mut b = body(
        State::Notice,
        both(
            &format!(
                "{}: {total} {} sin ejecutar",
                capital(&es_name),
                if total == 1 { "disparo" } else { "disparos" }
            ),
            &format!(
                "{}: {total} {} not run",
                capital(&en_name),
                if total == 1 { "fire" } else { "fires" }
            ),
            200,
        ),
        s.permission.as_ref(),
    );
    let (mut es, mut en) = (Vec::new(), Vec::new());
    if s.window_fires > 0 {
        let w = s
            .window_name
            .as_deref()
            .map(|w| clip(&plain(w), 80))
            .unwrap_or_default();
        es.push(format!(
            "{} omitidos por la ventana de mantenimiento «{w}», que omite lo programado mientras está abierta.",
            s.window_fires
        ));
        en.push(format!(
            "{} skipped by the maintenance window “{w}”, which skips what is scheduled while it is open.",
            s.window_fires
        ));
    }
    if s.missed_fires > 0 {
        es.push(format!(
            "{} no se ejecutaron por la regla de disparos perdidos: el orquestador, la tarea o su motor estuvieron detenidos a su hora.",
            s.missed_fires
        ));
        en.push(format!(
            "{} not run by the missed-fire rule: the orchestrator, the task or its engine was stopped at their time.",
            s.missed_fires
        ));
    }
    b["detail"] = both(&es.join("\n"), &en.join("\n"), 2000);
    b["link"] = json!(flow_link(&s.flow_id));
    let mut facts = vec![
        fact("Tarea", "Task", &s.flow_name),
        fact("Día (UTC)", "Day (UTC)", s.day),
    ];
    if let Some(c) = &s.core_id {
        facts.push(fact("Programación", "Schedule", c));
    }
    if s.window_fires > 0 {
        facts.push(fact("Por la ventana", "By the window", s.window_fires));
    }
    if s.missed_fires > 0 {
        facts.push(fact("Perdidos", "Missed", s.missed_fires));
    }
    if let Some(t) = s.first_fire {
        facts.push(fact("Primero", "First", when(t)));
    }
    if let Some(t) = s.last_fire {
        facts.push(fact("Último", "Last", when(t)));
    }
    b["facts"] = Value::Array(facts);
    Some(Notice {
        key: key("skipped", &[&s.schedule_id, &s.day.to_string()]),
        body: b,
        removable: false,
    })
}

/// A schedule the scheduler stopped; removed once it is enabled again.
#[must_use]
pub fn stopped(s: &StoppedSchedule) -> Notice {
    let (es_name, en_name) = named(&s.flow_name, s.core_id.as_deref());
    let why = clip(&plain(&s.detail), 500);
    let mut b = body(
        State::Failed,
        both(
            &format!("{} se detuvo", capital(&es_name)),
            &format!("{} stopped", capital(&en_name)),
            200,
        ),
        s.permission.as_ref(),
    );
    b["detail"] = both(
        &format!(
            "No se pudo calcular su próximo disparo ({why}) y quedó desactivada. Corregirla y activarla de nuevo."
        ),
        &format!(
            "Its next fire could not be computed ({why}) and it was disabled. Correct it and enable it again."
        ),
        2000,
    );
    b["link"] = json!(flow_link(&s.flow_id));
    b["facts"] = json!([
        fact("Tarea", "Task", &s.flow_name),
        fact("Detenida", "Stopped", when(s.noted_at)),
        fact("Motivo", "Reason", &s.detail),
    ]);
    Notice {
        key: key("schedule-stopped", &[&s.schedule_id]),
        body: b,
        removable: true,
    }
}
