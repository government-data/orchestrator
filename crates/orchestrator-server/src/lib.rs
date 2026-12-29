//! The orchestrator's server (decision 0011): the scheduler that fires
//! schedules and looks after runs, and the engine port that engine modules'
//! runners pull their runs from. It never names an engine.

mod access;
mod clock;
mod core_api;
mod core_calls;
mod core_chains;
mod core_flow;
mod core_schedules;
mod core_schedules_http;
mod core_token;
mod deploys;
mod events;
mod found;
mod http;
mod identity;
mod import;
mod inventory;
mod machines;
mod metrics;
mod module_flows;
mod module_strays;
mod modules;
pub mod notices;
mod outbox;
mod people;
mod people_flows;
mod people_http;
mod people_run;
mod people_runs;
mod people_schedules;
mod people_sight;
mod people_views;
mod port;
mod removal;
mod request_id;
mod scan;
mod scheduler;
mod sealer;
mod serve;
mod settings;
mod setup_forget;
mod token;
mod web;
mod web_auth;

pub use access::{Effect, Held, Statement};
pub use clock::{Clock, FixedClock, SystemClock};
pub use core_api::{
    CoreToken, HttpEffectiveActions, HttpMachineList, HttpModuleList, MachineClient, CORE_AUDIENCE,
};
pub use core_calls::{core_router, DrainAnswer};
pub use core_chains::{
    chains_router, is_label_name, ChainAsked, ChainOutcome, ChainStarted, FlowRef, CORE_JOB_ORIGIN,
};
pub use core_flow::CoreFlowAsked;
pub use core_schedules::{is_core_id, CoreFire, CoreSchedule, CoreSchedules};
pub use core_schedules_http::HttpCoreSchedules;
pub use core_token::{CoreCaller, CORE_CLIENT, QUALITY_CLIENT};
pub use events::{
    iam_changes_once, watch_iam_changes, CoreEvents, Event, HttpEvents, Published, Received,
    IAM_CHANGED,
};
pub use http::{counted, router, ApiError, Authenticate, Caller, PortState};
pub use identity::{
    named_machine, CoreMachine, NamedMachine, TraefikMachine, CLIENT_CERT_INFO, CORE_ROLE,
};
pub use import::{
    ImportAnswer, ImportError, ImportItem, ImportedItem, Skipped, SkippedItem, MAX_IMPORT,
};
pub use machines::MachineList;
pub use metrics::{Metrics, RunResult};
pub use module_flows::ModuleFlowsAsked;
pub use modules::{installed_lines, ModuleList};
pub use outbox::{send_outbox, OutboxSent};
pub use people::{
    person_of, CachedActions, Effective, EffectiveActions, OidcPeople, People, Person,
    PersonTokens, Refused, IMPORT_FLOWS, MANAGE_FLOWS, MANAGE_SCHEDULES, RUN_WORKFLOW, VIEW_FLOWS,
};
pub use people_http::{people_router, PeopleState};
pub use port::{runner_of, EnginePort, Machine, PortError};
pub use removal::{removal, RemovalAnswer, ORCHESTRATOR_MODULE};
pub use scan::ScanAsked;
pub use scheduler::{Scheduler, Tick, RUNNERS_FENCE};
pub use sealer::{NotOpened, Sealer};
pub use serve::{serve, stop_signal, Every, INTERNAL_ROUTE, WEB_ROUTE};
pub use settings::{machine_dir, machine_http, quality_url, Settings};
pub use token::{ed25519_keys, module_of, Expected, InternalCaller, JwksKeys, KeyList, Keys};
pub use web::{web_files, web_router, Web, WebFiles};
pub use web_auth::{auth_router, PeopleClient, CALLBACK_PATH};

/// Installs the JSON technical logs on stdout (the core's `logging`): run
/// ids, never parameters, values or SQL.
pub fn init_logs() {
    logging::init("orchestrator");
}

/// `registry` served on `QD_METRICS_ADDR` when set (core decision 0102:
/// `GET /metrics`, mutual TLS with the machine's certificate from
/// `QD_METRICS_TLS_DIR`, else the machine's directory; `off` plain HTTP for
/// development only). A failure to listen is logged; the server goes on.
pub fn serve_metrics(registry: prometheus_client::registry::Registry) {
    let metrics = std::sync::Arc::new(logging::metrics::Metrics::new("orchestrator", registry));
    logging::metrics::port::spawn_logged(metrics, settings::machine_dir().into());
}
