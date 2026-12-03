//! The engine runner (decision 0011): what every engine module's runner
//! shares. It registers its engine, claims runs from the orchestrator over
//! the engine port while it has a free slot and its own guard allows it,
//! renews each run's lease, passes a cancel on to the engine, stops a run
//! whose lease it lost so it never runs twice, and reports its end. An
//! engine implements [`Engine`]; the [`contract`] suite checks a runner and
//! an orchestrator against each other. It names no engine.

mod client;
pub mod contract;
mod engine;
mod metrics;
mod runner;
pub mod schedules;

pub use client::{CallError, HttpOrchestrator, Orchestrator, PortToken};
pub use engine::{Engine, EngineError, Outcome, Refused, RunContext, RunRef};
pub use metrics::{PauseReason, RunnerMetrics, RunnerResult};
pub use runner::{Ended, FoundDue, Guard, NoGuard, Pause, Runner, FOUND_EVERY};

/// The runner's `registry` served on `QD_METRICS_ADDR` when set (core
/// decision 0102), its process's series labelled `service` = its engine
/// module; mutual TLS with the machine's certificate from
/// `QD_METRICS_TLS_DIR`, else `machine_dir`. A failure to listen is logged;
/// the runner goes on.
pub fn serve_metrics(
    module: &str,
    registry: prometheus_client::registry::Registry,
    machine_dir: &std::path::Path,
) {
    let metrics = std::sync::Arc::new(logging::metrics::Metrics::new(module, registry));
    logging::metrics::port::spawn_logged(metrics, machine_dir.to_path_buf());
}
