//! engine-trino's job runner: claims runs of the engine `trino` from the
//! orchestrator and runs the core's signed bundles on the coordinator.
//! It calls the engine port with the machine's certificate and, whenever
//! it can get one, the module's machine token for the orchestrator's
//! audience, so the orchestrator records the module that owns the line.
//!
//! Settings: `ORCHESTRATOR_URL` (its route on the `internal` entry point),
//! `CORE_URL`, `TRINO_URL` (`https://trino.<master's name>`), `TRINO_VERSION`
//! (the coordinator's release), `QD_OIDC_ISSUER` (the provider, whose JWKS
//! verifies the bundles), `QD_OIDC_MACHINE_CLIENT_ID` and the machine
//! secret file, `QD_MACHINE_DIR` (default `/run/qd-node`),
//! `RUNNER_CONCURRENCY` (default: 1 on one node, with Trino workers the
//! `rules` pool plus the extract jobs), `RUNNER_NAME` (default the host
//! name), `TRINO_TIER` (default `auto`: the coordinator's tier, which sizes
//! the `rules` pool sent at start; `auto` follows `TRINO_WORKERS` or the
//! core's live Trino workers),
//! `QD_WORKER_MIN_FREE_BYTES` and `QD_WORKER_MIN_FREE_MEMORY_PCT` (the
//! guard's minimums), `QD_METRICS_ADDR` (its metrics' labelled
//! port, core decision 0102; unset, none) and `QD_METRICS_TLS_DIR` (default
//! the machine's directory; `off` plain HTTP, development only). A `domains` job (core
//! decision 0097) asks the resolvers of `/etc/resolv.conf`.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use engine_runner::{serve_metrics, Engine, HttpOrchestrator, Runner, RunnerMetrics};
use engine_trino_service::dns::UdpResolver;
use engine_trino_service::{core_from_env, machine_client, setting, setting_or, ClientTrino};
use trino_client::TrinoClient;
use trino_runner::{pools_for, runner_concurrency, TrinoEngine};

#[tokio::main]
async fn main() {
    logging::init("engine-trino-runner");
    if let Err(e) = run().await {
        tracing::error!(error = %e, "the job runner stopped");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let dir = setting_or("QD_MACHINE_DIR", "/run/qd-node");
    let client = machine_client(Path::new(&dir))?;
    let ca = std::fs::read(Path::new(&dir).join("ca.crt")).map_err(|e| format!("ca.crt: {e}"))?;
    let core = core_from_env(client.clone())?;
    // TRINO_TIER `auto` (the default) follows the installation's Trino
    // workers, as the coordinator's tiers.sh does: TRINO_WORKERS, or the
    // core's live machines of role trino-worker (none without an answer).
    // The agent brings the runner up again when a machine joins or is
    // retired (the other machines' names change), so it is counted again.
    let tier = match setting_or("TRINO_TIER", "auto").trim() {
        "" => "auto".to_string(),
        t => t.to_string(),
    };
    let workers = match setting_or("TRINO_WORKERS", "").trim() {
        "" if tier == "auto" => workers_from(&core).await,
        "" => 0,
        n => n
            .parse()
            .map_err(|_| "TRINO_WORKERS: a number".to_string())?,
    };
    let concurrency = match setting_or("RUNNER_CONCURRENCY", "").trim() {
        "" => runner_concurrency(&tier, workers)?,
        n => n
            .parse()
            .map_err(|_| "RUNNER_CONCURRENCY: a number".to_string())?,
    };
    let pools = pools_for(&tier, workers)?;
    tracing::info!(%tier, workers, concurrency, rules = pools.pools[0].size, "sized");
    let engine = TrinoEngine::new(
        core.clone(),
        ClientTrino(TrinoClient::new(&setting("TRINO_URL")?, Some(&ca))?),
        &setting("TRINO_VERSION")?,
        concurrency,
    )
    // A cut's statements side by side share the rules pool's R slots: as
    // many rule statements as Trino's `rules` group runs at once.
    .with_statements(pools.pools[0].size)
    .with_resolver(Arc::new(UdpResolver::from_system()));
    let mut registry = prometheus_client::registry::Registry::default();
    let metrics = RunnerMetrics::register(&engine.descriptor(), &mut registry);
    serve_metrics("engine-trino", registry, Path::new(&dir));
    let orchestrator =
        HttpOrchestrator::new(client, &setting("ORCHESTRATOR_URL")?).with_token(Arc::new(core));
    let name = setting_or("RUNNER_NAME", &setting_or("HOSTNAME", "runner"));
    let runner = Runner::new(
        engine,
        orchestrator,
        engine_trino_service::guard::from_env()?,
        &name,
    )
    .with_metrics(metrics);
    while let Err(e) = runner.register().await {
        tracing::warn!(error = %e, "registration refused or unreachable; again in 10 s");
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    // The pools go before the first claim, so the rule kinds are admitted
    // by the tier's R from the start; the same pools again at every start.
    while let Err(e) = runner.send_pools(&pools).await {
        tracing::warn!(error = %e, "pools refused or unreachable; again in 10 s");
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    tracing::info!("registered and pools sent; claiming runs");
    loop {
        match runner.claim_once().await {
            Ok(Some(_)) => {}
            Ok(None) => tokio::time::sleep(Duration::from_secs(2)).await,
            Err(e) => {
                tracing::warn!(error = %e, "claim failed; again in 10 s");
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
    }
}

/// The core's Trino workers, asked a few times (the core may still be
/// starting with the master); none without an answer.
async fn workers_from(core: &engine_trino_service::HttpCore) -> u32 {
    let Ok(url) = setting("CORE_URL") else {
        return 0;
    };
    for _ in 0..6 {
        if let Some(n) = core.trino_workers(&url).await {
            return n;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    tracing::warn!("the core's machines could not be read: sized for one node");
    0
}
