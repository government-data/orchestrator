//! The server binary's wiring (decision 0011, steps 7 and 8): the
//! migrations, then on one listener
//!
//! - the engine port and the core's calls (the drain, the removal and,
//!   with a flow for the core's chains, `POST /internal/chains` from the
//!   core's machine alone) on the module's route of the `internal` entry
//!   point, served both at `/internal/…` and under the
//!   route prefix `/modules/orchestrator` (quality-sdk decision 0002), so
//!   they answer whether or not Traefik strips it;
//! - the people's API under the web route (`/orchestrator/api/v1/…`),
//!   which Traefik passes as is, beside the web's sign-in
//!   (`/orchestrator/auth/…`) and its built files (every other path of
//!   the route, step 17);
//!
//! and beside them the scheduler (keeping and firing the core's schedules
//! when that flow is set), the outbox sender, the watch of
//! `core.iam.changed` and the metrics file. The engine port and the
//! people's API are not reachable from each other's entry point: the web
//! route passes only `/orchestrator/…`.
//!
//! On shutdown the listener stops taking calls and ends those in flight,
//! then the loops stop; each of their steps can run again after a crash.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use orchestrator_postgres::PgStore;
use tokio::task::JoinSet;

use crate::{
    chains_router, core_router, counted, notices, people_router, router, send_outbox,
    watch_iam_changes, web_router, CachedActions, Clock, CoreCaller, CoreEvents, CoreToken,
    EnginePort, Expected, HttpCoreSchedules, HttpEffectiveActions, HttpEvents, HttpMachineList,
    HttpModuleList, InternalCaller, JwksKeys, Metrics, OidcPeople, People, PeopleClient,
    PeopleState, PortState, Scheduler, Settings, SystemClock, TraefikMachine, Web, WebFiles,
    ORCHESTRATOR_MODULE,
};

/// The web route people reach the orchestrator by (its manifest's
/// `route.path`).
pub const WEB_ROUTE: &str = "/orchestrator";

/// The module's route prefix on the `internal` entry point.
pub const INTERNAL_ROUTE: &str = "/modules/orchestrator";

/// How often the scheduler ticks and the outbox is sent.
#[derive(Debug, Clone, Copy)]
pub struct Every {
    pub tick: Duration,
    pub outbox: Duration,
    /// After the core did not answer a read of `core.iam.changed`.
    pub iam_retry: Duration,
    /// Between two rounds of the notifications (core decision 0113).
    pub notices: Duration,
}

impl Default for Every {
    fn default() -> Self {
        Self {
            tick: Duration::from_secs(10),
            outbox: Duration::from_secs(5),
            iam_retry: Duration::from_secs(10),
            notices: Duration::from_secs(5),
        }
    }
}

/// Runs the server until `shutdown` completes. `http` reaches the core
/// and its provider (with the machine's certificate in production).
pub async fn serve(
    settings: Settings,
    http: reqwest::Client,
    every: Every,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), String> {
    let pool = orchestrator_postgres::connect(settings.database.clone(), 10)
        .await
        .map_err(|e| format!("the database: {e}"))?;
    orchestrator_postgres::migrate(&pool)
        .await
        .map_err(|e| format!("the migrations: {e}"))?;
    let store = PgStore::new(pool);
    let metrics = metrics();
    let token = Arc::new(CoreToken::new(
        http.clone(),
        &settings.issuer,
        settings.machine_client.clone(),
    ));
    let base = settings.core_base.as_str();
    let actions = Arc::new(CachedActions::new(
        HttpEffectiveActions::new(http.clone(), base, Arc::clone(&token)),
        SystemClock,
    ));
    let events: Arc<dyn CoreEvents> =
        Arc::new(HttpEvents::new(http.clone(), base, Arc::clone(&token)));
    let people = people(&http, &settings, actions.clone());
    let port = EnginePort::new(store.clone(), SystemClock)
        .with_machines(Arc::new(HttpMachineList::new(
            http.clone(),
            base,
            Arc::clone(&token),
        )))
        .with_sealer(Arc::new(settings.sealer))
        .with_metrics(Arc::clone(&metrics));
    let bell: Arc<dyn notices::Bell> = Arc::new(notices::HttpBell::new(
        http.clone(),
        base,
        Arc::clone(&token),
    ));
    let modules = HttpModuleList::new(http.clone(), base, Arc::clone(&token));
    // The schedules are the quality module's (core decision 0107).
    let schedules = HttpCoreSchedules::new(http.clone(), &settings.quality_base, token);
    let scheduler = Scheduler::new(store.clone(), SystemClock)
        .with_modules(Arc::new(modules))
        .with_core_schedules(Arc::new(schedules))
        .with_metrics(Arc::clone(&metrics));
    core_flow_at_start(&store, settings.core_flow.as_deref()).await?;
    let engines = InternalCaller::new(
        JwksKeys::new(http.clone(), &settings.issuer),
        expected(&settings.issuer, ORCHESTRATOR_MODULE),
        SystemClock,
    );
    let core = CoreCaller::new(
        JwksKeys::new(http.clone(), &settings.issuer),
        expected(&settings.issuer, ORCHESTRATOR_MODULE),
        SystemClock,
    );
    let web = Web {
        client: Arc::new(PeopleClient {
            http: http.clone(),
            issuer: settings.issuer.clone(),
            id: settings.people_client.clone(),
            secret: settings.people_secret.clone(),
        }),
        files: WebFiles::new(settings.web_dir.clone()),
    };
    let app = app(
        &port,
        Arc::new(engines),
        Arc::new(core),
        people,
        web,
        metrics,
    );

    let mut loops = JoinSet::new();
    loops.spawn(ticks(scheduler, every.tick));
    loops.spawn(notices::spawn_notices(store.clone(), bell, every.notices));
    loops.spawn(outbox(store, Arc::clone(&events), every.outbox));
    loops.spawn(watch_iam_changes(events, actions, every.iam_retry));
    let listener = tokio::net::TcpListener::bind(settings.listen)
        .await
        .map_err(|e| format!("{}: {e}", settings.listen))?;
    tracing::info!(listen = %settings.listen, "the orchestrator serves");
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|e| e.to_string());
    loops.shutdown().await;
    tracing::info!("the orchestrator stopped");
    served
}

/// Writes `ORCHESTRATOR_CORE_FLOW`, when set, as the core's flow (ruling
/// 97: the core makes its flow through `/internal/core-flow`; the setting
/// stays for installations that set it by hand).
async fn core_flow_at_start(store: &PgStore, flow: Option<&str>) -> Result<(), String> {
    if let Some(flow) = flow {
        store
            .set_core_flow(flow)
            .await
            .map_err(|e| format!("ORCHESTRATOR_CORE_FLOW: {e}"))?;
    } else if store
        .core_flow()
        .await
        .map_err(|e| e.to_string())?
        .is_none()
    {
        tracing::warn!("no flow for the core's chains yet: its schedules and chains wait");
    }
    Ok(())
}

/// The metrics, served on their port when `QD_METRICS_ADDR` names one.
fn metrics() -> Arc<Metrics> {
    let mut registry = prometheus_client::registry::Registry::default();
    let metrics = Metrics::register(&mut registry);
    crate::serve_metrics(registry);
    metrics
}

/// What a valid token of `audience` from the provider `issuer` says.
fn expected(issuer: &str, audience: &str) -> Expected {
    Expected {
        issuer: issuer.into(),
        audience: audience.into(),
    }
}

/// The people's check: a person's token of the people's client, and the
/// actions the core says they hold, cached.
fn people(
    http: &reqwest::Client,
    settings: &Settings,
    actions: Arc<dyn crate::EffectiveActions>,
) -> People {
    let tokens = OidcPeople::new(
        JwksKeys::new(http.clone(), &settings.issuer),
        expected(&settings.issuer, &settings.people_client),
        SystemClock,
    );
    People::new(Arc::new(tokens), actions)
}

/// Every route on one router: the engine port (`engines` reads the
/// machine by its certificate, and the engine module from its token when
/// one is sent), the core's calls (the machine
/// alone; a chain, `core` reads the core's machine and its own token) and
/// the web route, counted by route template.
fn app<C: Clock + Clone>(
    port: &EnginePort<C>,
    engines: Arc<dyn crate::Authenticate>,
    core: Arc<dyn crate::Authenticate>,
    people: People,
    web: Web,
    metrics: Arc<Metrics>,
) -> Router {
    let engine_state = Arc::new(PortState {
        port: port.clone(),
        auth: engines,
    });
    let core_state = Arc::new(PortState {
        port: port.clone(),
        auth: Arc::new(TraefikMachine),
    });
    let chains_state = Arc::new(PortState {
        port: port.clone(),
        auth: core,
    });
    let internal = router(engine_state)
        .merge(core_router(core_state))
        .merge(chains_router(chains_state));
    let people = people_router(Arc::new(PeopleState {
        port: port.clone(),
        people,
    }));
    let app = Router::new()
        .merge(internal.clone())
        .nest(INTERNAL_ROUTE, internal)
        .merge(web_router(people, web));
    // Outermost: every request in its id's span (crate::request_id).
    counted(app, metrics).layer(axum::middleware::from_fn(
        crate::request_id::request_context,
    ))
}

async fn ticks<C: Clock + Clone>(scheduler: Scheduler<C>, every: Duration) {
    let mut interval = tokio::time::interval(every);
    loop {
        interval.tick().await;
        if let Err(e) = scheduler.tick().await {
            tracing::error!(error = %e, "the scheduler's tick failed; again at the next");
        }
    }
}

async fn outbox(store: PgStore, events: Arc<dyn CoreEvents>, every: Duration) {
    let mut interval = tokio::time::interval(every);
    loop {
        interval.tick().await;
        match send_outbox(&store, &*events, SystemClock.now()).await {
            // Sent is routine (DEBUG); a refusal is not (sdk decision 0027).
            Ok(done) if done.refused > 0 => {
                tracing::warn!(
                    sent = done.sent,
                    refused = done.refused,
                    "events refused by the core"
                );
            }
            Ok(done) if done.sent > 0 => {
                tracing::debug!(sent = done.sent, "events sent");
            }
            Ok(_) => {}
            Err(e) => tracing::error!(error = %e, "the outbox was not read; again later"),
        }
    }
}

/// Completes on SIGTERM (Docker's stop) or Ctrl-C.
pub async fn stop_signal() {
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                tracing::warn!("no SIGTERM handler: {e}");
                std::future::pending::<()>().await;
            }
        }
    };
    tokio::select! {
        () = term => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    tracing::info!("stopping: calls in flight end first");
}
