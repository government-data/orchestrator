//! A module's folders and flows (quality decision 0118): declared by key,
//! made, kept, retired (disabled with history, deleted without, kept while
//! open) and made again; a chain names its flow and labels, shown and
//! filtered on with its runs; people see who owns a flow and what it waits
//! for, and cannot run it by hand.

mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use common::core_token::CoreKey;
use common::harness;
use common::people::{call, people_app};
use orchestrator_postgres::RunFilter;
use orchestrator_server::{
    chains_router, EnginePort, PortState, Scheduler, CLIENT_CERT_INFO, MANAGE_FLOWS,
    MANAGE_SCHEDULES, RUN_WORKFLOW, VIEW_FLOWS,
};
use serde_json::{json, Value};
use tower::ServiceExt;

const CORE: &str = "Subject%3D%22O%3Dqd%2COU%3Dapp%2CCN%3Dmaster%22%3BSerialNumber%3D%221%22";

struct Core {
    app: axum::Router,
    key: CoreKey,
    clock: orchestrator_server::FixedClock,
}

fn core(h: &common::Harness) -> Core {
    let key = CoreKey::new();
    let app = chains_router(Arc::new(PortState {
        port: EnginePort::new(h.store.clone(), h.clock.clone()),
        auth: Arc::new(key.caller(h.clock.clone())),
    }));
    Core {
        app,
        key,
        clock: h.clock.clone(),
    }
}

async fn send(c: &Core, method: Method, path: &str, body: &Value) -> (StatusCode, Value) {
    let token = c.key.core_token(&c.clock);
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header(CLIENT_CERT_INFO, CORE)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = c.app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn declaration(datasets: &[&str]) -> Value {
    let mut flows = vec![json!({"key": "listing:erp", "folder": "source:erp",
                                "name": "listado de la fuente"})];
    for d in datasets {
        let waits: Vec<&str> = if *d == "clients" {
            vec!["dataset:advisors"]
        } else {
            vec![]
        };
        flows.push(
            json!({"key": format!("dataset:{d}"), "folder": "source:erp", "name": d,
                          "waits_for": waits}),
        );
    }
    json!({
        "owner": "quality", "engine": "fake-engine", "line": "-", "timeout_secs": 3600,
        "folders": [{"key": "source:erp", "name": "Calidad · erp"},
                    {"key": "platform", "name": "Calidad · plataforma"}],
        "flows": flows,
    })
}

async fn declare(c: &Core, datasets: &[&str]) -> Value {
    let (status, done) = send(
        c,
        Method::PUT,
        "/internal/module-flows",
        &declaration(datasets),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{done}");
    done
}

fn chain(job: &str, flow: &str, labels: Value) -> Value {
    json!({
        "job_id": job,
        "steps": [{"kind": "extract", "parameters": {"dataset": "clients", "cut": "2026-11-25"}}],
        "flow": {"owner": "quality", "key": flow},
        "labels": labels,
    })
}

fn filter(label: Option<(&str, &str)>) -> RunFilter {
    RunFilter {
        label: label.map(|(n, v)| (n.into(), v.into())),
        limit: 50,
        ..RunFilter::default()
    }
}

/// Declares advisors and clients, starts a chain on clients and queues its
/// first run: the clients' flow's id.
async fn declared_with_a_chain(h: &common::Harness, c: &Core) -> String {
    let done = declare(c, &["advisors", "clients"]).await;
    assert_eq!(
        (done["made"].as_u64(), done["changed"].as_u64()),
        (Some(3), Some(0))
    );
    let clients = done["flows"]["dataset:clients"]
        .as_str()
        .unwrap()
        .to_string();
    let again = declare(c, &["advisors", "clients"]).await;
    assert_eq!(
        (again["made"].as_u64(), again["changed"].as_u64()),
        (Some(0), Some(0))
    );
    assert_eq!(
        again["flows"]["dataset:clients"],
        clients.as_str(),
        "the same flow"
    );

    // A chain on the clients' flow, with its labels.
    let labels = json!({"dataset": "clients", "cut": "2026-11-25", "kind": "cut"});
    let (status, started) = send(
        c,
        Method::POST,
        "/internal/chains",
        &chain("job-1", "dataset:clients", labels.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{started}");
    let (status, why) = send(
        c,
        Method::POST,
        "/internal/chains",
        &chain("job-2", "dataset:nope", json!({})),
    )
    .await;
    assert_eq!(
        (status, why["error"].as_str()),
        (StatusCode::CONFLICT, Some("unknown_flow"))
    );
    let (status, _) = send(
        c,
        Method::POST,
        "/internal/chains",
        &chain("job-3", "dataset:clients", json!({"Bad": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "a label's name");
    Scheduler::new(h.store.clone(), h.clock.clone())
        .tick()
        .await
        .unwrap();
    clients
}

#[tokio::test]
async fn a_modules_chain_carries_its_labels_and_people_see_its_owner() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    let clients = declared_with_a_chain(&h, &c).await;
    let labels = json!({"dataset": "clients", "cut": "2026-11-25", "kind": "cut"});
    let page = h
        .store
        .runs_page(&filter(Some(("cut", "2026-11-25"))))
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].flow_id, clients);
    assert_eq!(page.rows[0].labels, labels);
    let none = h
        .store
        .runs_page(&filter(Some(("dataset", "advisors"))))
        .await
        .unwrap();
    assert_eq!(none.total, 0);

    // People see the owner and what it waits for, and cannot run it.
    let (app, person) = people_app(&h);
    person.holds(&[VIEW_FLOWS, RUN_WORKFLOW]);
    let (_, flow) = call(
        &app,
        Method::GET,
        &format!("/api/v1/flows/{clients}"),
        true,
        Value::Null,
    )
    .await;
    assert_eq!(flow["owner"], "quality");
    assert_eq!(flow["waits_for"][0]["name"], "advisors");
    let (status, answer) = call(
        &app,
        Method::POST,
        &format!("/api/v1/flows/{clients}/runs"),
        true,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "its module starts its runs");
    assert_eq!(answer["error"], "module_task");
}

#[tokio::test]
async fn a_modules_flows_are_retired_kept_while_open_and_made_again() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    let clients = declared_with_a_chain(&h, &c).await;

    // Not declared: clients is kept while its chain is open, advisors
    // (never run) is deleted.
    let done = declare(&c, &[]).await;
    assert_eq!(
        (done["deleted"].as_u64(), done["kept_open"].as_u64()),
        (Some(1), Some(1))
    );
    sqlx::query("UPDATE runs SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE chains SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    let done = declare(&c, &[]).await;
    assert_eq!(done["retired"].as_u64(), Some(1), "{done}");
    assert!(
        !h.store.flow(&clients).await.unwrap().unwrap().enabled,
        "kept, disabled"
    );

    // Declared again: the same flow, enabled, its runs still there.
    let done = declare(&c, &["clients"]).await;
    assert_eq!(done["flows"]["dataset:clients"], clients.as_str());
    assert!(h.store.flow(&clients).await.unwrap().unwrap().enabled);
    assert_eq!(h.store.runs_page(&filter(None)).await.unwrap().total, 1);

    // A source gone: its folder goes once it has no flow left.
    let gone = json!({"owner": "quality", "engine": "fake-engine", "line": "-",
                      "timeout_secs": 3600, "folders": [], "flows": []});
    send(&c, Method::PUT, "/internal/module-flows", &gone).await;
    let names: Vec<String> = h
        .store
        .folders()
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.name)
        .collect();
    assert_eq!(
        names,
        vec!["Calidad · erp".to_string()],
        "kept: its retired flow has runs"
    );
}

#[tokio::test]
async fn a_forgotten_folder_goes_with_its_history_once_nothing_is_open_or_declared() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    declared_with_a_chain(&h, &c).await;
    let forget = |keys: &[&str]| json!({"owner": "quality", "folders": keys});

    // Still declared (its chain finished): never deleted.
    sqlx::query("UPDATE runs SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE chains SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    let (status, done) = send(
        &c,
        Method::POST,
        "/internal/module-flows/forget",
        &forget(&["source:erp"]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{done}");
    assert_eq!(done["declared"], json!(["source:erp"]), "{done}");

    // The source deleted: not declared, a chain still open → kept.
    let labels = json!({"dataset": "clients", "cut": "2026-11-26", "kind": "cut"});
    let (status, started) = send(
        &c,
        Method::POST,
        "/internal/chains",
        &chain("j-open", "dataset:clients", labels),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{started}");
    let gone = json!({"owner": "quality", "engine": "fake-engine", "line": "-",
                      "timeout_secs": 3600, "folders": [], "flows": []});
    send(&c, Method::PUT, "/internal/module-flows", &gone).await;
    let (_, done) = send(
        &c,
        Method::POST,
        "/internal/module-flows/forget",
        &forget(&["source:erp"]),
    )
    .await;
    assert_eq!(done["kept_open"], json!(["source:erp"]), "{done}");

    // Finished: the folder goes with its flows and runs; a key never
    // there is forgotten too.
    sqlx::query("UPDATE runs SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE chains SET state = 'succeeded', finished_at = now()")
        .execute(h.store.pool())
        .await
        .unwrap();
    send(&c, Method::PUT, "/internal/module-flows", &gone).await;
    let (_, done) = send(
        &c,
        Method::POST,
        "/internal/module-flows/forget",
        &forget(&["source:erp", "source:never"]),
    )
    .await;
    assert_eq!(
        done["forgotten"],
        json!(["source:erp", "source:never"]),
        "{done}"
    );
    assert!(h.store.folders().await.unwrap().is_empty());
    assert_eq!(h.store.runs_page(&filter(None)).await.unwrap().total, 0);

    // Another owner's or a bad body: refused.
    let (status, _) = send(
        &c,
        Method::POST,
        "/internal/module-flows/forget",
        &json!({"owner": "Quality!", "folders": ["x"]}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn a_declaration_taking_a_persons_folder_name_is_refused() {
    let h = harness().await;
    h.store.create_folder("Calidad · erp").await.unwrap();
    let c = core(&h);
    let (status, why) = send(
        &c,
        Method::PUT,
        "/internal/module-flows",
        &declaration(&["a"]),
    )
    .await;
    assert_eq!(
        (status, why["error"].as_str()),
        (StatusCode::CONFLICT, Some("name_taken"))
    );
    let mut bad = declaration(&["a"]);
    bad["flows"][0]["folder"] = json!("source:other");
    let (status, _) = send(&c, Method::PUT, "/internal/module-flows", &bad).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// Two sources' processes and the platform's, each guarded by
/// `quality:ViewSources` on its source (every source for the platform's),
/// and an unguarded one; a chain on each source's table.
async fn guarded(h: &common::Harness, c: &Core) -> (String, String) {
    let view = |resource: &str| json!({"action": "quality:ViewSources", "resource": resource});
    let body = json!({
        "owner": "quality", "engine": "fake-engine", "line": "-", "timeout_secs": 3600,
        "folders": [
            {"key": "source:erp", "name": "Calidad · erp", "permission": view("source/erp")},
            {"key": "source:crm", "name": "Calidad · crm", "permission": view("source/crm")},
            {"key": "platform", "name": "Calidad · plataforma", "permission": view("source/*")},
            {"key": "open", "name": "Calidad · abierta"},
        ],
        "flows": [
            {"key": "dataset:sales", "folder": "source:erp", "name": "sales"},
            {"key": "dataset:leads", "folder": "source:crm", "name": "leads"},
            {"key": "platform:install", "folder": "platform", "name": "instalación de gold"},
            {"key": "open:x", "folder": "open", "name": "x"},
        ],
    });
    let (status, done) = send(c, Method::PUT, "/internal/module-flows", &body).await;
    assert_eq!(status, StatusCode::OK, "{done}");
    for (job, flow, dataset) in [
        ("j-1", "dataset:sales", "sales"),
        ("j-2", "dataset:leads", "leads"),
    ] {
        let labels = json!({"dataset": dataset, "kind": "cut"});
        let (status, started) = send(
            c,
            Method::POST,
            "/internal/chains",
            &chain(job, flow, labels),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{started}");
    }
    Scheduler::new(h.store.clone(), h.clock.clone())
        .tick()
        .await
        .unwrap();
    let id = |k: &str| done["flows"][k].as_str().unwrap().to_string();
    (id("dataset:sales"), id("dataset:leads"))
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    call(app, Method::GET, uri, true, Value::Null).await
}

fn names(list: &Value, key: &str) -> Vec<String> {
    let mut out: Vec<String> = list[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| {
            i["name"]
                .as_str()
                .unwrap_or_else(|| i["flow_name"].as_str().unwrap())
                .to_string()
        })
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn a_guarded_process_is_seen_only_by_whoever_holds_its_permission() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    let (sales, leads) = guarded(&h, &c).await;
    let (app, person) = people_app(&h);
    person.holds(&[VIEW_FLOWS, RUN_WORKFLOW, MANAGE_FLOWS, MANAGE_SCHEDULES]);
    person.allows_on("quality:ViewSources", &["source/erp"], false);

    let (_, folders) = get(&app, "/api/v1/folders").await;
    assert_eq!(
        names(&folders, "folders"),
        ["Calidad · abierta", "Calidad · erp"]
    );
    let (_, flows) = get(&app, "/api/v1/flows").await;
    assert_eq!(names(&flows, "flows"), ["sales", "x"]);
    let leads_folder = h.store.flow(&leads).await.unwrap().unwrap().folder_id;
    let (status, _) = get(&app, &format!("/api/v1/flows?folder={leads_folder}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = get(&app, &format!("/api/v1/flows/{leads}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "as if it did not exist");
    let (status, _) = get(&app, &format!("/api/v1/flows/{sales}")).await;
    assert_eq!(status, StatusCode::OK);

    let (_, runs) = get(&app, "/api/v1/runs").await;
    assert_eq!(
        (runs["total"].as_u64(), names(&runs, "runs")),
        (Some(1), vec!["sales".to_string()])
    );
    let (_, by_label) = get(&app, "/api/v1/runs?label=dataset:leads").await;
    assert_eq!(by_label["total"].as_u64(), Some(0));
    let all = h.store.runs_page(&filter(None)).await.unwrap();
    let run_of = |flow: &str| {
        all.rows
            .iter()
            .find(|r| r.flow_id == flow)
            .unwrap()
            .id
            .clone()
    };
    let (hidden, seen) = (run_of(&leads), run_of(&sales));
    for uri in [
        format!("/api/v1/runs/{hidden}"),
        format!("/api/v1/runs/{hidden}/logs"),
        format!("/api/v1/flows/{leads}/schedules"),
    ] {
        let (status, _) = get(&app, &uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
    }
    let (status, run) = get(&app, &format!("/api/v1/runs/{seen}")).await;
    assert_eq!(
        (status, run["owner"].as_str()),
        (StatusCode::OK, Some("quality"))
    );

    // Writes: hidden is not found; a module's flow is its module's.
    for (method, uri, want, code) in [
        (
            Method::POST,
            format!("/api/v1/runs/{hidden}/cancel"),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            Method::POST,
            format!("/api/v1/runs/{seen}/cancel"),
            StatusCode::CONFLICT,
            "module_task",
        ),
        (
            Method::PUT,
            format!("/api/v1/flows/{leads}/pause"),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            Method::PUT,
            format!("/api/v1/flows/{sales}/pause"),
            StatusCode::CONFLICT,
            "module_task",
        ),
    ] {
        let (status, answer) = call(&app, method, &uri, true, json!({})).await;
        assert_eq!(
            (status, answer["error"].as_str()),
            (want, Some(code)),
            "{uri}"
        );
        assert!(
            answer["message"].as_str().is_some_and(|m| !m.is_empty()),
            "{uri}"
        );
    }

    // Every source: the platform's too; the `admin` role: everything.
    person.allows_on("quality:ViewSources", &["source/*"], false);
    let (_, folders) = get(&app, "/api/v1/folders").await;
    assert_eq!(folders["folders"].as_array().unwrap().len(), 4);
    person.allows_on("quality:Other", &[], true);
    let (_, runs) = get(&app, "/api/v1/runs").await;
    assert_eq!(runs["total"].as_u64(), Some(2));
    // Nothing held on quality's resources: only the unguarded process.
    person.allows_on("quality:Other", &["*"], false);
    let (_, folders) = get(&app, "/api/v1/folders").await;
    assert_eq!(names(&folders, "folders"), ["Calidad · abierta"]);
}

/// What a page may offer (`may`): a person's flow by the person's
/// actions; a module's flow and the core's never run nor paused by hand.
#[tokio::test]
async fn a_flow_says_what_the_person_may_do_with_it() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    let (sales, _) = guarded(&h, &c).await;
    let mine = h.flow("mine").await;
    let core_flow = h.flow("chains").await;
    h.store.set_core_flow(&core_flow.id).await.unwrap();
    let (app, person) = people_app(&h);
    person.holds(&[VIEW_FLOWS]);
    person.allows_on("quality:ViewSources", &["source/*"], false);
    let may = |flow: &Value| flow["may"].clone();
    let (_, flow) = get(&app, &format!("/api/v1/flows/{}", mine.id)).await;
    assert_eq!(
        may(&flow),
        json!({"run": false, "cancel": false, "pause": false})
    );
    person.holds(&[VIEW_FLOWS, RUN_WORKFLOW, MANAGE_FLOWS]);
    let (_, flow) = get(&app, &format!("/api/v1/flows/{}", mine.id)).await;
    assert_eq!(
        (may(&flow), flow["core"].clone()),
        (
            json!({"run": true, "cancel": true, "pause": true}),
            json!(false)
        )
    );
    let (_, flow) = get(&app, &format!("/api/v1/flows/{sales}")).await;
    assert_eq!(
        may(&flow),
        json!({"run": false, "cancel": false, "pause": false})
    );
    let (_, list) = get(&app, "/api/v1/flows").await;
    let core_row = list["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["id"] == core_flow.id.as_str())
        .unwrap()
        .clone();
    assert_eq!(
        (may(&core_row), core_row["core"].clone()),
        (
            json!({"run": false, "cancel": true, "pause": false}),
            json!(true)
        )
    );
    let (status, answer) = call(
        &app,
        Method::PUT,
        &format!("/api/v1/flows/{}/pause", core_flow.id),
        true,
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "the core keeps its flow");
    assert_eq!(answer["error"], "core_task");
}

/// A folder no longer declared but kept for its flows' runs, which named no
/// permission, takes the declaration's broadest one (every source).
#[tokio::test]
async fn a_retired_folder_without_permission_takes_the_broadest() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    guarded(&h, &c).await;
    let (status, started) = send(
        &c,
        Method::POST,
        "/internal/chains",
        &chain("j-3", "open:x", json!({"kind": "cut"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{started}");
    let view = |resource: &str| json!({"action": "quality:ViewSources", "resource": resource});
    let body = json!({
        "owner": "quality", "engine": "fake-engine", "line": "-", "timeout_secs": 3600,
        "folders": [
            {"key": "source:erp", "name": "Calidad · erp", "permission": view("source/erp")},
            {"key": "platform", "name": "Calidad · plataforma", "permission": view("source/*")},
        ],
        "flows": [
            {"key": "dataset:sales", "folder": "source:erp", "name": "sales"},
            {"key": "platform:install", "folder": "platform", "name": "instalación de gold"},
        ],
    });
    let (status, done) = send(&c, Method::PUT, "/internal/module-flows", &body).await;
    assert_eq!(status, StatusCode::OK, "{done}");
    let folders = h.store.folders().await.unwrap();
    let open = folders
        .iter()
        .find(|f| f.name == "Calidad · abierta")
        .expect("kept for its flow's run");
    let guard = h
        .store
        .guards()
        .await
        .unwrap()
        .into_iter()
        .find_map(|g| match g {
            orchestrator_postgres::Guard::Folder { id, permission } if id == open.id => {
                Some(permission)
            }
            _ => None,
        });
    assert_eq!(
        guard.map(|p| (p.action, p.resource)),
        Some(("quality:ViewSources".to_owned(), "source/*".to_owned()))
    );
    let (app, person) = people_app(&h);
    person.holds(&[VIEW_FLOWS]);
    person.allows_on("quality:ViewSources", &["source/erp"], false);
    let (_, folders) = get(&app, "/api/v1/folders").await;
    assert_eq!(names(&folders, "folders"), ["Calidad · erp"]);
}

#[tokio::test]
async fn a_module_forgets_its_setups_over_http() {
    let h = harness().await;
    h.register().await;
    let c = core(&h);
    sqlx::query("INSERT INTO setups (key, fingerprint, done_at) VALUES ('dataset:a', 'f', now())")
        .execute(h.store.pool())
        .await
        .unwrap();
    let body = json!({"setups": [
        {"key": "dataset:a", "before": "2999-01-01T00:00:00Z"},
        {"key": "source:gone", "before": "2999-01-01T00:00:00Z"}]});
    let (status, done) = send(&c, Method::POST, "/internal/setups/forget", &body).await;
    assert_eq!(status, StatusCode::OK, "{done}");
    assert_eq!(
        done["forgotten"],
        json!(["dataset:a", "source:gone"]),
        "{done}"
    );
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM setups")
        .fetch_one(h.store.pool())
        .await
        .unwrap();
    assert_eq!(left, 0);
    let bad = json!({"setups": [{"key": "", "before": "2999-01-01T00:00:00Z"}]});
    let (status, _) = send(&c, Method::POST, "/internal/setups/forget", &bad).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}
