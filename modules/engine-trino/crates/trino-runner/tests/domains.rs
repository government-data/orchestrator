//! A `domains` job (core decision 0097): the runner resolves the domains
//! its read answers through the resolver port and fills their outcome into
//! the job's writes; an unknown domain is never "does not resolve", the
//! writes are skipped when there is no domain, and no domain reaches a log
//! or the report. A fake resolver only: no test asks the network.
//! Synthetic domains only.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common::{bundle, FakeCore, FakeTrino, Script};
use engine_runner::contract::FakeOrchestrator;
use engine_runner::{NoGuard, Runner};
use orchestration_model::RunState;
use serde_json::{json, Value};
use trino_runner::{Lookup, Resolver, TrinoEngine};

type Tested = Runner<TrinoEngine<FakeCore, FakeTrino>, FakeOrchestrator, NoGuard>;

const READ: &str = "SELECT domain FROM cut";
const DELETE: &str = "DELETE FROM d WHERE domain IN (SELECT domain FROM (VALUES {{checked}}) AS r(domain, resolves, reason, checked_at))";
const INSERT: &str = "INSERT INTO d (domain, resolves, reason, checked_at) VALUES {{checked}}";

/// A resolver that answers from a table, and says what it was asked.
#[derive(Default)]
struct FakeDns {
    answers: BTreeMap<&'static str, Lookup>,
    asked: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl Resolver for FakeDns {
    async fn lookup(&self, domain: &str) -> Lookup {
        self.asked.lock().unwrap().push(domain.to_string());
        self.answers
            .get(domain)
            .copied()
            .unwrap_or(Lookup::Unknown("servfail"))
    }
}

fn domains_bundle(kind: &str) -> Value {
    let mut b = bundle(json!([
        {"id": "domains", "sql": READ, "expects": {"kind": "domains", "max_rows": 10}},
        {"id": "earlier_checked", "sql": DELETE, "expects": {"kind": "count", "update_types": ["DELETE"]},
         "lock": "lake.quality_ref.email_domains"},
        {"id": "checked", "sql": INSERT, "expects": {"kind": "count", "update_types": ["INSERT"]},
         "lock": "lake.quality_ref.email_domains"}
    ]));
    b["kind"] = json!(kind);
    b["placeholders"] = json!([{"name": "checked", "type": "domains", "from": {"statement": "domains", "column": "domain"}}]);
    b
}

fn read(domains: &[&str]) -> Script {
    let rows: Vec<Value> = domains.iter().map(|d| json!([d])).collect();
    Script::Table(vec![("domain", "varchar")], Value::Array(rows))
}

fn setup(
    resolver: Option<Arc<dyn Resolver>>,
    domains: &[&str],
    values: &str,
) -> (Tested, FakeOrchestrator, FakeTrino, FakeCore) {
    let core = FakeCore::new(domains_bundle("domains"), vec![]);
    let trino = FakeTrino::default();
    trino.on(READ, vec![read(domains)]);
    trino.on(
        &DELETE.replace("{{checked}}", values),
        vec![Script::Deleted(0)],
    );
    trino.on(
        &INSERT.replace("{{checked}}", values),
        vec![Script::Count(3)],
    );
    let mut engine = TrinoEngine::new(core.clone(), trino.clone(), "484", 1)
        .polling_every(Duration::from_millis(5));
    if let Some(r) = resolver {
        engine = engine.with_resolver(r);
    }
    let fake = FakeOrchestrator::default();
    let runner =
        Runner::new(engine, fake.clone(), NoGuard, "r").renewing_every(Duration::from_millis(50));
    (runner, fake, trino, core)
}

async fn run_one(runner: &Tested) {
    runner.register().await.unwrap();
    let task = runner.claim_once().await.unwrap().expect("claimed");
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn each_domain_is_resolved_and_its_outcome_written_unknown_never_failed() {
    let dns = Arc::new(FakeDns {
        answers: BTreeMap::from([
            ("example.com", Lookup::Resolves("mx")),
            ("example.org", Lookup::DoesNot("nxdomain")),
        ]),
        ..FakeDns::default()
    });
    // A domain answered twice is checked and written once.
    let domains = [
        "example.com",
        "example.invalid",
        "example.net",
        "example.org",
        "example.org",
    ];
    let values = "('example.com', TRUE, 'mx', current_timestamp), \
                  ('example.invalid', FALSE, 'reserved_name', current_timestamp), \
                  ('example.net', CAST(NULL AS BOOLEAN), 'servfail', current_timestamp), \
                  ('example.org', FALSE, 'nxdomain', current_timestamp)";
    let (runner, fake, trino, core) = setup(Some(dns.clone()), &domains, values);
    let run = fake.queue_run("domains", json!({"dataset": "loans", "cut": "2026-10-31"}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.state, RunState::Succeeded, "{r:?}");
    // `.invalid` is never asked (RFC 6761).
    let mut asked = dns.asked.lock().unwrap().clone();
    asked.sort();
    assert_eq!(asked, ["example.com", "example.net", "example.org"]);
    let seen = trino.seen.lock().unwrap();
    let sql: Vec<&str> = seen.runs.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(sql.len(), 3);
    assert!(sql[2].ends_with(values));
    assert!(seen.runs.iter().all(|r| r.1 == "domains-token"));
    assert_eq!(r.counts["domains_checked"], 4);
    assert_eq!(r.counts["domains_resolve"], 1);
    assert_eq!(r.counts["domains_unresolved"], 2);
    assert_eq!(r.counts["domains_unknown"], 1);
    assert!(r
        .logs
        .iter()
        .any(|l| l.line == "domains: 4 checked, 1 resolve, 2 do not, 1 unknown"));
    let report = serde_json::to_string(&core.reports.lock().unwrap()[0].1).unwrap();
    for shown in std::iter::once(report).chain(r.logs.iter().map(|l| l.line.clone())) {
        assert!(!shown.contains("example."), "no domain in {shown}");
    }
}

#[tokio::test]
async fn no_domain_skips_the_writes() {
    let (runner, fake, trino, _) = setup(None, &[], "");
    let run = fake.queue_run("domains", json!({"dataset": "loans", "cut": "2026-10-31"}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.state, RunState::Succeeded, "{r:?}");
    assert_eq!(trino.seen.lock().unwrap().runs.len(), 1);
    assert_eq!(r.counts["statements_skipped"], 2);
    assert_eq!(r.counts["domains_checked"], 0);
}

#[tokio::test]
async fn without_dns_every_domain_asked_is_unknown_and_the_log_says_so() {
    let values = "('example.com', CAST(NULL AS BOOLEAN), 'no_resolver', current_timestamp), \
                  ('example.invalid', FALSE, 'reserved_name', current_timestamp)";
    let (runner, fake, _, _) = setup(None, &["example.com", "example.invalid"], values);
    let run = fake.queue_run("domains", json!({"dataset": "loans", "cut": "2026-10-31"}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.state, RunState::Succeeded, "{r:?}");
    assert_eq!(r.counts["domains_unknown"], 1);
    assert_eq!(r.counts["domains_unresolved"], 1);
    assert!(r.logs.iter().any(|l| l.line.contains("no outbound DNS")));
}

#[tokio::test]
async fn a_domains_read_in_another_kind_runs_nothing() {
    let core = FakeCore::new(domains_bundle("evaluate"), vec![]);
    let trino = FakeTrino::default();
    let engine =
        TrinoEngine::new(core, trino.clone(), "484", 1).polling_every(Duration::from_millis(5));
    let fake = FakeOrchestrator::default();
    let runner =
        Runner::new(engine, fake.clone(), NoGuard, "r").renewing_every(Duration::from_millis(50));
    let run = fake.queue_run("evaluate", json!({"dataset": "loans", "cut": "2026-10-31"}));
    run_one(&runner).await;
    let r = fake.run(&run).unwrap();
    assert_eq!(r.error_class.as_deref(), Some("bundle_invalid"));
    assert!(trino.seen.lock().unwrap().runs.is_empty());
}
