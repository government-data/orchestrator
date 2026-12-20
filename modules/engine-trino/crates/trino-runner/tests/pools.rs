//! engine-trino's `rules` pool (core decision 0090, point 6.3): its kinds
//! are those run as the `rules` user, its size the tier's `R` as the
//! coordinator's `tiers.sh` renders it, and the fake orchestrator takes it
//! from the runner, again after a restart.

mod common;

use std::time::Duration;

use common::{FakeCore, FakeTrino};
use engine_runner::contract::FakeOrchestrator;
use engine_runner::{NoGuard, Runner};
use serde_json::json;
use trino_runner::{pools, rules_concurrency, TrinoEngine, KINDS};

const TIERS: &str = include_str!("../../../trino/tiers.sh");

/// Each tier's `rules=N` in `tiers.sh`'s `case`.
fn rendered() -> Vec<(String, u32)> {
    TIERS
        .lines()
        .filter_map(|l| {
            let (tier, rest) = l.trim().split_once(") heap=")?;
            let n = rest.split_once("rules=")?.1.split_once(' ')?.0;
            Some((tier.to_string(), n.parse().ok()?))
        })
        .collect()
}

#[test]
fn every_tier_sizes_the_pool_as_tiers_sh_renders_r() {
    let tiers = rendered();
    assert_eq!(tiers.len(), 4, "xs, s, m and l");
    for (tier, r) in tiers {
        assert_eq!(rules_concurrency(&tier), Ok(r), "tier {tier}");
        assert_eq!(pools(&tier).unwrap().pools[0].size, r);
    }
    assert!(pools("xl").is_err());
}

#[test]
fn the_rules_pool_holds_the_kinds_run_as_the_rules_user_fair_by_dataset() {
    let p = pools("s").unwrap();
    assert_eq!(p.pools.len(), 1);
    let rules = &p.pools[0];
    assert_eq!(rules.name, "rules");
    assert_eq!(rules.fair_by.as_deref(), Some("dataset"));
    assert_eq!(
        rules.kinds,
        [
            "evaluate",
            "backfill",
            "rule_test",
            "retract",
            "slas",
            "campaign_progress",
            "dataset_dashboard"
        ]
    );
    assert!(rules.kinds.iter().all(|k| KINDS.contains(&k.as_str())));
    p.validate().unwrap();
}

#[tokio::test]
async fn a_runner_sends_the_rules_pool_and_sends_it_again_after_a_restart() {
    let fake = FakeOrchestrator::default();
    let runner = || {
        let core = FakeCore::new(json!({}), vec![]);
        let engine = TrinoEngine::new(core, FakeTrino::default(), "484", 2)
            .polling_every(Duration::from_millis(10));
        Runner::new(engine, fake.clone(), NoGuard, "r")
    };
    let first = runner();
    first.register().await.unwrap();
    first.send_pools(&pools("m").unwrap()).await.unwrap();
    assert_eq!(fake.pools(), Some(pools("m").unwrap()));
    let restarted = runner();
    restarted.register().await.unwrap();
    restarted.send_pools(&pools("m").unwrap()).await.unwrap();
    assert_eq!(fake.pools(), Some(pools("m").unwrap()), "the same pools");
}

/// tiers.sh's `cluster` for `workers`, as the coordinator renders it:
/// (RULES_CONCURRENCY, JOBS_CONCURRENCY, include-coordinator).
fn rendered_cluster(workers: u32, up: u32) -> (u32, u32, String) {
    let script = format!(
        "{TIERS}\nTRINO_TIER=auto TRINO_WORKERS={workers} TRINO_UP={up} TRINO_HEAP=10G; tier; \
         echo \"$RULES_CONCURRENCY $JOBS_CONCURRENCY $TRINO_INCLUDE_COORDINATOR\""
    );
    let out = std::process::Command::new("bash")
        .args(["-c", &script])
        .output()
        .expect("bash");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    let mut f = text.split_whitespace();
    (
        f.next().unwrap().parse().unwrap(),
        f.next().unwrap().parse().unwrap(),
        f.next().unwrap().to_string(),
    )
}

#[test]
fn auto_follows_the_workers_as_tiers_sh_renders_them() {
    use trino_runner::{cluster_jobs, cluster_rules, pools_for, rules_for, runner_concurrency};
    assert_eq!(rules_for("auto", 0), Ok(1), "one node: tier S");
    assert_eq!(runner_concurrency("auto", 0), Ok(1));
    assert_eq!(
        runner_concurrency("s", 3),
        Ok(1),
        "an explicit tier keeps 1"
    );
    for w in [1, 2, 3, 4, 6, 12] {
        let (rules, jobs, include) = rendered_cluster(w, w);
        assert_eq!(rules, cluster_rules(w), "{w} workers");
        assert_eq!(jobs, cluster_jobs(w), "{w} workers");
        assert_eq!(include, "false", "the coordinator only plans");
        assert_eq!(pools_for("auto", w).unwrap().pools[0].size, rules);
        assert_eq!(runner_concurrency("auto", w), Ok(rules + jobs));
    }
    assert_eq!((cluster_rules(3), cluster_jobs(3)), (6, 4));
    assert_eq!((cluster_rules(12), cluster_jobs(12)), (8, 4), "capped");
    let (_, _, include) = rendered_cluster(1, 0);
    assert_eq!(
        include, "true",
        "no worker up yet: the coordinator still runs splits"
    );
    assert!(pools_for("xl", 1).is_err());
}
