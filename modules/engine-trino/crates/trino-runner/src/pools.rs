//! engine-trino's slot pools (core decision 0090, point 6.3: the operator
//! hands out at most `R` rule statements at once, round-robin across
//! datasets). One pool, `rules`: the kinds that run as the job's `rules`
//! user, sized by the tier's `R` (`rules.hardConcurrencyLimit`, the
//! coordinator's `tiers.sh`), taking turns by `dataset`.

use engine_port::{Pools, SlotPool};

use crate::engine::KINDS;
use crate::ports::TrinoUser;

/// The pool of the kinds that run rule statements.
pub const RULES_POOL: &str = "rules";

/// The run parameter whose values take turns in the `rules` pool.
pub const FAIR_BY: &str = "dataset";

/// The tier's `R`: the rule statements Trino's `rules` group runs at once,
/// as the coordinator's `tiers.sh` renders it for `TRINO_TIER`.
pub fn rules_concurrency(tier: &str) -> Result<u32, String> {
    match tier {
        "xs" | "s" => Ok(1),
        "m" | "l" => Ok(2),
        _ => Err(format!("TRINO_TIER: auto, xs, s, m or l, not {tier}")),
    }
}

/// `R` of a coordinator of `workers` (1 or more) Trino workers, as
/// `tiers.sh`'s `cluster` renders it: 2 per worker, at most 8.
#[must_use]
pub fn cluster_rules(workers: u32) -> u32 {
    workers.saturating_mul(2).min(8)
}

/// The extract and read jobs Trino runs at once beside the rule
/// statements, as `tiers.sh`'s `cluster` renders it: one more than the
/// workers, at most 4.
#[must_use]
pub fn cluster_jobs(workers: u32) -> u32 {
    workers.saturating_add(1).min(4)
}

/// `R` for `tier`, `auto` following `workers` (none: tier S).
pub fn rules_for(tier: &str, workers: u32) -> Result<u32, String> {
    match tier {
        "auto" if workers > 0 => Ok(cluster_rules(workers)),
        "auto" => rules_concurrency("s"),
        t => rules_concurrency(t),
    }
}

/// How many runs the runner takes at once when `RUNNER_CONCURRENCY` is not
/// set: one on one node (an explicit tier, or `auto` without workers); with
/// workers the rules pool plus the extract jobs, so a cut's extract does not
/// wait behind the rule statements.
pub fn runner_concurrency(tier: &str, workers: u32) -> Result<u32, String> {
    rules_for(tier, workers)?;
    Ok(if tier == "auto" && workers > 0 {
        cluster_rules(workers) + cluster_jobs(workers)
    } else {
        1
    })
}

/// The kinds whose statements run as the job's `rules` user.
#[must_use]
pub fn rules_kinds() -> Vec<String> {
    KINDS
        .iter()
        .filter(|k| TrinoUser::of_kind(k) == Some(TrinoUser::Rules))
        .map(|k| (*k).to_string())
        .collect()
}

/// The engine's pools for `tier`: the `rules` pool only.
pub fn pools(tier: &str) -> Result<Pools, String> {
    pools_for(tier, 0)
}

/// The engine's pools for `tier`, `auto` sized by `workers`.
pub fn pools_for(tier: &str, workers: u32) -> Result<Pools, String> {
    Ok(Pools {
        pools: vec![SlotPool {
            name: RULES_POOL.to_string(),
            size: rules_for(tier, workers)?,
            kinds: rules_kinds(),
            fair_by: Some(FAIR_BY.to_string()),
        }],
    })
}
