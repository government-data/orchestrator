//! engine-trino's job runner (decision 0011; core decision 0090, point 2
//! and step 20): the core's signed statement bundle and its verification,
//! the check of each answer's shape, the class of Trino's errors, and
//! [`TrinoEngine`], engine-runner's `Engine` that runs a bundle through
//! the [`Core`] and [`Trino`] ports, taking the per-table locks its
//! statements name, and the slot pools it sends.

mod bundle;
mod check;
mod document;
mod domains;
mod engine;
mod locks;
mod mismatch;
mod plan;
mod pools;
mod ports;
mod report;
mod run;
mod steps;
mod tokens;

pub use bundle::{
    bundle_kid, digest_hex, Bundle, BundleRefused, Expects, Keys, OnlyIfRows, Placeholder,
    PlaceholderType, RunAs, SignedBundle, Source, Statement, BUNDLE_TYP, MAX_VALUES_ROWS,
};
pub use check::{as_text, class, fits, Answer, Class, MAX_TEXT_COLUMNS};
pub use document::Document;
pub use domains::{name_check, Lookup, NoResolver, Resolver, MAX_DOMAINS};
pub use engine::{parameters, TrinoEngine, KINDS};
pub use mismatch::{column_named, Mismatch};
pub use pools::{
    cluster_jobs, cluster_rules, pools, pools_for, rules_concurrency, rules_for, rules_kinds,
    runner_concurrency, FAIR_BY, RULES_POOL,
};
pub use ports::{
    one_line, Core, CoreError, Credential, Delivery, JobRequest, JobToken, Trino, TrinoFailure,
    TrinoUser, MESSAGE_CHARS,
};
pub use report::{ReportState, RunReport, SnapshotFilled, StatementReport, StatementState};
