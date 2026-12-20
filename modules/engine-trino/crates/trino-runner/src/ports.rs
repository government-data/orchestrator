//! What the job runner calls: the core (bundles, the job's tokens, a
//! source's secrets) and Trino. Adapters live in the runner's binary; the
//! tests use fakes.

use std::time::Duration;

use async_trait::async_trait;

use crate::bundle::{Keys, SignedBundle};
use crate::check::Answer;
use crate::document::Document;
use crate::report::RunReport;

/// A core call that failed: the call and an HTTP status or a shape, never
/// a body. A refusal a repeat would meet again (`refused`) ends the run for
/// good; anything else (no answer, a 5xx, 408, 429, a token the core no
/// longer takes) cuts it, to be repeated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreError {
    /// What failed, for the run's log.
    pub what: String,
    /// The HTTP status the core answered, when it answered one.
    pub status: Option<u16>,
    /// The core refused for good: repeating the call cannot change it.
    pub refused: bool,
    /// The class the core named in a refusal's body (`rules_invalid`), a
    /// name only: nothing else of its answer reaches a log.
    pub class: Option<String>,
}

impl CoreError {
    /// The core did not answer, or answered another shape.
    #[must_use]
    pub fn down(what: impl Into<String>) -> Self {
        Self {
            what: what.into(),
            status: None,
            refused: false,
            class: None,
        }
    }

    /// A call refused before it is made (a run id unsafe in a path).
    #[must_use]
    pub fn invalid(what: impl Into<String>) -> Self {
        Self {
            refused: true,
            ..Self::down(what)
        }
    }

    /// The core answered `status` to `call`. A 4xx is a refusal for good
    /// but 408 and 429 (busy, ask later) and 401: the bearer token is one
    /// the adapter holds, and a core that no longer takes it (its keys
    /// rotated, the provider restarted) takes the next one.
    #[must_use]
    pub fn answered(call: &str, status: u16) -> Self {
        Self {
            what: format!("{call}: HTTP {status}"),
            status: Some(status),
            refused: (400..500).contains(&status) && !matches!(status, 401 | 408 | 429),
            class: None,
        }
    }

    /// With the class the core named, if it is a plain name (lower-case
    /// letters and `_`, at most 64): anything else is left out.
    #[must_use]
    pub fn with_class(mut self, class: Option<&str>) -> Self {
        self.class = class
            .filter(|c| {
                !c.is_empty()
                    && c.len() <= 64
                    && c.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
            })
            .map(str::to_string);
        self
    }
}

impl std::fmt::Display for CoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.what)?;
        match &self.class {
            Some(class) => write!(f, ", {class}"),
            None => Ok(()),
        }
    }
}

/// A source's secret, sent as one extra credential (core decision 0090,
/// point 7.5): the current value and, for one retry on a refused login,
/// the previous one.
#[derive(Clone, PartialEq, Eq)]
pub struct Credential {
    pub name: String,
    pub current: String,
    pub previous: Option<String>,
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credential")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// What the runner asks the core for a run's bundle: the job the operator
/// handed out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRequest {
    pub kind: String,
    pub dataset: Option<String>,
    pub cut: Option<String>,
    /// The source a source's job reads (a `tables` listing).
    pub source: Option<String>,
    pub attempt: u32,
}

/// A job's Trino user, as the core's token route names it
/// (`job_<user>_<dataset or source>`, core decision 0090, point 7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrinoUser {
    /// Reads its dataset's layers and writes gold and the scratch rows.
    Rules,
    /// Reads gold and its tables' `$refs`: a statement `run_as` report.
    Report,
    /// Prepares and maintains its dataset's bronze and silver (and its
    /// scratch rows), or gold's tables for a `maintain` with no dataset.
    Maint,
    /// Reads its source and loads its dataset's bronze.
    Extract,
    /// Reads one source's catalog: a `tables` listing, a `map` profile or
    /// a page of `records`.
    Source,
    /// Creates or replaces a source's Trino catalog (`job_catalog`, which
    /// owns every `src_*` catalog): a `catalog` job.
    Catalog,
    /// Reads its dataset's silver for samples (a `test_rule`).
    Sample,
    /// One console statement's run (`job_console_r<run hex>`): reads the
    /// bronze, silver and gold of the datasets its asker may view (core
    /// decision 0090, ruling 84).
    Console,
    /// One entity key lookup's run (`job_lookup_r<run hex>`): reads the
    /// findings key and gold's `entity_icd` only (ruling 102).
    Lookup,
    /// Reads its dataset's bronze and silver and writes the checked e-mail
    /// domains: a `domains` job (core decision 0097).
    Domains,
    /// Reads its dataset's table for the owners' directory (quality decision
    /// 0112; the advisors' before), its values
    /// to the core: a `directory` job (core decision 0098, ruling 8).
    Directory,
    /// `qd-admin`, owner of everything: gold's install only (core decision
    /// 0090, ruling of 2026-12-01 on gap B); the core gives its token only
    /// to a run of a pinned `install` bundle.
    Admin,
}

impl TrinoUser {
    /// Its name on the core's token route.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rules => "rules",
            Self::Report => "report",
            Self::Maint => "maint",
            Self::Extract => "extract",
            Self::Source => "source",
            Self::Catalog => "catalog",
            Self::Sample => "sample",
            Self::Console => "console",
            Self::Lookup => "lookup",
            Self::Domains => "domains",
            Self::Directory => "directory",
            Self::Admin => "admin",
        }
    }

    /// The user a job of `kind` runs its own statements as; `None` for a
    /// kind the core compiles no Trino bundle for.
    #[must_use]
    pub fn of_kind(kind: &str) -> Option<Self> {
        match kind {
            "evaluate" | "backfill" | "rule_test" | "retract" | "slas" | "campaign_progress"
            | "dataset_dashboard" => Some(Self::Rules),
            // A dataset's tables prepared or maintained, or gold's
            // maintained as `job_maint_gold` (core decision 0090, point
            // 6.5, ruling 125).
            "prepare" | "maintain" => Some(Self::Maint),
            // A cut's silver derived from its bronze load (core decision
            // 0090, point 7.2: the extract user writes both layers).
            "extract" | "derive" => Some(Self::Extract),
            // A source's fingerprint per day before an incremental extract
            // (quality decision 0109), read by the extract user.
            "fingerprint" => Some(Self::Extract),
            "tables" | "map" | "records" => Some(Self::Source),
            "catalog" => Some(Self::Catalog),
            "test_rule" => Some(Self::Sample),
            // The core's kind for a console statement.
            "query" => Some(Self::Console),
            "entity_key" => Some(Self::Lookup),
            "install" => Some(Self::Admin),
            "domains" => Some(Self::Domains),
            "directory" => Some(Self::Directory),
            _ => None,
        }
    }
}

/// A job's Trino token as the core gives it: the JWT and how long it
/// lasts from now (the route's `expires_in`).
#[derive(Clone, PartialEq, Eq)]
pub struct JobToken {
    pub token: String,
    pub expires_in: Duration,
}

impl std::fmt::Debug for JobToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobToken")
            .field("expires_in", &self.expires_in)
            .finish_non_exhaustive()
    }
}

/// What the core did with a run's report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// Kept now, or kept already by an earlier send.
    Kept,
    /// Refused for good (its error, as the core names it).
    Refused(String),
}

/// The core, over mTLS with the runner's machine identity.
#[async_trait]
pub trait Core: Send + Sync + 'static {
    /// The run's signed bundle: compiled at the first ask, the same one at
    /// every later ask for the run.
    async fn bundle(&self, run: &str, job: &JobRequest) -> Result<SignedBundle, CoreError>;
    /// The provider's public keys (its JWKS).
    async fn keys(&self) -> Result<Keys, CoreError>;
    /// A Trino token for the job as one of its users.
    async fn token(&self, job: &str, user: TrinoUser) -> Result<JobToken, CoreError>;
    /// The secrets of the source the job reads (none for most kinds).
    async fn credentials(&self, job: &str) -> Result<Vec<Credential>, CoreError>;
    /// The rows of the values read `statement` (ruling 79), kept by the
    /// core before the run reports; `columns` are the answer's column
    /// names for a text read (ruling 84), none for a values read. An error
    /// is a core that did not answer.
    async fn rows(
        &self,
        job: &str,
        statement: &str,
        columns: Option<&[String]>,
        rows: &[Vec<serde_json::Value>],
    ) -> Result<Delivery, CoreError>;
    /// The run's typed document (ruling 102), given once: `None` once the
    /// core has given it (`410 gone`). Never logged or kept.
    async fn document(&self, job: &str) -> Result<Option<Document>, CoreError>;
    /// The run's report (ruling 75); an error is a core that did not
    /// answer, and the report is sent again.
    async fn report(&self, job: &str, report: &RunReport) -> Result<Delivery, CoreError>;
}

/// Why Trino gave no answer: its error's kind (`trino_client::TrinoError::
/// kind`) and, of a failed statement, Trino's own message (the user's
/// ruling of 2026-12-07: the people who run the ETL do not all read the
/// platform's logs; they read it in the run's log and the cut's failure).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrinoFailure {
    pub kind: String,
    /// A failed statement's error type (`USER_ERROR`), or a refusal's
    /// HTTP status.
    pub detail: Option<String>,
    /// Trino's message of a failed statement, on one line, at most
    /// [`MESSAGE_CHARS`] characters ([`one_line`]).
    pub message: Option<String>,
    /// A `TYPE_MISMATCH`'s two lists of types (types only, no value).
    pub mismatch: Option<crate::Mismatch>,
    /// A `COLUMN_NOT_FOUND`'s column, as Trino named it; logged only when
    /// the statement names it ([`crate::column_named`]).
    pub missing: Option<String>,
}

/// The longest message of Trino's kept.
pub const MESSAGE_CHARS: usize = 1000;

/// `message` on one line (blank runs to one space), cut at
/// [`MESSAGE_CHARS`] characters with `…`; `None` when blank.
#[must_use]
pub fn one_line(message: &str) -> Option<String> {
    let joined = message.split_whitespace().collect::<Vec<_>>().join(" ");
    if joined.is_empty() {
        return None;
    }
    Some(if joined.chars().count() > MESSAGE_CHARS {
        let mut cut: String = joined.chars().take(MESSAGE_CHARS - 1).collect();
        cut.push('…');
        cut
    } else {
        joined
    })
}

impl TrinoFailure {
    /// A failure known by its kind only.
    #[must_use]
    pub fn of_kind(kind: &str) -> Self {
        Self {
            kind: kind.into(),
            detail: None,
            message: None,
            mismatch: None,
            missing: None,
        }
    }

    /// Its kind, and its detail in brackets when it has one
    /// (`TABLE_NOT_FOUND (USER_ERROR)`): what a log may say of it.
    #[must_use]
    pub fn named(&self) -> String {
        match &self.detail {
            Some(d) => format!("{} ({d})", self.kind),
            None => self.kind.clone(),
        }
    }
}

/// Trino's coordinator.
#[async_trait]
pub trait Trino: Send + Sync + 'static {
    /// Runs `sql`; `started` gets the query id before the next page.
    async fn run(
        &self,
        token: &str,
        sql: &str,
        extra: &[(String, String)],
        started: &(dyn for<'q> Fn(&'q str) + Send + Sync),
    ) -> Result<Answer, TrinoFailure>;
    /// Ends the query `id`.
    async fn kill(&self, token: &str, id: &str) -> Result<(), TrinoFailure>;
    /// Whether the query `id` is gone or done.
    async fn ended(&self, token: &str, id: &str) -> Result<bool, TrinoFailure>;
}
