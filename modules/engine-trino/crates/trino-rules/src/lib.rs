//! Trino's access rules for engine-trino (decision 0011; core decision 0090,
//! point 7.2, and 0089, point 3.4): the core serves **neutral grants** for
//! people and job users, never in Trino's syntax; this crate turns them,
//! with the module's fixed rules, into the one file-based rules document
//! the coordinator reads. Pure: no I/O.
//!
//! The document's table rules, first match wins:
//!
//! 1. `qd-admin`, owner of everything;
//! 2. people and `bi-superset` refused every `$` metadata table;
//! 3. job users: a filter-free `SELECT` on `$refs` tables, then each job
//!    grant (a report user also reads its tables' `$snapshots`; a
//!    dataset's maintenance user also owns the tables of its own bronze
//!    and silver schemas, to create and alter them);
//!    A grant with masked columns (a console run whose asker may not see a
//!    dataset's personal data, quality's ruling of 2026-12-20) carries
//!    Trino's column masks, and is preceded by a refusal of the schema's
//!    other `$` tables (`$files` keeps each column's bounds);
//! 4. people: each grant on a bucket's `gold_<b>` (`quality_gold` with its
//!    row filter, and the silver schemas of the datasets the core says they
//!    may read);
//! 5. `bi-superset`: gold's tables listed, no row read (`filter: false`);
//! 6. the engine modules' own grants;
//! 7. nothing for anyone else.
//!
//! Plus schema rules (`qd-admin` owns every one, a dataset's maintenance
//! user its own bronze and silver schemas of its bucket's `lake_maint_<b>`,
//! to create them),
//! catalog rules from the grants, `queries` (everyone `execute`,
//! `qd-admin` `view` and `kill`; owners always see and kill their own),
//! session properties for `qd-admin` only, functions of `system.builtin`
//! only (so connectors' `query()` is refused), no procedure, and system
//! information read by `qd-admin` and `qd-metrics` (the metrics scrape),
//! written by `qd-admin` alone.

mod document;

pub use document::document;

use serde::Deserialize;

/// A privilege a grant gives on its tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Privilege {
    Select,
    Insert,
    Delete,
}

impl Privilege {
    fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Delete => "DELETE",
        }
    }
}

/// Which rows of a table a grant gives: those whose `column` is one of
/// `in` (none: no row).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rows {
    pub column: String,
    #[serde(rename = "in")]
    pub values: Vec<String>,
}

/// A column whose values a grant hides: `column` as the table names it,
/// and its type as the engine reported it, when known. Trino reads it
/// through a column mask: a text column (`varchar`, `varchar(n)`) as `••••`
/// and its last four characters (`••••` alone when it has four or fewer),
/// as the console's own mask shows a value; any other or unknown type as
/// `NULL`, which every type takes.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Masked {
    pub column: String,
    #[serde(rename = "type", default)]
    pub ty: Option<String>,
}

/// A neutral grant, as the core serves it: `subject` may use `privileges`
/// on `tables` of `namespace`, limited to `rows`, with the values of
/// `masked` columns hidden.
///
/// `namespace` is `<catalog>.<schema>`: a bucket's `lake_<b>`,
/// `lake_maint_<b>` or `gold_<b>` (`qd-lake`'s `lake_qd_lake`,
/// `lake_maint_qd_lake`, `gold_qd_lake`; see [`layer_catalogs`]), a source's
/// `src_<source>` (schema `*` for all). A bare schema (`quality_gold`,
/// `<dataset>_silver`), as a quality from before core decision 0112's
/// amendment of 2026-12-23 serves it, is `qd-lake`'s, its catalog following
/// from the subject (people: `gold_qd_lake`; `job_maint_*`:
/// `lake_maint_qd_lake`; other job users: `lake_qd_lake`).
/// `tables` is `["*"]` or table names.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub subject: String,
    pub namespace: String,
    pub tables: Vec<String>,
    pub privileges: Vec<Privilege>,
    #[serde(default)]
    pub rows: Option<Rows>,
    #[serde(default)]
    pub masked: Vec<Masked>,
}

/// Why a grant is not taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invalid {
    /// The grant's subject, which names no person by more than an id.
    pub subject: String,
    pub why: &'static str,
}

/// A name built into a rule: `[a-z0-9_]`, 1 to 63, so that no text of a
/// grant can change a rule's meaning.
pub(crate) fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// A catalog's name built into a rule: `[a-z0-9_]`, 1 to 80 (a layers
/// bucket's catalogs carry its name, up to 63, after `lake_maint_`).
pub(crate) fn is_catalog(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 80
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// What a catalog holds, as the rules tell it by its name: a bucket's
/// layers for jobs (`lake_<b>`), their maintenance (`lake_maint_<b>`), what
/// people read (`gold_<b>`), a source's (`src_<key>`), or anything else
/// (no catalog is unnamed: core decision 0112's amendment of 2026-12-23;
/// the bare `lake`, `lake_maint` and `gold` of before are nothing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
    Lake,
    Maint,
    Gold,
    Source,
    Other,
}

/// The kind of `catalog`, and the bucket's part of its name (`qd_lake` for
/// the platform's own). A bucket's part is `[a-z0-9_]`; [`layer_catalogs`]
/// never gives a bucket a name that would read as another's (no bucket is
/// `maint` or `maint-…`).
#[must_use]
pub fn catalog_kind(catalog: &str) -> (CatalogKind, Option<&str>) {
    if !is_catalog(catalog) {
        return (CatalogKind::Other, None);
    }
    if let Some(b) = catalog.strip_prefix("lake_maint").and_then(bucket_part) {
        return (CatalogKind::Maint, b);
    }
    // `lake_maint` alone is no bucket's (no bucket is `maint`).
    if let Some(b) = catalog
        .strip_prefix("lake")
        .and_then(bucket_part)
        .filter(|b| *b != Some("maint"))
    {
        return (CatalogKind::Lake, b);
    }
    if let Some(b) = catalog.strip_prefix("gold").and_then(bucket_part) {
        return (CatalogKind::Gold, b);
    }
    if catalog.strip_prefix("src_").is_some_and(|k| !k.is_empty()) {
        return (CatalogKind::Source, None);
    }
    (CatalogKind::Other, None)
}

/// What follows a catalog's base name: `_` and a bucket's part
/// (`Some(Some(part))`); `None` for anything else, nothing included.
fn bucket_part(rest: &str) -> Option<Option<&str>> {
    let b = rest.strip_prefix('_')?;
    is_name(b).then_some(Some(b))
}

/// The platform's own bucket, whose catalogs engine-trino ships as files.
pub const PLATFORM_BUCKET: &str = "qd-lake";

/// `qd-lake`'s three catalogs, named after it as any bucket's
/// (`lake_qd_lake`, `lake_maint_qd_lake`, `gold_qd_lake`).
#[must_use]
pub fn platform_catalogs() -> [String; 3] {
    let safe = PLATFORM_BUCKET.replace('-', "_");
    [
        format!("lake_{safe}"),
        format!("lake_maint_{safe}"),
        format!("gold_{safe}"),
    ]
}

/// A layers bucket's three catalogs (`lake_<b>`, `lake_maint_<b>`,
/// `gold_<b>`), its name made safe (`-` → `_`; a bucket name is `[a-z0-9-]`,
/// so two buckets never share one); `None` for a name that is not a
/// bucket's, for `qd-…` (the platform's own: [`platform_catalogs`], made by
/// files, not by `CREATE CATALOG`) and for `maint` and `maint-…`, whose
/// catalogs would read as another bucket's maintenance catalog.
#[must_use]
pub fn layer_catalogs(bucket: &str) -> Option<[String; 3]> {
    let b = bucket.as_bytes();
    let bucket_name = (3..=63).contains(&b.len())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-';
    if !bucket_name
        || bucket.starts_with("qd-")
        || bucket == "maint"
        || bucket.starts_with("maint-")
    {
        return None;
    }
    let safe = bucket.replace('-', "_");
    Some([
        format!("lake_{safe}"),
        format!("lake_maint_{safe}"),
        format!("gold_{safe}"),
    ])
}

/// A masked column's name: 1 to 128 characters, none a control character
/// (it is quoted in the mask, its `"` doubled).
pub(crate) fn is_column(s: &str) -> bool {
    !s.is_empty() && s.chars().count() <= 128 && !s.chars().any(char::is_control)
}

/// A masked column's type as the engine writes it: `[a-z0-9_(), ]`, 1 to
/// 64 (`varchar(20)`, `decimal(12, 2)`, `timestamp(6)`).
pub(crate) fn is_type(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_(), ".contains(&b))
}

/// A table a grant names: a name, or a name and its `$refs` metadata
/// table (the only one a grant may name, core ruling of 2026-11-25).
pub(crate) fn is_table(s: &str) -> bool {
    match s.split_once('$') {
        Some((base, "refs")) => is_name(base),
        Some(_) => false,
        None => is_name(s),
    }
}

/// Who a subject is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Subject {
    Person,
    Job { maint: bool },
}

pub(crate) fn subject(s: &str) -> Option<Subject> {
    if let Some(id) = s.strip_prefix("person-") {
        let uuid = id.len() == 36
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-');
        return uuid.then_some(Subject::Person);
    }
    let rest = s.strip_prefix("job_")?;
    if rest == "catalog" {
        return Some(Subject::Job { maint: false });
    }
    let (kind, name) = rest.split_once('_')?;
    let known = match kind {
        "rules" | "report" | "extract" | "sample" | "maint" | "source" | "domains"
        | "directory" => is_name(name),
        // One run's own user (rulings 84 and 102): `r` and the run's 32 hex
        // digits, as Trino's user mapping takes it.
        "console" | "lookup" => is_run(name),
        _ => false,
    };
    known.then_some(Subject::Job {
        maint: kind == "maint",
    })
}

/// A run's target: `r` and 32 lower-case hex digits (core decision 0090,
/// rulings 84 and 102).
fn is_run(s: &str) -> bool {
    s.strip_prefix('r').is_some_and(|hex| {
        hex.len() == 32
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

impl Grant {
    /// Checks every name the rule will carry.
    pub fn check(&self) -> Result<(), Invalid> {
        let bad = |why| {
            Err(Invalid {
                subject: self.subject.clone(),
                why,
            })
        };
        let Some(who) = subject(&self.subject) else {
            return bad("subject: person-<uuid> or job_<kind>_<name>");
        };
        let (catalog, schema) = self.place();
        if !is_catalog(catalog) || !(schema == "*" || is_name(schema)) {
            return bad("namespace: [a-z0-9_] names");
        }
        // People read a bucket's `quality_gold` and a dataset's silver
        // schema through its read-only `gold_<b>` catalog, never bronze or
        // a source (core decision 0090, 7.4,
        // and 0089's amendment of 2026-12-01).
        let readable = schema == "quality_gold"
            || schema
                .strip_suffix("_silver")
                .is_some_and(|d| !d.is_empty());
        let gold = catalog_kind(catalog).0 == CatalogKind::Gold && readable;
        if who == Subject::Person && (!gold || self.privileges != [Privilege::Select]) {
            return bad("a person reads gold_<b>.quality_gold or gold_<b>.<dataset>_silver only");
        }
        if self.tables.is_empty() || !self.tables.iter().all(|t| t == "*" || is_table(t)) {
            return bad("tables: * or [a-z0-9_] names, or a name with `$refs`");
        }
        if self.privileges.is_empty() {
            return bad("privileges: at least one");
        }
        if let Some(r) = &self.rows {
            if !is_name(&r.column) || !r.values.iter().all(|v| is_name(v)) {
                return bad("rows: [a-z0-9_] column and values");
            }
        }
        let masks_ok = self
            .masked
            .iter()
            .all(|m| is_column(&m.column) && m.ty.as_deref().is_none_or(is_type));
        if !masks_ok {
            return bad("masked: column names and [a-z0-9_(), ] types");
        }
        if !self.masked.is_empty() && self.privileges != [Privilege::Select] {
            return bad("masked: on a SELECT grant only");
        }
        Ok(())
    }

    /// Whether the grant is a dataset's maintenance user's on its own
    /// bronze or silver schema (`job_maint_<d>` on `<d>_bronze` or
    /// `<d>_silver` of a bucket's `lake_maint_<b>`):
    /// there it also owns the tables, which
    /// Trino's file rules require to create a table or add a column (core
    /// decision 0090, ruling 66: the `prepare` job).
    pub(crate) fn owns_tables(&self) -> bool {
        let Some(d) = self.subject.strip_prefix("job_maint_") else {
            return false;
        };
        let (catalog, schema) = self.place();
        let own = schema
            .strip_prefix(d)
            .is_some_and(|l| l == "_bronze" || l == "_silver");
        catalog_kind(catalog).0 == CatalogKind::Maint && own
    }

    /// The catalog and schema the grant is on: a bare schema's catalog is
    /// `qd-lake`'s, as its subject reads it (an older quality's grant).
    pub(crate) fn place(&self) -> (&str, &str) {
        if let Some((c, s)) = self.namespace.split_once('.') {
            return (c, s);
        }
        let catalog = match subject(&self.subject) {
            Some(Subject::Person) => "gold_qd_lake",
            Some(Subject::Job { maint: true }) => "lake_maint_qd_lake",
            _ => "lake_qd_lake",
        };
        (catalog, &self.namespace)
    }
}
