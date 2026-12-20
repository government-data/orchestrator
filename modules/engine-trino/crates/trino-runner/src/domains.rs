//! A `domains` job's DNS checks (core decision 0097): the bundle's domains
//! read answers a cut's distinct e-mail domains; the runner resolves each
//! through the [`Resolver`] port (MX, then A or AAAA, as `email_validator`
//! does), a bounded number at once and within a time budget, and writes
//! the outcome into the bundle's `domains` placeholder as `VALUES` rows,
//! which its writes put into the checked domains' table. A resolver that
//! cannot answer (a timeout, SERVFAIL, no outbound DNS) gives "unknown",
//! never "does not resolve". No domain reaches a log, the report or the
//! core: the run's log and counts carry how many, by outcome.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use engine_port::LogStream;
use engine_runner::RunContext;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::bundle::{Bundle, PlaceholderType, Statement};
use crate::check::Answer;

/// The only kind whose bundle may carry a domains read.
pub(crate) const DOMAINS: &str = "domains";

/// The most domains a domains read may declare, as the core bounds it.
pub const MAX_DOMAINS: u64 = 2_000;

/// What a resolver found for one domain; each carries its reason, a fixed
/// word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    /// An MX that accepts mail, or else an A or AAAA record.
    Resolves(&'static str),
    /// NXDOMAIN, no MX, A or AAAA, only a null MX (RFC 7505), or a name
    /// that cannot exist (malformed, or under `.invalid`, RFC 6761).
    DoesNot(&'static str),
    /// No answer to rely on: a timeout, SERVFAIL, a refusal, no resolver.
    Unknown(&'static str),
}

/// The DNS, as the runner asks it. The adapter lives in the runner's
/// binary; tests use fakes and never the network.
#[async_trait]
pub trait Resolver: Send + Sync {
    /// The outcome for `domain`: lower-case ASCII letters, digits, `-` and
    /// `.`, as [`name_check`] let through.
    async fn lookup(&self, domain: &str) -> Lookup;
}

/// A runner with no resolver: every domain unknown.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoResolver;

#[async_trait]
impl Resolver for NoResolver {
    async fn lookup(&self, _domain: &str) -> Lookup {
        Lookup::Unknown("no_resolver")
    }
}

/// How many lookups run at once.
const AT_ONCE: usize = 8;
/// The longest one domain's lookups may take (MX, A, AAAA).
const PER_DOMAIN: Duration = Duration::from_secs(10);
/// The longest a job's lookups may take together; the rest are unknown.
pub(crate) const BUDGET: Duration = Duration::from_secs(300);

/// The outcome a name gets without asking the DNS: a malformed one never
/// resolves, nor one under the reserved `.invalid` (RFC 6761: always
/// negative); one not in ASCII (an IDN) is not checked: unknown.
#[must_use]
pub fn name_check(domain: &str) -> Option<Lookup> {
    if !domain.is_ascii() {
        return Some(Lookup::Unknown("not_ascii"));
    }
    let labels: Vec<&str> = domain.split('.').collect();
    let label_ok = |l: &&str| {
        (1..=63).contains(&l.len())
            && !l.starts_with('-')
            && !l.ends_with('-')
            && l.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    if domain.len() > 253 || labels.len() < 2 || !labels.iter().all(label_ok) {
        return Some(Lookup::DoesNot("invalid_name"));
    }
    if labels.last() == Some(&"invalid") {
        return Some(Lookup::DoesNot("reserved_name"));
    }
    None
}

/// How many domains got each outcome.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    pub(crate) resolve: u64,
    pub(crate) unresolved: u64,
    pub(crate) unknown: u64,
}

impl Tally {
    fn add(&mut self, l: Lookup) {
        match l {
            Lookup::Resolves(_) => self.resolve += 1,
            Lookup::DoesNot(_) => self.unresolved += 1,
            Lookup::Unknown(_) => self.unknown += 1,
        }
    }

    /// The run's counts.
    pub(crate) fn counts(self, counts: &mut BTreeMap<String, u64>) {
        let checked = self.resolve + self.unresolved + self.unknown;
        counts.insert("domains_checked".into(), checked);
        counts.insert("domains_resolve".into(), self.resolve);
        counts.insert("domains_unresolved".into(), self.unresolved);
        counts.insert("domains_unknown".into(), self.unknown);
    }
}

/// One outcome as a `VALUES` row of the checked domains' table.
fn row(domain: &str, l: Lookup) -> String {
    let (resolves, reason) = match l {
        Lookup::Resolves(r) => ("TRUE", r),
        Lookup::DoesNot(r) => ("FALSE", r),
        Lookup::Unknown(r) => ("CAST(NULL AS BOOLEAN)", r),
    };
    format!(
        "('{}', {resolves}, '{reason}', current_timestamp)",
        domain.replace('\'', "''")
    )
}

/// Each domain's outcome, `resolver` asked for those [`name_check`] lets
/// through, [`AT_ONCE`] at a time, within `budget`.
async fn resolve_all(
    resolver: &Arc<dyn Resolver>,
    domains: Vec<String>,
    budget: Duration,
) -> Vec<(String, Lookup)> {
    let gate = Arc::new(Semaphore::new(AT_ONCE));
    let mut set = JoinSet::new();
    let mut out = Vec::with_capacity(domains.len());
    for (i, d) in domains.iter().enumerate() {
        if let Some(l) = name_check(d) {
            out.push((i, l));
            continue;
        }
        let (gate, resolver, d) = (Arc::clone(&gate), Arc::clone(resolver), d.clone());
        set.spawn(async move {
            let _permit = gate.acquire_owned().await;
            let l = tokio::time::timeout(PER_DOMAIN, resolver.lookup(&d))
                .await
                .unwrap_or(Lookup::Unknown("timeout"));
            (i, l)
        });
    }
    let deadline = tokio::time::Instant::now() + budget;
    while !set.is_empty() {
        match tokio::time::timeout_at(deadline, set.join_next()).await {
            Ok(Some(Ok(done))) => out.push(done),
            Ok(Some(Err(_)) | None) => {}
            Err(_) => {
                set.abort_all();
                break;
            }
        }
    }
    let mut by_index: BTreeMap<usize, Lookup> = out.into_iter().collect();
    domains
        .into_iter()
        .enumerate()
        .map(|(i, d)| {
            let l = by_index.remove(&i).unwrap_or(Lookup::Unknown("budget"));
            (d, l)
        })
        .collect()
}

/// The domains of a domains read's answer: its one column's texts, each
/// once, none with a control character (such a value cannot be a name nor
/// be written).
fn domains_of(answer: &Answer) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    answer
        .rows
        .iter()
        .filter_map(|r| r.first()?.as_str())
        .filter(|d| !d.chars().any(char::is_control))
        .filter(|d| seen.insert(d.to_string()))
        .map(str::to_string)
        .collect()
}

/// The domains read `st` checked within `budget`: the `VALUES` rows each
/// placeholder it fills takes (empty when there was no domain: its writes
/// are skipped), and how many got each outcome. Counts only reach the
/// run's log.
pub(crate) async fn check(
    resolver: &Arc<dyn Resolver>,
    (bundle, st): (&Bundle, &Statement),
    answer: &Answer,
    ctx: &RunContext,
    budget: Duration,
) -> (Vec<(String, String)>, Tally) {
    let outcome = resolve_all(resolver, domains_of(answer), budget).await;
    let mut tally = Tally::default();
    for (_, l) in &outcome {
        tally.add(*l);
    }
    let rows: Vec<String> = outcome.iter().map(|(d, l)| row(d, *l)).collect();
    let checked = outcome.len();
    ctx.log(
        LogStream::System,
        &format!(
            "domains: {checked} checked, {} resolve, {} do not, {} unknown",
            tally.resolve, tally.unresolved, tally.unknown
        ),
    );
    let asked = outcome
        .iter()
        .filter(|(d, _)| name_check(d).is_none())
        .count() as u64;
    if asked > 0 && tally.unknown >= asked && tally.resolve == 0 {
        ctx.log(
            LogStream::System,
            "domains: no DNS answer; every domain asked is unknown (no outbound DNS?)",
        );
    }
    let text = rows.join(", ");
    let fills = bundle
        .placeholders
        .iter()
        .filter(|p| p.kind == PlaceholderType::Domains)
        .filter(|p| p.from.as_ref().is_some_and(|f| f.statement == st.id))
        .map(|p| (p.name.clone(), text.clone()))
        .collect();
    (fills, tally)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_cannot_exist_is_never_asked() {
        assert_eq!(name_check("example.com"), None);
        assert_eq!(name_check("mail.example-1.co"), None);
        assert_eq!(
            name_check("example.invalid"),
            Some(Lookup::DoesNot("reserved_name"))
        );
        for bad in [
            "localhost",
            "a..com",
            "-a.com",
            "a-.com",
            "a_b.com",
            "a.com.",
            "",
        ] {
            assert_eq!(
                name_check(bad),
                Some(Lookup::DoesNot("invalid_name")),
                "{bad}"
            );
        }
        assert_eq!(
            &name_check(&format!("{}.com", "a".repeat(64))),
            &Some(Lookup::DoesNot("invalid_name"))
        );
        assert_eq!(
            name_check("correo.españa.es"),
            Some(Lookup::Unknown("not_ascii"))
        );
    }

    #[test]
    fn an_outcome_is_one_values_row_its_quotes_doubled() {
        assert_eq!(
            row("example.org", Lookup::Resolves("mx")),
            "('example.org', TRUE, 'mx', current_timestamp)"
        );
        assert_eq!(
            row("x'y", Lookup::DoesNot("invalid_name")),
            "('x''y', FALSE, 'invalid_name', current_timestamp)"
        );
        assert_eq!(
            row("example.net", Lookup::Unknown("timeout")),
            "('example.net', CAST(NULL AS BOOLEAN), 'timeout', current_timestamp)"
        );
    }

    mod properties {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            /// A domain, whatever it holds, is one literal of itself in its
            /// row: the row's text is the literal, then a fixed tail.
            #[test]
            fn a_domain_stays_one_literal(domain in "\\PC{0,20}|['{}a.]{0,10}") {
                let r = row(&domain, Lookup::Unknown("timeout"));
                let tail = ", CAST(NULL AS BOOLEAN), 'timeout', current_timestamp)";
                let literal = r.strip_prefix('(').and_then(|r| r.strip_suffix(tail));
                prop_assert_eq!(
                    literal.and_then(crate::document::properties::unquoted),
                    Some(domain)
                );
            }
        }
    }
}
