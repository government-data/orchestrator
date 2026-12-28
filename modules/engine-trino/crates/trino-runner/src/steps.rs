//! The two step forms of core decision 0090's amendment A1, and the run's
//! state between steps:
//!
//! - `only_if_rows {after}` on any statement: it runs only if the earlier
//!   one-row `bigint` count it names was not 0, else it is skipped;
//! - `{{name}}` placeholders, declared with a type and a source column of
//!   an earlier one-row answer, filled with that value's decimal digits.
//!
//! A bundle is refused at load when a form points at a later or another
//! kind of statement, or a statement holds an undeclared token. The values
//! and counts a later step needs travel in the run's progress detail
//! (`done:<n>|<key>=<digits>…`), so a repeated attempt resumes with them.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::bundle::{Bundle, Expects, PlaceholderType};
use crate::check::Answer;
use crate::document::Texts;

/// The longest progress detail the engine port takes.
const MAX_DETAIL: usize = 200;

fn is_count(e: &Expects) -> bool {
    matches!(e, Expects::Rows { columns, max_rows: 1 }
        if columns.len() == 1 && columns[0].1 == "bigint")
}

fn is_values(e: &Expects) -> bool {
    matches!(e, Expects::Values { .. } | Expects::Text { .. })
}

fn one_row_with(e: &Expects, column: &str) -> bool {
    matches!(e, Expects::Rows { columns, max_rows: 1 } if columns.iter().any(|c| c.0 == column))
}

/// The `{{…}}` tokens of `sql`, in order; `None` if a `{{` is not closed.
fn tokens(sql: &str) -> Option<Vec<&str>> {
    let mut out = Vec::new();
    let mut rest = sql;
    while let Some(start) = rest.find("{{") {
        let after = &rest[start + 2..];
        let end = after.find("}}")?;
        out.push(&after[..end]);
        rest = &after[end + 2..];
    }
    Some(out)
}

/// Where a placeholder is filled from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Filled {
    /// A column of this statement's one-row answer.
    Answer(usize),
    /// The run's typed document.
    Document,
    /// The findings key, from the run's secrets.
    Key,
    /// A secret of the run's named as the placeholder.
    Secret,
    /// A domains read's outcome, from the runner's DNS checks.
    Domains(usize),
}

/// Where placeholder `p` of `bundle` is filled from, or why it may not be.
fn filled_from(
    bundle: &Bundle,
    index: &BTreeMap<&str, usize>,
    p: &crate::bundle::Placeholder,
) -> Result<Filled, &'static str> {
    Ok(match (p.kind, &p.from) {
        (PlaceholderType::Text, None) if bundle.kind == crate::document::ENTITY_KEY => {
            Filled::Document
        }
        (PlaceholderType::Key, None) if bundle.kind == crate::document::INSTALL => Filled::Key,
        (PlaceholderType::Secret, None) if bundle.kind == crate::document::INSTALL => {
            Filled::Secret
        }
        (PlaceholderType::Domains, Some(from)) if bundle.kind == crate::domains::DOMAINS => {
            let source = *index.get(from.statement.as_str()).ok_or("unknown source")?;
            let read = matches!(bundle.statements[source].expects, Expects::Domains { .. });
            if !read || from.column != "domain" {
                return Err("bad placeholder");
            }
            Filled::Domains(source)
        }
        (
            PlaceholderType::Text
            | PlaceholderType::Key
            | PlaceholderType::Domains
            | PlaceholderType::Secret,
            _,
        )
        | (_, None) => return Err("bad placeholder"),
        (_, Some(from)) => {
            let source = *index.get(from.statement.as_str()).ok_or("unknown source")?;
            if !one_row_with(&bundle.statements[source].expects, &from.column) {
                return Err("bad placeholder");
            }
            Filled::Answer(source)
        }
    })
}

/// The load checks of amendment A1.
pub(crate) fn check(bundle: &Bundle) -> Result<(), &'static str> {
    let index: BTreeMap<&str, usize> = bundle
        .statements
        .iter()
        .enumerate()
        .map(|(i, s)| (s.id.as_str(), i))
        .collect();
    // Where each placeholder is filled from.
    let mut declared: BTreeMap<&str, Filled> = BTreeMap::new();
    for p in &bundle.placeholders {
        let ok_name = !p.name.is_empty()
            && p.name.len() <= 64
            && p.name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        let source = filled_from(bundle, &index, p)?;
        if !ok_name {
            return Err("bad placeholder");
        }
        if declared.insert(p.name.as_str(), source).is_some() {
            return Err("placeholder declared twice");
        }
    }
    let plan = crate::plan::Plan::of(bundle).ok_or("bad needs")?;
    for (i, st) in bundle.statements.iter().enumerate() {
        if st
            .lock
            .as_deref()
            .is_some_and(|l| !crate::locks::is_table_lock(l))
        {
            return Err("bad lock");
        }
        if let Expects::Values { columns, max_rows } = &st.expects {
            let bounded = (1..=crate::bundle::MAX_VALUES_ROWS).contains(max_rows);
            if columns.is_empty() || !bounded || st.run_as != crate::bundle::RunAs::Job {
                return Err("bad values read");
            }
        }
        if let Expects::Text { max_rows } = &st.expects {
            let bounded = (1..=crate::bundle::MAX_VALUES_ROWS).contains(max_rows);
            if !bounded || st.run_as != crate::bundle::RunAs::Job {
                return Err("bad text read");
            }
        }
        if let Expects::Domains { max_rows } = &st.expects {
            let bounded = (1..=crate::domains::MAX_DOMAINS).contains(max_rows);
            let ok = bounded
                && st.run_as == crate::bundle::RunAs::Job
                && bundle.kind == crate::domains::DOMAINS;
            if !ok {
                return Err("bad domains read");
            }
        }
        if let Some(o) = &st.only_if_rows {
            let after = index.get(o.after.as_str()).ok_or("unknown count")?;
            let earlier_count =
                plan.ended_before(i, *after) && is_count(&bundle.statements[*after].expects);
            if !earlier_count {
                return Err("bad only_if_rows");
            }
        }
        for t in tokens(&st.sql).ok_or("unclosed token")? {
            match declared.get(t) {
                Some(Filled::Answer(source)) if plan.ended_before(i, *source) => {}
                // The document goes only into a values read.
                Some(Filled::Document) if is_values(&st.expects) => {}
                // The findings key goes only into a write.
                Some(Filled::Key) if matches!(st.expects, Expects::Count { .. }) => {}
                // A secret goes only into a statement with no rows, as
                // the query engine's own (its catalog's keys).
                Some(Filled::Secret) if matches!(st.expects, Expects::Done) => {}
                // A domains read's outcome goes only into a later write.
                Some(Filled::Domains(source))
                    if plan.ended_before(i, *source)
                        && matches!(st.expects, Expects::Count { .. }) => {}
                _ => return Err("undeclared, later or misplaced token"),
            }
        }
    }
    Ok(())
}

/// What a run knows between steps: filled placeholders and the counts an
/// `only_if_rows` reads, by name or statement id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Known(pub(crate) BTreeMap<String, String>);

impl Known {
    /// The detail after `n` statements, with what later steps need; only
    /// `done:<n>` if it would not fit.
    pub(crate) fn detail(&self, n: usize) -> String {
        let mut d = format!("done:{n}");
        for (k, v) in &self.0 {
            d.push_str(&format!("|{k}={v}"));
        }
        if d.len() > MAX_DETAIL {
            return format!("done:{n}");
        }
        d
    }

    /// The statements done and what was known then, from a detail.
    pub(crate) fn parse(detail: Option<&str>) -> (usize, Self) {
        let Some(rest) = detail.and_then(|d| d.strip_prefix("done:")) else {
            return (0, Self::default());
        };
        let mut parts = rest.split('|');
        let n = parts.next().and_then(|n| n.parse().ok()).unwrap_or(0);
        let known = parts
            .filter_map(|p| p.split_once('='))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        (n, Self(known))
    }
}

/// A value checked against its type: decimal digits, at most 19, a `-`
/// first only for a `bigint`.
pub(crate) fn checked(value: &Value, kind: PlaceholderType) -> Option<String> {
    let text = match value {
        Value::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
        Value::String(s) => s.clone(),
        _ => return None,
    };
    let digits = match (kind, text.strip_prefix('-')) {
        (PlaceholderType::Bigint, Some(d)) => d,
        (_, Some(_)) => return None,
        (_, None) => text.as_str(),
    };
    let ok = !digits.is_empty() && digits.len() <= 19 && digits.bytes().all(|b| b.is_ascii_digit());
    ok.then_some(text)
}

/// The value of `column` in a one-row answer.
pub(crate) fn column<'a>(answer: &'a Answer, column: &str) -> Option<&'a Value> {
    let i = answer.columns.iter().position(|c| c.0 == column)?;
    match answer.rows.as_slice() {
        [row] => row.get(i),
        _ => None,
    }
}

/// `sql` with each token replaced by its known value, or a `text` one by
/// its literal; `None` if one is not known.
pub(crate) fn fill(sql: &str, known: &Known, texts: &Texts) -> Option<String> {
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find("}}")?;
        let name = &after[..end];
        out.push_str(
            texts
                .get(name)
                .or_else(|| known.0.get(name).map(String::as_str))?,
        );
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    Some(out)
}

#[cfg(test)]
mod properties {
    use super::*;
    use proptest::prelude::*;

    /// Whether `t` is `-?\d{1,19}`, the `-` only for a `bigint`.
    fn digits_ok(t: &str, kind: PlaceholderType) -> bool {
        let d = match (kind, t.strip_prefix('-')) {
            (PlaceholderType::Bigint, Some(d)) => d,
            (_, Some(_)) => return false,
            (_, None) => t,
        };
        (1..=19).contains(&d.len()) && d.bytes().all(|b| b.is_ascii_digit())
    }

    fn kind() -> impl Strategy<Value = PlaceholderType> {
        prop_oneof![
            Just(PlaceholderType::Bigint),
            Just(PlaceholderType::SnapshotId)
        ]
    }

    /// A template's literal stretch: anything but `{` (so no token starts
    /// in it or across its edge), with quotes, `}`, newlines and unicode.
    fn stretch() -> impl Strategy<Value = String> {
        "[^{]{0,12}"
    }

    /// A value: anything, braces and other tokens included.
    fn any_value() -> impl Strategy<Value = String> {
        prop_oneof![
            "\\PC{0,12}",
            "[a-z{}'\n]{0,6}\\{\\{[a-z]{1,3}\\}\\}[a-z{}'\n]{0,6}"
        ]
    }

    proptest! {
        #[test]
        fn only_decimal_digits_pass(
            text in "-?[0-9]{0,21}|[-+0-9 a-f٣.]{0,6}|\\PC{0,8}",
            n in any::<i64>(),
            u in any::<u64>(),
            kind in kind(),
        ) {
            let got = checked(&Value::String(text.clone()), kind);
            prop_assert_eq!(got.is_some(), digits_ok(&text, kind));
            if let Some(g) = got {
                prop_assert_eq!(g, text);
            }
            for v in [Value::from(n), Value::from(u)] {
                let s = v.to_string();
                prop_assert_eq!(checked(&v, kind), digits_ok(&s, kind).then_some(s));
            }
        }

        /// Each token is filled once, where it stands, with its value as
        /// given: a value holding `{{other}}` is never filled again.
        #[test]
        fn each_token_is_filled_once_in_place(
            parts in proptest::collection::vec((stretch(), 0usize..4), 0..6),
            tail in stretch(),
            values in proptest::collection::vec(any_value(), 4),
            as_text in proptest::collection::vec(any::<bool>(), 4),
        ) {
            let names = ["a", "b", "other", "x_1"];
            let mut known = Known::default();
            let mut texts = Texts::default();
            for (i, n) in names.iter().enumerate() {
                if as_text[i] {
                    texts.insert((*n).to_string(), values[i].clone());
                } else {
                    known.0.insert((*n).to_string(), values[i].clone());
                }
            }
            let mut sql = String::new();
            let mut want = String::new();
            for (s, t) in &parts {
                sql.push_str(s);
                want.push_str(s);
                sql.push_str(&format!("{{{{{}}}}}", names[*t]));
                want.push_str(&values[*t]);
            }
            sql.push_str(&tail);
            want.push_str(&tail);
            let tokens = tokens(&sql).unwrap();
            prop_assert_eq!(tokens.len(), parts.len());
            prop_assert_eq!(fill(&sql, &known, &texts), Some(want));
        }

        /// A token with no value leaves nothing half filled.
        #[test]
        fn an_unknown_token_fills_nothing(a in stretch(), b in stretch()) {
            let sql = format!("{a}{{{{missing}}}}{b}");
            prop_assert_eq!(fill(&sql, &Known::default(), &Texts::default()), None);
        }
    }
}
