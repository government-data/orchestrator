//! An entity lookup's typed document (core decision 0090, rulings 81, 85
//! and 102): the one `text` placeholder of an `entity_key` bundle, which no
//! answer fills. The runner asks the run's document route once per
//! attempt (the core gives it once, then answers it is gone) and writes it
//! into the lookup's values read as one quoted SQL literal, which Trino
//! hashes with the findings key. It is held only while the run runs:
//! never in a log, the progress detail, the report, the metrics, an error
//! or a `Debug`. Gold's install (`install`, core decision 0090, ruling of
//! 2026-12-01 on gap B) has `key` placeholders instead: the findings key,
//! from the run's secrets, written as one `X'<hex>'` literal into its one
//! write, held as the document is.

use std::collections::BTreeMap;

use engine_runner::{Outcome, RunContext};

use crate::bundle::{Bundle, PlaceholderType};
use crate::engine::{core_down, TrinoEngine};
use crate::ports::{Core, Trino};

/// The only kind whose bundle may carry a `text` placeholder.
pub(crate) const ENTITY_KEY: &str = "entity_key";

/// The only kind whose bundle may carry a `key` placeholder: gold's
/// install (core decision 0090, ruling of 2026-12-01 on gap B).
pub(crate) const INSTALL: &str = "install";

/// The name the findings key goes by among the run's secrets.
const FINDINGS_KEY: &str = "findings_key";

/// The findings key as a `varbinary` literal, if it is 32 bytes written
/// as 64 lower-case hex digits, as the core gives it.
fn key_literal(hex: &str) -> Option<String> {
    let ok = hex.len() == 64
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    ok.then(|| format!("X'{hex}'"))
}

/// A secret's value as one SQL string literal: 1 to 256 of
/// `[A-Za-z0-9+/=._-]` (an S3 access key or secret key), so it needs no
/// quoting and cannot end the literal; `None` for anything else.
pub(crate) fn secret_literal(value: &str) -> Option<String> {
    let ok = (1..=256).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+/=._-".contains(&b));
    ok.then(|| format!("'{value}'"))
}

/// The longest document the core takes, in characters.
const MAX_CHARS: usize = 64;

/// A person's typed document, as the core's document route gives it.
#[derive(Clone, PartialEq, Eq)]
pub struct Document(String);

impl Document {
    #[must_use]
    pub fn new(text: String) -> Self {
        Self(text)
    }

    /// The document as one SQL string literal, its quotes doubled; `None`
    /// unless it is 1 to 64 characters and none a control character, as
    /// the core takes it.
    fn literal(&self) -> Option<String> {
        let n = self.0.chars().count();
        let ok = (1..=MAX_CHARS).contains(&n) && !self.0.chars().any(char::is_control);
        ok.then(|| format!("'{}'", self.0.replace('\'', "''")))
    }
}

impl std::fmt::Debug for Document {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Document(..)")
    }
}

/// The `text` placeholders' literals by name, for this attempt only.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct Texts(BTreeMap<String, String>);

impl Texts {
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// A literal the run made itself (a domains read's outcome).
    pub(crate) fn insert(&mut self, name: String, literal: String) {
        self.0.insert(name, literal);
    }
}

impl std::fmt::Debug for Texts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl<C: Core, T: Trino> TrinoEngine<C, T> {
    /// The literals of `bundle`'s `text` placeholders, the run's document
    /// asked once, and of its `key` placeholders, the findings key from the
    /// run's secrets. Nothing is asked for a bundle without them.
    pub(crate) async fn texts(
        &self,
        job: &str,
        bundle: &Bundle,
        ctx: &RunContext,
    ) -> Result<Texts, Outcome> {
        let mut texts = self.documents(job, bundle, ctx).await?;
        let of = |kind: PlaceholderType| -> Vec<&str> {
            bundle
                .placeholders
                .iter()
                .filter(|p| p.kind == kind)
                .map(|p| p.name.as_str())
                .collect()
        };
        let (keys, named) = (of(PlaceholderType::Key), of(PlaceholderType::Secret));
        if keys.is_empty() && named.is_empty() {
            return Ok(texts);
        }
        let secrets = self
            .core
            .credentials(job)
            .await
            .map_err(|e| core_down(ctx, &e))?;
        if !keys.is_empty() {
            let literal = secrets
                .iter()
                .find(|c| c.name == FINDINGS_KEY)
                .and_then(|c| key_literal(&c.current))
                .ok_or_else(|| Outcome::failed("findings_key_invalid"))?;
            for n in keys {
                texts.0.insert(n.to_string(), literal.clone());
            }
        }
        // Each by its own name; never logged, never in a report.
        for n in named {
            let literal = secrets
                .iter()
                .find(|c| c.name == n)
                .and_then(|c| secret_literal(&c.current))
                .ok_or_else(|| Outcome::failed("secret_invalid"))?;
            texts.0.insert(n.to_string(), literal);
        }
        Ok(texts)
    }

    /// The `text` placeholders' literals: the run's document.
    async fn documents(
        &self,
        job: &str,
        bundle: &Bundle,
        ctx: &RunContext,
    ) -> Result<Texts, Outcome> {
        let names: Vec<&str> = bundle
            .placeholders
            .iter()
            .filter(|p| p.kind == PlaceholderType::Text)
            .map(|p| p.name.as_str())
            .collect();
        if names.is_empty() {
            return Ok(Texts::default());
        }
        let document = match self.core.document(job).await {
            Ok(Some(d)) => d,
            // Given once already: a repeated attempt cannot look it up.
            Ok(None) => return Err(Outcome::failed("document_gone")),
            Err(e) => return Err(core_down(ctx, &e)),
        };
        let literal = document
            .literal()
            .ok_or_else(|| Outcome::failed("document_invalid"))?;
        Ok(Texts(
            names
                .into_iter()
                .map(|n| (n.to_string(), literal.clone()))
                .collect(),
        ))
    }
}

#[cfg(test)]
pub(crate) mod properties {
    use super::*;
    use proptest::prelude::*;

    /// The text of a one-quoted SQL literal: it starts and ends with `'`
    /// and every `'` inside comes doubled, so it is one literal whose value
    /// is the original.
    pub(crate) fn unquoted(literal: &str) -> Option<String> {
        let inner = literal.strip_prefix('\'')?.strip_suffix('\'')?;
        let mut out = String::new();
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\'' && chars.next() != Some('\'') {
                return None;
            }
            out.push(c);
        }
        Some(out)
    }

    proptest! {
        #[test]
        fn a_document_is_one_literal_of_itself(text in "\\PC{0,70}|['\n\t{}a]{0,10}") {
            let n = text.chars().count();
            let valid = (1..=MAX_CHARS).contains(&n) && !text.chars().any(char::is_control);
            let literal = Document::new(text.clone()).literal();
            prop_assert_eq!(literal.is_some(), valid);
            if let Some(l) = literal {
                prop_assert_eq!(unquoted(&l), Some(text));
            }
        }

        #[test]
        fn the_findings_key_is_only_64_lower_hex(hex in "[0-9a-f]{64}|[0-9a-fA-F' ]{60,66}|\\PC{0,70}") {
            let valid = hex.len() == 64
                && hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
            prop_assert_eq!(key_literal(&hex), valid.then(|| format!("X'{hex}'")));
        }
    }
}

#[cfg(test)]
mod secret_tests {
    use super::secret_literal;
    use proptest::prelude::*;

    proptest! {
        /// A literal is given only for a value that cannot leave it: no
        /// quote, no backslash, no space, nothing outside the key alphabet.
        #[test]
        fn a_secret_literal_never_ends_early(v in "\\PC{0,40}") {
            if let Some(l) = secret_literal(&v) {
                prop_assert_eq!(l, format!("'{v}'"));
                prop_assert!(!v.contains('\'') && !v.is_empty());
                prop_assert!(v.bytes().all(|b| b.is_ascii_alphanumeric() || b"+/=._-".contains(&b)));
            }
        }
    }

    #[test]
    fn keys_are_taken_quotes_are_not() {
        assert_eq!(
            secret_literal("AKIA0+/=_.-z").as_deref(),
            Some("'AKIA0+/=_.-z'")
        );
        assert!(secret_literal("a'b").is_none());
        assert!(secret_literal("").is_none());
        assert!(secret_literal(&"a".repeat(257)).is_none());
    }
}
