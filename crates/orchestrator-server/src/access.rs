//! Whether a person may see a module's folder or flow (quality decision
//! 0118, "Permissions"): the module names an action of its own on one of
//! its resources (`quality:ViewSources` on `source/erp`), and the core's
//! `/v1/iam/effective?…&also=<action>` answers the person's statements on
//! it (or `everything`, the `admin` role). Evaluated as the core's IAM
//! evaluates them (deny unless a statement allows, an explicit deny wins;
//! `*` stands for any run of characters). A resource ending in `/*` asks for
//! every resource of that kind, those to come included: allowed on all and
//! denied on none. Pure: no I/O.

use serde::Deserialize;

/// Allow or deny.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum Effect {
    Allow,
    Deny,
}

/// One statement, its actions and resources as patterns.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Statement {
    pub effect: Effect,
    pub actions: Vec<String>,
    pub resources: Vec<String>,
}

impl Statement {
    fn speaks_of(&self, action: &str) -> bool {
        self.actions.iter().any(|p| glob(p, action))
    }
}

/// What a person holds on resources, as the core answered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Held {
    pub everything: bool,
    pub statements: Vec<Statement>,
}

impl Held {
    /// Whether `action` on `resource` is allowed; `<kind>/*` asks for every
    /// resource of the kind.
    #[must_use]
    pub fn can(&self, action: &str, resource: &str) -> bool {
        if self.everything {
            return true;
        }
        if let Some(kind) = resource.strip_suffix("/*") {
            return self.every(action, kind);
        }
        let mut allowed = false;
        for s in &self.statements {
            if s.speaks_of(action) && s.resources.iter().any(|r| glob(r, resource)) {
                match s.effect {
                    Effect::Deny => return false,
                    Effect::Allow => allowed = true,
                }
            }
        }
        allowed
    }

    /// Allowed on every resource of `kind` and denied on none that may be
    /// one.
    fn every(&self, action: &str, kind: &str) -> bool {
        let prefix = format!("{kind}/");
        let any = format!("{prefix}{}", self.fresh());
        let all = self.resources(action, Effect::Allow).any(|r| glob(r, &any));
        all && !self
            .resources(action, Effect::Deny)
            .any(|r| may_start(r, &prefix))
    }

    fn resources<'a>(
        &'a self,
        action: &'a str,
        effect: Effect,
    ) -> impl Iterator<Item = &'a String> {
        self.statements
            .iter()
            .filter(move |s| s.effect == effect && s.speaks_of(action))
            .flat_map(|s| s.resources.iter())
    }

    /// A character none of the statements' patterns holds.
    fn fresh(&self) -> char {
        let used = |c: char| {
            self.statements
                .iter()
                .flat_map(|s| s.actions.iter().chain(s.resources.iter()))
                .any(|p| p.contains(c))
        };
        ('\u{E000}'..='\u{F8FF}')
            .find(|c| !used(*c))
            .unwrap_or('\u{10FFFD}')
    }
}

/// Whether `pattern` matches some text that starts with `prefix`.
fn may_start(pattern: &str, prefix: &str) -> bool {
    let mut p = pattern.chars();
    for c in prefix.chars() {
        match p.next() {
            Some('*') => return true,
            Some(x) if x == c => {}
            _ => return false,
        }
    }
    true
}

/// Whether `text` matches `pattern`, where `*` stands for any run of
/// characters (none included). Case-sensitive.
#[must_use]
pub(crate) fn glob(pattern: &str, text: &str) -> bool {
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut i, mut j) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while j < t.len() {
        if i < p.len() && p[i] == '*' {
            star = Some((i, j));
            i += 1;
        } else if i < p.len() && p[i] == t[j] {
            i += 1;
            j += 1;
        } else if let Some((si, sj)) = star {
            i = si + 1;
            j = sj + 1;
            star = Some((si, sj + 1));
        } else {
            return false;
        }
    }
    p[i..].iter().all(|c| *c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn st(effect: Effect, actions: &[&str], resources: &[&str]) -> Statement {
        Statement {
            effect,
            actions: actions.iter().map(|s| (*s).into()).collect(),
            resources: resources.iter().map(|s| (*s).into()).collect(),
        }
    }

    fn held(statements: Vec<Statement>) -> Held {
        Held {
            everything: false,
            statements,
        }
    }

    #[test]
    fn one_source_is_seen_by_whoever_holds_it_and_a_deny_wins() {
        let h = held(vec![
            st(Effect::Allow, &["quality:ViewSources"], &["source/sql*"]),
            st(Effect::Deny, &["quality:*"], &["source/sqlprod"]),
        ]);
        assert!(h.can("quality:ViewSources", "source/sqlserver"));
        assert!(!h.can("quality:ViewSources", "source/sqlprod"));
        assert!(!h.can("quality:ViewSources", "source/files"));
        assert!(!h.can("quality:ManageSources", "source/sqlserver"));
        assert!(
            !h.can("quality:ViewSources", "source/*"),
            "not every source"
        );
        assert!(!Held::default().can("quality:ViewSources", "source/x"));
        let admin = Held {
            everything: true,
            statements: vec![],
        };
        assert!(admin.can("quality:ViewSources", "source/*"));
    }

    #[test]
    fn every_resource_of_a_kind_needs_an_allow_on_all_and_no_deny_that_reaches_one() {
        let all = st(Effect::Allow, &["quality:View*"], &["*"]);
        assert!(held(vec![all.clone()]).can("quality:ViewSources", "source/*"));
        let kind = st(Effect::Allow, &["quality:ViewSources"], &["source/*"]);
        assert!(held(vec![kind]).can("quality:ViewSources", "source/*"));
        for deny in ["source/prod", "sour*", "*/prod"] {
            let h = held(vec![all.clone(), st(Effect::Deny, &["quality:*"], &[deny])]);
            assert!(!h.can("quality:ViewSources", "source/*"), "{deny}");
        }
        let h = held(vec![all, st(Effect::Deny, &["quality:*"], &["dataset/x"])]);
        assert!(h.can("quality:ViewSources", "source/*"));
    }

    /// `pattern` matches `text`, by plain recursion.
    fn matches(p: &[char], t: &[char]) -> bool {
        match (p.first(), t.first()) {
            (None, None) => true,
            (Some('*'), _) => matches(&p[1..], t) || (!t.is_empty() && matches(p, &t[1..])),
            (Some(a), Some(b)) if a == b => matches(&p[1..], &t[1..]),
            _ => false,
        }
    }

    proptest! {
        #[test]
        fn glob_agrees_with_plain_recursion(p in "[ab*]{0,6}", t in "[ab]{0,6}") {
            let (pc, tc): (Vec<char>, Vec<char>) = (p.chars().collect(), t.chars().collect());
            prop_assert_eq!(glob(&p, &t), matches(&pc, &tc));
        }
    }
}
