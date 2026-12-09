//! Which statements of a bundle may run beside each other. A statement
//! with `needs` starts once each statement it names and every earlier
//! statement without `needs` (a barrier) ended; a barrier starts once
//! every earlier statement ended. A bundle without `needs` runs one
//! statement after another, as bundles always did.

use crate::bundle::{Bundle, Expects};

#[derive(Debug, Clone)]
pub(crate) struct Plan {
    /// Per statement, the earlier statements it waits for by `needs`;
    /// `None` for a barrier.
    needs: Vec<Option<Vec<usize>>>,
    /// Per statement, the last barrier before it.
    barrier: Vec<Option<usize>>,
}

impl Plan {
    /// The bundle's plan; `None` when a `needs` names a statement that is
    /// not an earlier one.
    pub(crate) fn of(bundle: &Bundle) -> Option<Self> {
        let at =
            |id: &str, before: usize| bundle.statements[..before].iter().position(|s| s.id == id);
        let mut needs = Vec::with_capacity(bundle.statements.len());
        let mut barrier = Vec::with_capacity(bundle.statements.len());
        let mut last = None;
        for (i, st) in bundle.statements.iter().enumerate() {
            barrier.push(last);
            match &st.needs {
                None => {
                    needs.push(None);
                    last = Some(i);
                }
                Some(names) => {
                    let found: Option<Vec<usize>> = names.iter().map(|n| at(n, i)).collect();
                    needs.push(Some(found?));
                }
            }
        }
        Some(Self { needs, barrier })
    }

    /// Whether statement `i` waits for every earlier one.
    pub(crate) fn is_barrier(&self, i: usize) -> bool {
        self.needs[i].is_none()
    }

    /// Whether statement `source` has ended whenever statement `i` starts.
    pub(crate) fn ended_before(&self, i: usize, source: usize) -> bool {
        if source >= i {
            return false;
        }
        match &self.needs[i] {
            None => true,
            Some(needs) => self.barrier[i].is_some_and(|b| source <= b) || needs.contains(&source),
        }
    }

    /// Whether statement `i` may start: `ended[j]` for each statement that
    /// ended, `prefix` the first that has not.
    pub(crate) fn ready(&self, i: usize, ended: &[bool], prefix: usize) -> bool {
        match &self.needs[i] {
            None => prefix >= i,
            Some(needs) => {
                self.barrier[i].is_none_or(|b| ended[b]) && needs.iter().all(|n| ended[*n])
            }
        }
    }

    /// Where a repeated attempt starts when the one before had ended the
    /// first `from` statements. After a barrier, there. Within statements
    /// run side by side some after `from` may have ended too: their stretch
    /// is run again from its start when it only reads and deletes (a
    /// count, then the delete it guards, can be issued again); one with an
    /// insert starts the job over (a bundle that runs side by side undoes
    /// an earlier attempt first; an insert must not run twice).
    pub(crate) fn resume(&self, bundle: &Bundle, from: usize) -> usize {
        if from >= self.needs.len() || self.needs[from].is_none() {
            return from;
        }
        let start = self.barrier[from].map_or(0, |b| b + 1);
        let end = (from..self.needs.len())
            .find(|j| self.needs[*j].is_none())
            .unwrap_or(self.needs.len());
        let inserts = bundle.statements[start..end].iter().any(|s| {
            matches!(&s.expects, Expects::Count { update_types }
                if update_types.iter().any(|u| u != "DELETE"))
        });
        if inserts {
            0
        } else {
            start
        }
    }
}
