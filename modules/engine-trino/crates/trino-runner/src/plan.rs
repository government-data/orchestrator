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

#[cfg(test)]
mod properties {
    use super::*;
    use proptest::prelude::*;

    /// What a generated statement writes or reads.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Does {
        Insert,
        Delete,
        Read,
        Done,
    }

    fn does() -> impl Strategy<Value = Does> {
        prop_oneof![
            Just(Does::Insert),
            Just(Does::Delete),
            Just(Does::Read),
            Just(Does::Done)
        ]
    }

    /// Per statement: a barrier (`None`) or its needs (bits of earlier
    /// statements), and what it does.
    type Shape = Vec<(Option<u8>, Does)>;

    fn bundle(shape: &Shape) -> Bundle {
        let statements: Vec<serde_json::Value> = shape
            .iter()
            .enumerate()
            .map(|(i, (needs, does))| {
                let expects = match does {
                    Does::Insert => serde_json::json!({"kind": "count", "update_types": ["INSERT"]}),
                    Does::Delete => serde_json::json!({"kind": "count", "update_types": ["DELETE"]}),
                    Does::Read => serde_json::json!({
                        "kind": "rows", "columns": [["n", "bigint"]], "max_rows": 1
                    }),
                    Does::Done => serde_json::json!({"kind": "done"}),
                };
                let mut st = serde_json::json!({"id": format!("s{i}"), "sql": "SELECT 1", "expects": expects});
                if let Some(bits) = needs {
                    let names: Vec<String> = (0..i)
                        .filter(|j| bits & (1 << j) != 0)
                        .map(|j| format!("s{j}"))
                        .collect();
                    st["needs"] = serde_json::json!(names);
                }
                st
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "job_id": "j", "kind": "evaluate", "dataset": null, "cut": null,
            "attempt": 1, "run_id": null, "run_seq": null, "catalog_commit": null,
            "compiler_version": "t", "statements": statements
        }))
        .unwrap()
    }

    fn shape() -> impl Strategy<Value = Shape> {
        proptest::collection::vec((proptest::option::of(any::<u8>()), does()), 1..8)
    }

    /// Whether `i` may start by the plan's rule, read from the shape alone:
    /// a barrier once every earlier statement ended; one with needs once
    /// each it names and every earlier barrier ended.
    fn may_start(shape: &Shape, i: usize, ended: &[bool]) -> bool {
        match shape[i].0 {
            None => ended[..i].iter().all(|e| *e),
            Some(bits) => (0..i).all(|j| {
                let named = j < 8 && bits & (1 << j) != 0;
                let barrier = shape[j].0.is_none();
                !(named || barrier) || ended[j]
            }),
        }
    }

    fn prefix(ended: &[bool]) -> usize {
        ended.iter().position(|e| !e).unwrap_or(ended.len())
    }

    proptest! {
        /// Run a plan in a random order, stop it anywhere, resume it: no
        /// statement ever starts before what it waits for, and a resumed
        /// attempt never runs an insert that already ran unless it starts
        /// the job over.
        #[test]
        fn statements_wait_and_inserts_never_run_twice(
            shape in shape(),
            choices in proptest::collection::vec(any::<u16>(), 0..40),
        ) {
            let b = bundle(&shape);
            let plan = Plan::of(&b).unwrap();
            let n = shape.len();
            let (mut ended, mut running) = (vec![false; n], Vec::<usize>::new());
            let mut launched = vec![false; n];
            for c in choices {
                let p = prefix(&ended);
                for i in 0..n {
                    prop_assert_eq!(
                        plan.ready(i, &ended, p),
                        may_start(&shape, i, &ended),
                        "statement {} with {:?}", i, ended
                    );
                }
                let startable: Vec<usize> = (0..n)
                    .filter(|i| !launched[*i] && may_start(&shape, *i, &ended))
                    .collect();
                let pick = usize::from(c) % (startable.len() + running.len()).max(1);
                if pick < startable.len() {
                    launched[startable[pick]] = true;
                    running.push(startable[pick]);
                } else if !running.is_empty() {
                    let j = running.swap_remove(pick - startable.len());
                    ended[j] = true;
                }
            }
            // The attempt stops here; the next resumes from the prefix.
            let from = prefix(&ended);
            let r = plan.resume(&b, from);
            prop_assert!(r <= from);
            if from < n && shape[from].0.is_none() {
                prop_assert_eq!(r, from);
            }
            if r > 0 {
                // The statement at `from` itself may have been under way: a
                // repeated attempt runs it again, as a sequential bundle
                // always did. Any other that started is past the point.
                for j in r..n {
                    let ran = ended[j] || (launched[j] && j != from);
                    prop_assert!(
                        !(ran && shape[j].1 == Does::Insert),
                        "insert {} would run again from {}", j, r
                    );
                }
            }
        }
    }
}
