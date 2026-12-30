//! One bounded provider traversal; partial trees can retain live objects but
//! cannot establish uniqueness outside the observed fragment.
use crate::resolve::{FullPredicate, NativeWindow, ResolveError, SavedRef, WindowKey, meaningful};
use std::collections::HashMap;
use xa11y_core::{Capture, CaptureOptions, Element, ElementData, Role};

#[derive(Hash, Eq, PartialEq)]
struct PredicateKey<'a>(Role, [Option<&'a str>; 3]);

impl<'a> PredicateKey<'a> {
    fn of(node: &'a ElementData) -> Self {
        let value = |key: &str| meaningful(node.raw.get(key).and_then(serde_json::Value::as_str));
        Self(
            node.role,
            [
                meaningful(node.name.as_deref()),
                value("automation_id"),
                value("class_name"),
            ],
        )
    }

    fn predicate(&self) -> FullPredicate {
        let [name, automation_id, class_name] = self.1.map(|s| s.map(str::to_owned));
        FullPredicate {
            role: self.0,
            name,
            automation_id,
            class_name,
        }
    }
}

pub struct WindowSnapshot {
    window: WindowKey,
    capture: Capture,
    complete: bool,
    matches: Vec<usize>,
}

pub(crate) fn complete(capture: &Capture) -> bool {
    !capture.truncated.any()
        && capture.vanished == 0
        && capture
            .nodes
            .iter()
            .all(|n| !n.children_truncated && n.errors.is_empty())
}

impl WindowSnapshot {
    pub fn tree(&self) -> &Capture {
        &self.capture
    }
    pub fn is_complete(&self) -> bool {
        self.complete
    }
    pub fn window(&self) -> &WindowKey {
        &self.window
    }

    pub fn capture(
        window: WindowKey,
        root: &Element,
        options: &CaptureOptions,
    ) -> Result<Self, ResolveError> {
        if root.data().pid.is_some_and(|pid| pid != window.pid) {
            return Err(ResolveError::StaleRef("window PID changed".into()));
        }
        let capture = root
            .capture(options)
            .map_err(|err| ResolveError::Backend(err.to_string()))?;
        let complete = complete(&capture);
        let mut counts = HashMap::new();
        for node in &capture.nodes {
            let PredicateKey(role, fields) = PredicateKey::of(node.data());
            // Missing predicate fields are wildcards, not constraints on a candidate.
            let present = fields.iter().enumerate().fold(0, |mask, (i, field)| {
                mask | (usize::from(field.is_some()) << i)
            });
            let mut mask = present;
            loop {
                let key = PredicateKey(
                    role,
                    std::array::from_fn(|i| {
                        if mask & (1 << i) == 0 {
                            None
                        } else {
                            fields[i]
                        }
                    }),
                );
                *counts.entry(key).or_insert(0) += 1;
                if mask == 0 {
                    break;
                }
                mask = (mask - 1) & present;
            }
        }
        let matches = capture
            .nodes
            .iter()
            .map(|node| counts[&PredicateKey::of(node.data())])
            .collect();
        Ok(Self {
            window,
            capture,
            complete,
            matches,
        })
    }

    pub fn match_count(&self, index: usize) -> Option<usize> {
        self.matches.get(index).copied()
    }

    /// Inspect a retained node only within the original process/window/bus scope.
    pub fn element(&self, live: &WindowKey, index: usize) -> Result<&Element, ResolveError> {
        self.window.verify(live)?;
        self.capture
            .nodes
            .get(index)
            .map(|node| &node.element)
            .ok_or_else(|| ResolveError::StaleRef(format!("no captured node {index}")))
    }

    /// Issue a compatibility ref from the existing snapshot, without another walk.
    pub fn saved_ref(
        &self,
        index: usize,
        approval_token: Option<String>,
    ) -> Result<SavedRef, ResolveError> {
        let NativeWindow::Win32 { hwnd } = self.window.native else {
            return Err(ResolveError::Backend(
                "SavedRef requires a Win32 window".into(),
            ));
        };
        let node = self.element(&self.window, index)?;
        let predicate = PredicateKey::of(node.data()).predicate();
        let retained_identity = node
            .identity()
            .map_err(|e| ResolveError::Backend(e.to_string()))?;
        Ok(SavedRef {
            window_hwnd: hwnd,
            pid: self.window.pid,
            element_handle: Some(node.data().handle),
            retained_identity: Some(retained_identity),
            role: predicate.role,
            name: predicate.name,
            automation_id: predicate.automation_id,
            class_name: predicate.class_name,
            capture_proof_unique: self.complete && self.matches[index] == 1,
            approval_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xa11y_core::Provider;

    #[test]
    fn tuning_one_tree_many_refs_and_partial_proofs() {
        let provider = xa11y_core::mock::build_provider();
        let app = provider.get_children(None).unwrap().remove(0);
        let root = Element::new(
            provider.get_children(Some(&app)).unwrap().remove(0),
            provider.clone(),
        );
        let key = WindowKey {
            pid: 1234,
            process_instance: "first".into(),
            native: NativeWindow::Win32 { hwnd: 9 },
            session_generation: 1,
        };
        let snapshot = WindowSnapshot::capture(key.clone(), &root, &CaptureOptions::new()).unwrap();
        assert_eq!(snapshot.capture.nodes.len(), 12);
        assert_eq!(snapshot.capture.stats.children_reads, 12);
        assert!(snapshot.complete);
        provider.fail_children(
            "Main Window",
            xa11y_core::Error::platform(-1, "no second walk"),
        );
        for i in 0..12 {
            let entry = snapshot.saved_ref(i, None).unwrap();
            let count = snapshot
                .capture
                .nodes
                .iter()
                .filter(|n| entry.predicate().matches(n.data()))
                .count();
            assert_eq!(snapshot.match_count(i), Some(count));
            assert!(entry.capture_proof_unique);
        }
        let mut other = key.clone();
        other.session_generation += 1;
        assert!(snapshot.element(&other, 0).is_err());
        let provider = xa11y_core::mock::build_provider();
        let app = provider.get_children(None).unwrap().remove(0);
        let root = Element::new(app, provider);
        for opts in [
            CaptureOptions::new().max_depth(1),
            CaptureOptions::new().max_nodes(2),
        ] {
            let partial = WindowSnapshot::capture(key.clone(), &root, &opts).unwrap();
            assert!(!partial.complete);
            assert!(partial.capture.truncated.any());
            assert!(!partial.saved_ref(0, None).unwrap().capture_proof_unique);
        }
    }
}
