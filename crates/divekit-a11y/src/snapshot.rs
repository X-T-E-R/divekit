//! One bounded provider traversal; partial trees can retain live objects but
//! cannot establish uniqueness outside the observed fragment.
use crate::resolve::{FullPredicate, ResolveError, SavedRef, WindowKey, meaningful};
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

/// Borrowed observation without provider, actionable `Element` or outside relation handles.
#[cfg(not(feature = "semantic-actions"))]
pub struct TreeView<'a> {
    pub nodes: Vec<ReadNode<'a>>,
    pub stats: xa11y_core::CaptureStats,
    pub vanished: usize,
    pub truncated: xa11y_core::Truncation,
}

#[cfg(not(feature = "semantic-actions"))]
pub struct ReadNode<'a> {
    pub index: usize,
    pub parent: Option<usize>,
    pub depth: usize,
    pub children: &'a [usize],
    pub children_count: Option<usize>,
    pub children_truncated: bool,
    pub errors: &'a [xa11y_core::CaptureError],
    pub text: Option<&'a xa11y_core::CapturedText>,
    pub element: &'a ElementData,
}

pub(crate) fn backend(err: xa11y_core::Error) -> ResolveError {
    match err {
        xa11y_core::Error::ElementStale { .. } => ResolveError::StaleRef(err.to_string()),
        _ => ResolveError::Backend(err.to_string()),
    }
}

fn verify_root(window: &WindowKey, root: &Element) -> Result<(), ResolveError> {
    if root.pid() != Some(window.pid)
        || root
            .provider()
            .native_window(root.data())
            .map_err(backend)?
            != window.native
    {
        return Err(ResolveError::StaleRef(
            "native window or PID changed".into(),
        ));
    }
    Ok(())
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
    #[cfg(not(feature = "semantic-actions"))]
    pub fn tree(&self) -> TreeView<'_> {
        TreeView {
            nodes: self
                .capture
                .nodes
                .iter()
                .map(|node| ReadNode {
                    index: node.index,
                    parent: node.parent,
                    depth: node.depth,
                    children: &node.children,
                    children_count: node.children_count,
                    children_truncated: node.children_truncated,
                    errors: &node.errors,
                    text: node.text.as_ref(),
                    element: node.data(),
                })
                .collect(),
            stats: self.capture.stats,
            vanished: self.capture.vanished,
            truncated: self.capture.truncated,
        }
    }
    #[cfg(feature = "semantic-actions")]
    pub fn tree(&self) -> &Capture {
        &self.capture
    }
    pub fn is_complete(&self) -> bool {
        self.complete
    }
    pub fn window(&self) -> &WindowKey {
        &self.window
    }

    #[cfg(feature = "semantic-actions")]
    pub fn capture(
        window: WindowKey,
        root: &Element,
        options: &CaptureOptions,
    ) -> Result<Self, ResolveError> {
        Self::capture_native(window, root, options)
    }

    pub(crate) fn capture_native(
        window: WindowKey,
        root: &Element,
        options: &CaptureOptions,
    ) -> Result<Self, ResolveError> {
        verify_root(&window, root)?;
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

    #[cfg(not(feature = "semantic-actions"))]
    pub fn element(&self, live: &WindowKey, index: usize) -> Result<&ElementData, ResolveError> {
        self.retained(live, index).map(Element::data)
    }

    #[cfg(feature = "semantic-actions")]
    pub fn element(&self, live: &WindowKey, index: usize) -> Result<&Element, ResolveError> {
        self.retained(live, index)
    }

    fn retained(&self, live: &WindowKey, index: usize) -> Result<&Element, ResolveError> {
        self.window.verify(live)?;
        self.capture
            .nodes
            .get(index)
            .map(|node| &node.element)
            .ok_or_else(|| ResolveError::StaleRef(format!("no captured node {index}")))
    }

    /// Revalidate a retained object and its current ancestry without a second tree walk.
    /// A truncated capture still proves retained identity, but never a replacement.
    pub fn resolve(
        &self,
        live: &WindowKey,
        entry: &SavedRef,
    ) -> Result<&ElementData, ResolveError> {
        entry.window.verify(live)?;
        let stale = || ResolveError::StaleRef("retained object or owning window changed".into());
        let node = self.retained(live, entry.index.ok_or_else(stale)?)?;
        let root = self.retained(live, 0)?;
        verify_root(live, root)?;
        root.check_alive().map_err(backend)?;
        node.check_alive().map_err(backend)?;
        if entry.element_handle != Some(node.data().handle)
            || entry.retained_identity.as_ref() != Some(&node.identity().map_err(backend)?)
        {
            return Err(stale());
        }
        let root_id = root.identity().map_err(backend)?;
        let mut current = node.clone();
        let mut seen = std::collections::HashSet::new();
        loop {
            let id = current.identity().map_err(backend)?;
            if id == root_id {
                return Ok(node.data());
            }
            if !seen.insert(id) {
                return Err(stale());
            }
            current = current.parent().map_err(backend)?.ok_or_else(stale)?;
        }
    }

    /// Issue a retained ref from the existing snapshot, without another walk.
    pub fn saved_ref(
        &self,
        index: usize,
        approval_token: Option<String>,
    ) -> Result<SavedRef, ResolveError> {
        let node = self.retained(&self.window, index)?;
        let predicate = PredicateKey::of(node.data()).predicate();
        let retained_identity = node
            .identity()
            .map_err(|e| ResolveError::Backend(e.to_string()))?;
        Ok(SavedRef {
            window: self.window.clone(),
            index: Some(index),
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
    use crate::NativeWindow;
    use xa11y_core::Provider;

    #[cfg(all(
        feature = "tree",
        any(windows, target_os = "macos", target_os = "linux")
    ))]
    #[test]
    fn fusion_same_pid_windows_match_native_keys_and_revalidate_retained_nodes() {
        use crate::reader::select_root;
        for (target, other) in [
            (
                NativeWindow::Win32 { hwnd: 9 },
                NativeWindow::Win32 { hwnd: 8 },
            ),
            (
                NativeWindow::MacOs { cg_window_id: 9 },
                NativeWindow::MacOs { cg_window_id: 8 },
            ),
            (NativeWindow::X11 { xid: 9 }, NativeWindow::X11 { xid: 8 }),
            (
                NativeWindow::Wayland {
                    wayland_id: "abc".into(),
                },
                NativeWindow::Wayland {
                    wayland_id: "abd".into(),
                },
            ),
        ] {
            let provider = xa11y_core::mock::build_provider();
            let app = provider.get_children(None).unwrap().remove(0);
            let base = provider.get_children(Some(&app)).unwrap().remove(0);
            let key = WindowKey {
                pid: base.pid.unwrap(),
                native: target.clone(),
                process_instance: "first".into(),
                session_generation: 1,
            };
            let root = |native, name: &str| {
                let mut data = base.clone();
                data.name = Some(name.into());
                data.raw.insert(
                    "native_window".into(),
                    serde_json::to_value(native).unwrap(),
                );
                Element::new(data, provider.clone())
            };
            let wrong = root(other.clone(), "Other");
            let right = root(target, "Main Window");
            let options = CaptureOptions::new().max_nodes(2);
            assert!(WindowSnapshot::capture_native(key.clone(), &wrong, &options).is_err());
            assert!(select_root(&key, vec![wrong.clone()]).is_err());
            assert!(select_root(&key, vec![right.clone(), right.clone()]).is_err());
            let unbound = Element::new(base, provider.clone());
            assert!(unbound.provider().native_window(unbound.data()).is_err());
            let picked = select_root(&key, vec![wrong, unbound, right]).unwrap();
            assert_eq!(picked.name.as_deref(), Some("Main Window"));
            let snap = WindowSnapshot::capture_native(key.clone(), &picked, &options).unwrap();
            let saved = snap.saved_ref(1, None).unwrap();
            assert!(!saved.capture_proof_unique);
            assert_eq!(
                snap.resolve(&key, &saved).unwrap().name.as_deref(),
                Some("Navigation")
            );
            for changed in [
                WindowKey {
                    native: other,
                    ..key.clone()
                },
                WindowKey {
                    process_instance: "next".into(),
                    ..key.clone()
                },
                WindowKey {
                    session_generation: 2,
                    ..key.clone()
                },
            ] {
                assert!(matches!(
                    snap.resolve(&changed, &saved),
                    Err(ResolveError::StaleRef(_))
                ));
            }
            provider.remove_node("Navigation");
            assert!(matches!(
                snap.resolve(&key, &saved),
                Err(ResolveError::StaleRef(_))
            ));
        }
    }

    #[test]
    fn tuning_one_tree_many_refs_and_partial_proofs() {
        let provider = xa11y_core::mock::build_provider();
        let app = provider.get_children(None).unwrap().remove(0);
        let mut data = provider.get_children(Some(&app)).unwrap().remove(0);
        data.raw.insert(
            "native_window".into(),
            serde_json::json!({"platform":"win32","hwnd":9}),
        );
        let root = Element::new(data, provider.clone());
        let key = WindowKey {
            pid: 1234,
            process_instance: "first".into(),
            native: NativeWindow::Win32 { hwnd: 9 },
            session_generation: 1,
        };
        let snapshot =
            WindowSnapshot::capture_native(key.clone(), &root, &CaptureOptions::new()).unwrap();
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
        let mut data = provider.get_children(Some(&app)).unwrap().remove(0);
        data.raw.insert(
            "native_window".into(),
            serde_json::json!({"platform":"win32","hwnd":9}),
        );
        let root = Element::new(data, provider);
        for opts in [
            CaptureOptions::new().max_depth(1),
            CaptureOptions::new().max_nodes(2),
        ] {
            let partial = WindowSnapshot::capture_native(key.clone(), &root, &opts).unwrap();
            assert!(!partial.complete);
            assert!(partial.capture.truncated.any());
            assert!(!partial.saved_ref(0, None).unwrap().capture_proof_unique);
        }
    }
}
