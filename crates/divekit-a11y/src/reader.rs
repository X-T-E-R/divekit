use crate::{A11yResult, CaptureOptions, WindowKey, WindowSnapshot, resolve::ResolveError};
use std::sync::Arc;
use xa11y_core::Element;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use xa11y_core::{App, Provider};
#[cfg(target_os = "linux")]
use xa11y_linux::LinuxProvider as Platform;
#[cfg(target_os = "macos")]
use xa11y_macos::MacOSProvider as Platform;
#[cfg(windows)]
use xa11y_windows::WindowsProvider as Platform;

/// Blocking, read-only native accessibility client. Keep it on the host's AX worker.
/// Only the value-level window key and observation data cross the facade.
pub struct TreeReader(Arc<Platform>);

impl TreeReader {
    pub fn new() -> A11yResult<Self> {
        Platform::new().map(|provider| Self(Arc::new(provider)))
    }

    pub fn capture(
        &self,
        window: WindowKey,
        options: &CaptureOptions,
    ) -> Result<WindowSnapshot, ResolveError> {
        #[cfg(windows)]
        let root = {
            let hwnd = window.win32_hwnd()?;
            let data = self
                .0
                .window_root_element(hwnd)
                .map_err(crate::snapshot::backend)?;
            Element::new(data, self.0.clone())
        };
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let root = {
            let app = self
                .0
                .app_by_pid(window.pid)
                .map_err(crate::snapshot::backend)?;
            let candidates = App::from_data(self.0.clone(), app)
                .windows()
                .map_err(crate::snapshot::backend)?;
            select_root(&window, candidates)?
        };
        WindowSnapshot::capture_native(window, &root, options)
    }
}

#[cfg(any(test, target_os = "macos", target_os = "linux"))]
pub(crate) fn select_root(
    window: &WindowKey,
    candidates: Vec<Element>,
) -> Result<Element, ResolveError> {
    let mut matched = None;
    for root in candidates {
        if root.pid() != Some(window.pid) {
            continue;
        }
        match root.provider().native_window(root.data()) {
            Ok(native) if native == window.native => {
                if matched.replace(root).is_some() {
                    return Err(ResolveError::AmbiguousTarget {
                        count: 2,
                        detail: "multiple accessibility roots for native window".into(),
                    });
                }
            }
            // An unrelated top-level with no native binding is not evidence for this one.
            Ok(_)
            | Err(xa11y_core::Error::ElementStale { .. } | xa11y_core::Error::Unsupported { .. }) =>
                {}
            Err(err) => return Err(crate::snapshot::backend(err)),
        }
    }
    matched.ok_or_else(|| {
        ResolveError::StaleRef(format!(
            "no exact accessibility root for {:?}",
            window.native
        ))
    })
}
