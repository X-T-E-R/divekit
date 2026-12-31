//! RustCUA cross-platform accessibility facade over the lockstep `xa11y` crates (`=0.16.4`).
//!
//! This crate owns:
//! - Re-exporting the canonical `xa11y_core` provider, element, and `NodeIdentity` primitives;
//! - Saved-ref resolution with explicit `RefLanding::{Original, Replacement}` tracking (`resolve`);
//! - Windows single-UIA-instance action bridge (`win32_uia_bridge`) and WGC/DXGI window capture
//!   extensions (`win32_capture`).

#[cfg(all(feature = "tree", not(feature = "semantic-actions")))]
/// Tree-only users cannot reach the semantic provider or invoke retained nodes.
/// ```compile_fail
/// use divekit_a11y::Provider;
/// ```
/// ```compile_fail
/// use divekit_a11y::xa11y_core;
/// ```
/// ```compile_fail
/// fn invoke(s: &divekit_a11y::WindowSnapshot) { s.tree().nodes[0].press().unwrap(); }
/// ```
/// ```compile_fail
/// fn invoke(s: &divekit_a11y::WindowSnapshot) { s.element(s.window(), 0).unwrap().press().unwrap(); }
/// ```
/// ```compile_fail
/// use divekit_a11y::win32_uia_bridge;
/// ```
mod readonly_contract {}

pub mod resolve;
#[cfg(feature = "semantic-actions")]
pub use xa11y_core::{self, Element, Provider};
#[cfg(all(
    feature = "tree",
    any(windows, target_os = "macos", target_os = "linux")
))]
mod reader;
pub mod snapshot;
#[cfg(all(
    feature = "tree",
    any(windows, target_os = "macos", target_os = "linux")
))]
pub use reader::TreeReader;
pub use resolve::{NativeWindow, RefEvidence, WindowKey};
pub use snapshot::WindowSnapshot;

#[cfg(all(target_os = "windows", feature = "capture"))]
pub mod win32_capture;

#[cfg(all(target_os = "windows", feature = "semantic-actions"))]
pub mod win32_host;

#[cfg(all(target_os = "windows", feature = "semantic-actions"))]
pub mod win32_uia_bridge;

pub use xa11y_core::{
    CaptureOptions, CancelToken, Delivery, ElementData, Error as A11yError, NodeIdentity, Rect as A11yRect,
    Result as A11yResult, Role,
};

#[cfg(all(target_os = "windows", feature = "physical-input"))]
pub use xa11y_windows::WindowsInputProvider;
#[cfg(all(target_os = "windows", feature = "capture"))]
pub use xa11y_windows::WindowsScreenshot;
#[cfg(all(target_os = "windows", feature = "semantic-actions"))]
pub use xa11y_windows::{self, WindowsProvider};

#[cfg(all(target_os = "macos", feature = "semantic-actions"))]
pub use xa11y_macos;

#[cfg(all(target_os = "linux", feature = "semantic-actions"))]
pub use xa11y_linux;
/// A host started outside the graphical session names its X11 server here instead of through `DISPLAY`.
#[cfg(all(target_os = "linux", feature = "tree"))]
pub use xa11y_linux::{X11Connector, set_x11_connector};

/// Upstream `xa11y` commit pinned for this four-crate import.
pub const XA11Y_UPSTREAM_COMMIT: &str = "1d834b4f421bcc25d6fa1bf39f0c255d3d00612c";

/// Exact lockstep version shared across `xa11y-{core,windows,macos,linux}`.
pub const XA11Y_LOCKSTEP_VERSION: &str = "0.16.4";
