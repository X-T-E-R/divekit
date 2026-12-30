//! Model-free native desktop capture, input and session control.

pub mod control;
pub mod desktop;
#[cfg(feature = "e1-server")]
pub mod e1;
#[cfg(target_os = "linux")]
pub mod session;
#[cfg(all(test, target_os = "linux"))]
#[path = "../tests/fixtures/xvfb.rs"]
mod xvfb;

pub use divekit_frame::Observation;
pub use desktop::{DesktopBackend, DesktopError, FakeDesktop, platform_desktop};
#[cfg(feature = "e1-server")]
pub use e1::{CoreDaemonServer, spawn_core_ipc_server};
