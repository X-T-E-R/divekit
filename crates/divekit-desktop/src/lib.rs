//! Model-free native desktop capture, input and session control.

#[cfg(feature = "driver")]
pub mod control;
#[cfg(feature = "driver")]
pub mod desktop;

#[cfg(all(feature = "input-events", not(feature = "driver")))]
#[path = "control/coexistence.rs"]
pub mod control;
#[cfg(all(feature = "input-events", not(feature = "driver")))]
#[path = "desktop/events.rs"]
pub mod desktop;

#[cfg(feature = "input-monitor")]
pub mod input_monitor;

#[cfg(feature = "input-events")]
pub mod input_events {
    pub use crate::control::{GlobalHotkeyEvent, PhysicalInputAction, PhysicalInputTracker};
    pub use crate::desktop::{InputEvent, InputKind, InputSource};
    pub use divekit_contract::{CoexistencePolicy, MouseButton, SessionState};
}
#[cfg(feature = "e1-server")]
pub mod e1;
#[cfg(all(feature = "driver", target_os = "linux"))]
pub mod session;
#[cfg(all(feature = "driver", test, target_os = "linux"))]
#[path = "../tests/fixtures/xvfb.rs"]
mod xvfb;

#[cfg(feature = "driver")]
pub use desktop::{DesktopBackend, DesktopError, FakeDesktop, platform_desktop};
#[cfg(feature = "driver")]
pub use divekit_frame::Observation;
#[cfg(feature = "e1-server")]
pub use e1::{CoreDaemonServer, spawn_core_ipc_server};
