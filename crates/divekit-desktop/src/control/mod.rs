//! E1 owner, authorization, hotkeys and shared desktop operations.

#[path = "owner/authority.rs"]
pub mod authority;
#[path = "owner/holder_process.rs"]
pub(crate) mod holder_process;
pub mod browser;
pub mod claim;
pub mod coexistence;
pub mod core_runtime;
pub mod desktop_ops;
pub mod idempotency;
pub mod monitor_health;

pub use authority::{
    Authority, ExecutionEpoch, GrantId, GrantLease, GrantOwner, LeaseError, ProposalOrigin,
};
pub use browser::{BrowserRuntime, BrowserServiceAdapter, BrowserStopHub, BrowserStopSnapshot};
pub use claim::{ClaimError, DesktopClaim};
pub use coexistence::{
    DOUBLE_ESCAPE_WINDOW, GlobalHotkeyEvent, PHYSICAL_KEY_ALT, PHYSICAL_KEY_ALT_T,
    PHYSICAL_KEY_ESCAPE, PHYSICAL_KEY_T, PhysicalInputAction, PhysicalInputTracker,
    canonical_hotkey_display, normalize_hotkey_chord, requires_physical_monitor,
    should_pause_on_monitor_failure,
};
pub use core_runtime::{
    CoreControlConfig, CoreControlError, CoreControlHandle, CoreResultMsg, CoreSessionEvent,
    CoreTimings, SessionBoundary,
};
pub use monitor_health::{HotkeyMonitorFault, HotkeyMonitorHealth, HotkeyMonitorState};
pub use divekit_contract::{
    ActionPacing, ClientIdentity, CoexistencePolicy, CommandOutcome, ControlStatus, Envelope,
    ExecutionMode, InputDomain, LeaseToken, OperationMode, SessionResetOutcome, SessionResetReason,
    SessionState, StopReport,
};

#[cfg(feature = "desktop-direct")]
mod open_url;
