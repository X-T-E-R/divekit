pub use divekit_contract::MouseButton;
use tokio::time::Instant;

#[cfg(not(feature = "driver"))]
#[path = "hotkey_claims.rs"]
mod hotkey_claims;
#[cfg(not(feature = "driver"))]
pub use hotkey_claims::HotkeyClaims;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputSource {
    Physical,
    Synthetic,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InputEvent {
    pub source: InputSource,
    /// Local receipt time, used for takeover and never projected from a device clock.
    pub at: Instant,
    /// Wrapping server clock for intervals between input events only.
    pub server_time_ms: Option<u32>,
    pub kind: InputKind,
}

impl InputEvent {
    pub(crate) fn interval_since(&self, earlier: &Self) -> Option<std::time::Duration> {
        match (self.server_time_ms, earlier.server_time_ms) {
            (Some(now), Some(then)) => Some(std::time::Duration::from_millis(
                now.wrapping_sub(then).into(),
            )),
            _ => self.at.checked_duration_since(earlier.at),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum InputKind {
    /// Relative displacement in physical pixels.
    Motion {
        dx: f64,
        dy: f64,
    },
    Button {
        button: MouseButton,
        pressed: bool,
        /// The interactive overlay handles its own clicks during review.
        on_overlay: bool,
    },
    Scroll {
        delta: i32,
    },
    Key {
        key: String,
        pressed: bool,
    },
}
