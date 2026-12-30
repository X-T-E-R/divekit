//! Canonical model-free DTOs for the four Kiki/Dive semantic surfaces
//! (Catalog & Lifecycle, Control & Input, Observation & Streaming, and
//! Derived Compatibility Views).
//!
//! Aligned 1:1 with `unified_dive_design_63a.md` (§2.3, §4.2–4.4, §6.1, §7).

use std::collections::BTreeMap;
pub use divekit_core::model::*;
pub use divekit_contract::runtime_event::ActionTraceStep;
pub type ActionTraceEvent = divekit_contract::runtime_event::ActionTraceEvent<Binding>;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Protocol version spoken by the versioned `divekit-devices` sub-endpoint IPC.
pub const DEVICE_IPC_PROTOCOL_VERSION: u32 = 1;

/// How this target entered the directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetOrigin {
    System,
    Saved,
    Discovered,
    Paired,
    EphemeralWindow,
}

/// Discovery / reachability presence, strictly separated from [`ConnectionPhase`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetPresence {
    Configured,
    Paired,
    Discovered,
    Online,
    Offline,
    Unknown,
}

/// Connection lifecycle phase for a target session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionPhase {
    Detached,
    Connecting,
    Verifying,
    Ready,
    NeedsAuth,
    Stopped,
    Ambiguous,
    Degraded,
    Lost,
    Disconnecting,
}

/// Non-secret endpoint/routing descriptor for a target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetEndpoint {
    pub kind: String,
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_id: Option<String>,
}

/// Live connection state attached to a [`TargetRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionState {
    pub phase: ConnectionPhase,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl Default for ConnectionState {
    fn default() -> Self {
        Self {
            phase: ConnectionPhase::Detached,
            generation: 0,
            live_ref: None,
            transport: None,
            reason: None,
        }
    }
}

/// Canonical directory record for a target device (63A §4.2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TargetRecord {
    pub key: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub kind: DeviceKind,
    pub label: String,
    pub origin: TargetOrigin,
    pub saved: bool,
    #[serde(default)]
    pub endpoints: Vec<TargetEndpoint>,
    pub presence: TargetPresence,
    pub connection: ConnectionState,
    pub caps: CapabilityState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_verified_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub geometry: Option<TargetGeometry>,
    #[serde(default)]
    pub input_domains: Vec<PhysicalDomainKey>,
    pub control: ControlState,
    pub revision: u64,
}

/// Freshness indicator for L0 snapshots (zero external probe).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotFreshness {
    Fresh,
    Stale,
    Cold,
    Refreshing,
}

/// Normalize an omitted/blank scope name into the single canonical `"default"` scope.
#[must_use]
pub fn normalize_scope(scope: &str) -> String {
    let trimmed = scope.trim();
    if trimmed.is_empty() {
        "default".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Scope selector for `snapshot(scope)` and target selection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogScope {
    #[serde(default = "default_scope_name")]
    pub scope: String,
}

impl Default for CatalogScope {
    fn default() -> Self {
        Self {
            scope: default_scope_name(),
        }
    }
}

fn default_scope_name() -> String {
    "default".to_owned()
}

/// Configurable capacity and pacing knobs for [`crate::DeviceRuntime`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeConfig {
    /// Retention capacity per idempotency ledger and per target's issued writer references (0 = unlimited).
    pub dedup_capacity: usize,
    /// Bounded broadcast/history ring size for `watch(after_rev)` before issuing `WatchEvent::Reset`.
    pub watch_history_capacity: usize,
    /// Default screen producer FPS when an offer omits `fps`.
    pub default_screen_fps: u32,
    /// Bounded per-adapter timeout in milliseconds when concurrently flushing held inputs
    /// on emergency stop, takeover, or lease release (`0` disables timeout).
    #[serde(default = "default_release_inputs_timeout_ms")]
    pub release_inputs_timeout_ms: u64,
}

fn default_release_inputs_timeout_ms() -> u64 {
    750
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            dedup_capacity: 2048,
            watch_history_capacity: 256,
            default_screen_fps: 15,
            release_inputs_timeout_ms: default_release_inputs_timeout_ms(),
        }
    }
}

/// Response from L0 `snapshot(scope)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SnapshotResponse {
    pub runtime_instance: Uuid,
    pub rev: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected: Option<String>,
    pub records: Vec<TargetRecord>,
    pub freshness: SnapshotFreshness,
    pub emergency_latched: bool,
    pub emergency_epoch: u64,
    /// Per-adapter last discovery/refresh failure reasons (cleared when the adapter succeeds).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub adapter_errors: BTreeMap<String, String>,
}

/// Directory watch delta emitted by `watch(after_rev)` (with explicit `Reset` on lag).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WatchEvent {
    Upsert {
        rev: u64,
        record: TargetRecord,
    },
    Remove {
        rev: u64,
        key: String,
    },
    Selection {
        rev: u64,
        scope: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected: Option<String>,
    },
    Emergency {
        rev: u64,
        latched: bool,
        epoch: u64,
        reason: String,
    },
    Reset {
        snapshot: SnapshotResponse,
    },
}

/// Target lifecycle operations exposed by Surface 1 (`lifecycle`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleOp {
    Refresh,
    Select,
    Pair,
    Connect,
    Disconnect,
    Reconnect,
    Forget,
    Bind,
    OpenClient,
}

/// Request envelope for target lifecycle operations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleRequest {
    pub target: String,
    pub op: LifecycleOp,
    pub owner: String,
    pub call_id: String,
    #[serde(default = "default_scope_name")]
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Optional explicit non-blocking wait budget (0 = return `pending` immediately if async).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
}

/// Terminal or in-flight status of a lifecycle operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleStatus {
    Ready,
    Pending,
    Cancelled,
    Unknown,
    Failed,
}

/// Receipt returned by `lifecycle(...)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LifecycleReceipt {
    pub operation_id: Uuid,
    pub status: LifecycleStatus,
    pub target_key: String,
    pub op: LifecycleOp,
    pub coalesced: bool,
    pub deduplicated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record: Option<TargetRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

/// Active write lease token returned by `DeviceRuntime::claim`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceLease {
    pub lease_id: u64,
    pub runtime_instance: Uuid,
    pub owner_id: String,
    pub domains: Vec<PhysicalDomainKey>,
    pub epoch: u64,
    pub emergency_epoch: u64,
}

/// Unconfirmed held-input cleanup diagnostic recorded when releasing inputs on a live
/// adapter fails or times out (H3: never pretend inputs were cleanly released).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupUnconfirmedInfo {
    pub target_key: String,
    pub adapter_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    pub reason: String,
    pub recorded_at_ms: u64,
}

/// Receipt returned by `takeover`, `release`, `human_preempt_begin`, `human_gesture_end`, or `emergency_stop`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlTransitionReceipt {
    pub target_key: Option<String>,
    pub domains: Vec<PhysicalDomainKey>,
    pub control: Option<ControlState>,
    pub emergency_latched: bool,
    pub emergency_epoch: u64,
    pub revoked_epoch: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revoked_owners: Vec<String>,
    /// Control socket owning this DOWN; pair explicit UP with the same socket ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gesture_connection: Option<u64>,
    pub released_adapters: Vec<String>,
    /// Adapters whose held-input cleanup failed or timed out during this transition (H3).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cleanup_unconfirmed: Vec<String>,
}

/// Window metadata returned by `LocalDesktopAdapter` window enumeration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LocalWindowEntry {
    pub hwnd: String,
    pub title: String,
    pub process_name: Option<String>,
    pub bounds: Rect,
    pub dpi: Option<f32>,
    pub elevated_uipi: bool,
    pub visible: bool,
}

/// True when `display_name` is empty or one of the auto-generated Android phone
/// placeholders (`<serial>`, `phone:<serial>`, `Android (<serial>)`,
/// `Android Phone (<serial>)`), ignoring leading/trailing whitespace and ASCII case.
#[must_use]
pub fn is_default_phone_display_name(display_name: &str, target_id: &str) -> bool {
    let trimmed = display_name.trim();
    if trimmed.is_empty() {
        return true;
    }
    let target_trimmed = target_id.trim();
    let serial = if target_trimmed.len() >= 6 && target_trimmed[..6].eq_ignore_ascii_case("phone:") {
        target_trimmed[6..].trim()
    } else {
        target_trimmed
    };
    if trimmed.eq_ignore_ascii_case(target_trimmed) || trimmed.eq_ignore_ascii_case(serial) {
        return true;
    }
    let default_android = format!("Android ({serial})");
    let default_android_phone = format!("Android Phone ({serial})");
    trimmed.eq_ignore_ascii_case(&default_android)
        || trimmed.eq_ignore_ascii_case(&default_android_phone)
}
