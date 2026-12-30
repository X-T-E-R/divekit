//! Pure protocol types shared across RustCUA crates.
//!
//! `divekit-contract` is the dependency-free protocol surface: no OS, model,
//! image, or async-runtime dependencies live here. Higher layers depend on
//! these types instead of defining private copies.

pub mod arbiter;
pub mod atomic_file;
pub mod authority;
pub mod browser;
pub mod coords;
pub mod desktop;
pub mod error;
pub mod ipc;
pub mod observation;
pub mod policy;
pub mod runtime_event;
pub mod settings;

pub use arbiter::{
    AcquiredDomainLease, ActorOrigin, ArbiterCancelToken, ArbiterError, ControlHolder, ControlKind,
    ControlPolicy, ControlState, DomainAccess, DomainArbiter, DomainConflict, DomainReservation,
    DomainRevocationEvent, PhysicalDomainKey, ReservationReceipt, RevokedGrantSummary,
    SoftResumePolicy, UnifiedDomainArbiter, canonical_domains_for_target, canonicalize_target_key,
    normalize_domain_reservations, strip_prefix_ascii_ci,
};
pub use authority::{ClientIdentity, ExecutionEpoch, GrantId, GrantOwner, InputDomain, LeaseToken, ProposalOrigin};
pub use browser::{
    BROWSER_DEFAULT_TIMEOUT_MS, BROWSER_MAX_TIMEOUT_MS, BROWSER_MIN_TIMEOUT_MS, BrowserCall, BrowserReceipt,
    BrowserRequest, EGO_CAPABILITY_V1, ServiceCapabilities,
};
pub use coords::{ContentRect, CoordMapper};
pub use desktop::{
    Capabilities, CaptureRequest, CursorMotionPolicy, DisplayTopology, InterventionCapability,
    InterventionSource, MonitorInfo, MouseButton, NormPoint, PointerState, Primitive, Rect, Target,
    WindowInfo,
};
pub use error::{ContractError, IpcErrorCode};
pub use ipc::{
    Assessment, BatchCleanup, BatchReceipt, CommandOutcome, ControlStatus, CoreAction, CoreIpcRequest,
    CoreIpcResponse, CursorCompositionMode, Envelope, ExecutionReceipt, HeldInputs,
    IPC_PROTOCOL_VERSION, InstanceMetadata, IpcWireEnvelope, MAX_BATCH_STEPS, Plan, Rejection,
    ResidentRouteInfo, ReviewId, SessionResetOutcome, SessionResetReason, SessionState,
    StepOutcome, StepReceipt, StopReport, Verdict,
};
#[cfg(feature = "desktop-direct")]
pub use ipc::{
    DesktopDirect, DesktopDirectCapabilities, DesktopDirectOutcome, DesktopDirectResponse,
    DirectActionError, DirectEvidenceItem, DirectWindowInfo, SettleOutcome, WindowStateAction,
};
pub use observation::{
    AxNodeSummary, AxStatus, AxSummary, ImageFormat, ObservationMeta, ObserveViewRequest, ViewGeometry,
};
pub use policy::{
    ActionPacing, CoexistencePolicy, DEFAULT_DEADBAND_PX, ExecutionMode, OperationMode,
};
pub use runtime_event::{
    CursorSemantic, CursorStyle, DragPhase, FeedbackAnchor, InputFeedbackConfig, InputFeedbackOverrides,
    KeystrokeAnimation, KeystrokeMode, LayeredConfigResolver, MAX_FEEDBACK_FADE_MS, MAX_FEEDBACK_HOLD_MS,
    MAX_TEXT_PREVIEW_CHARS, MIN_FEEDBACK_FADE_MS, MIN_FEEDBACK_HOLD_MS, NormRect, ObserveKind, OverlaySessionState,
    PointerButtonPhase,
};
pub use settings::{
    A11Y_MAX_DEPTH_CAP, A11Y_MAX_NODES_CAP, A11Y_MAX_TIMEOUT_MS, A11yPatch, ChannelOverride,
    ConfigLayer, ConfigResolveError, ConfigResolver, DEFAULT_A11Y_MAX_DEPTH,
    DEFAULT_A11Y_MAX_NODES, DEFAULT_A11Y_TEXT_CAP_CHARS, DEFAULT_A11Y_TIMEOUT_MS,
    DEFAULT_JPEG_QUALITY,
    EffectiveA11yConfig,
    EffectiveMediaConfig, JPEG_QUALITY_MAX, JPEG_QUALITY_MIN, JpegSubsampling,
    MAX_FIXED_REFRESH_HZ, MIN_FIXED_REFRESH_HZ, MediaPatch, MediaTransformConfig,
    MediaTransformOverrides, MergePatch, PngCompression, PngFilter, RefreshMode, ResizeFilter,
    ResolvedConfig,
};

/// Returns the current UNIX epoch timestamp in milliseconds (`SystemTime`).
///
/// Use this for persisted/wire timestamps and cross-process leases; use
/// `std::time::Instant` for monotonic elapsed-time and timeout checks.
#[must_use]
pub fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
