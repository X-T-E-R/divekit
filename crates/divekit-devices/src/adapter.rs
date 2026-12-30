//! Pluggable [`DeviceAdapter`] trait and Wave 0 [`LocalDesktopAdapter`].
//!
//! Wave 0 ships only the local desktop adapter (reusing `divekit_desktop`'s `DesktopBackend`,
//! `CoreControlHandle`, `DesktopClaim`, borrowed frame rendering,
//! Win32 `list_window_snapshots` / `capture_window` / `restore_window_by_id`,
//! and in-place input release hooks). Real UU/PVE/VNC/V42/Android adapters plug into
//! [`DeviceAdapter`] in Wave 1 and Wave 2.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use divekit_contract::PhysicalDomainKey;
use futures::future::BoxFuture;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::model::{
    ActionStep, CoordinateMode, DeviceError, FrameTransform, LocalWindowEntry,
    ObserveOptions, TargetGeometry, TargetRecord,
};
use crate::stream::{MediaKind, ScreenHub};

pub use divekit_core::{AdapterObserveOutput, AdapterStepOutcome, WriteFence};

/// Result of connecting/verifying one target through an adapter.
#[derive(Clone, Debug)]
pub struct AdapterConnectOutput {
    pub live_ref: Option<String>,
    pub transport: String,
    pub geometry: Option<TargetGeometry>,
    pub supported_caps: Vec<String>,
    pub usable_caps: Vec<String>,
    pub blocked_by: BTreeMap<String, String>,
}

/// Transient, process-local context passed into [`DeviceAdapter::connect_with_context`],
/// [`DeviceAdapter::pair`], and [`DeviceAdapter::bind_session`].
///
/// Any supplied `secret` is wrapped in [`Zeroizing<String>`] so it is zeroed on drop
/// and never printed by [`fmt::Debug`].
#[derive(Default)]
pub struct AdapterConnectContext {
    pub address: Option<String>,
    pub ssh_host: Option<String>,
    pub session_id: Option<String>,
    pub secret: Option<Zeroizing<String>>,
}

impl fmt::Debug for AdapterConnectContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdapterConnectContext")
            .field("address", &self.address)
            .field("ssh_host", &self.ssh_host)
            .field("session_id", &self.session_id)
            .field("secret", &self.secret.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

/// RAII guard passed into [`DeviceAdapter::start_native_stream`] so the
/// [`crate::DeviceRuntime`] deterministically removes this exact producer
/// registration when the spawned native push task exits (normal exit, last
/// subscriber closed, cancel, or panic), without ever disturbing a newer
/// descendant producer on the same `(target_key, codec)`.
pub struct NativeStreamGuard {
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl NativeStreamGuard {
    #[must_use]
    pub fn new(on_drop: impl FnOnce() + Send + 'static) -> Self {
        Self {
            on_drop: Some(Box::new(on_drop)),
        }
    }

    #[must_use]
    pub fn noop() -> Self {
        Self { on_drop: None }
    }
}

impl Drop for NativeStreamGuard {
    fn drop(&mut self) {
        if let Some(cb) = self.on_drop.take() {
            cb();
        }
    }
}

/// Pluggable device family adapter registered on [`crate::DeviceRuntime`].
pub trait DeviceAdapter: Send + Sync {
    /// Optional weak back-reference for adapter-driven control events, installed on registration.
    fn bind_runtime(&self, _runtime: std::sync::Weak<crate::DeviceRuntime>) {}

    /// Stable adapter identifier (e.g. `"local-desktop"`).
    fn adapter_id(&self) -> &'static str;

    /// Dynamic capabilities advertised by this adapter when registered on [`crate::DeviceRuntime`].
    fn capabilities(&self) -> &'static [&'static str] {
        &[]
    }

    /// True if this adapter owns `target_key`.
    fn owns_target(&self, target_key: &str) -> bool;

    /// Supported `dive.screen.v2` stream codecs for this adapter.
    fn supported_codecs(&self) -> &'static [MediaKind] {
        &[MediaKind::Jpeg, MediaKind::Png]
    }

    /// Supported `dive.screen.v2` stream codecs currently deliverable for `target_key`.
    ///
    /// Adapters whose native push codec depends on live session state (for example
    /// Android scrcpy v4 H.264 vs ADB screenshot fallback) MUST override this so
    /// `ScreenReady` only negotiates codecs that can actually produce frames now.
    fn supported_codecs_for_target(&self, _target_key: &str) -> Vec<MediaKind> {
        self.supported_codecs().to_vec()
    }

    /// Supported `dive.screen.v2` stream codecs for `target_key` given a specific
    /// subscriber [`crate::stream::ScreenOffer`] (e.g. falling back from unscaled
    /// H.264 to scalable JPEG/PNG when the native video stream exceeds `offer.max_edge`).
    fn supported_codecs_for_offer(
        &self,
        target_key: &str,
        _offer: &crate::stream::ScreenOffer,
    ) -> Vec<MediaKind> {
        self.supported_codecs_for_target(target_key)
    }

    /// Resolve the authoritative physical input domain(s) for `target_key` when the
    /// target key is a saved alias or dynamic selector (e.g. `vnc:work-alias` ->
    /// `Remote("vnc:127.0.0.1:5901")`, or `phone:auto` -> `Phone("<serial>")`).
    ///
    /// `None` permits literal fallback; `Some(vec![])` is an endpoint without
    /// verified physical identity and must not become a literal input domain.
    fn resolved_input_domains(&self, _target_key: &str) -> Option<Vec<PhysicalDomainKey>> {
        None
    }

    /// Returns `true` if this adapter currently holds a live session for `target_key`
    /// that must not be pruned by an unrelated discovery refresh.
    fn has_active_session(&self, _target_key: &str) -> bool {
        false
    }

    /// Discover current targets from this adapter (L1/L2 refresh; never called by L0 snapshot).
    fn discover_targets(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Vec<TargetRecord>, DeviceError>>;

    /// Connect or attach to `target_key` (must verify real target state, not merely exit code 0).
    fn connect(
        &self,
        target_key: &str,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>>;

    /// Context-aware connect receiving optional address/ssh_host/session_id and a
    /// single-use in-memory secret consumed from [`crate::CredentialVault`].
    fn connect_with_context(
        &self,
        target_key: &str,
        _ctx: AdapterConnectContext,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
        self.connect(target_key, cancel)
    }

    /// Pair a device (e.g. Android wireless ADB pairing using an in-memory pairing code).
    fn pair(
        &self,
        target_key: &str,
        _ctx: AdapterConnectContext,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
        let cap = format!("lifecycle_pair_{target_key}").to_ascii_lowercase();
        Box::pin(async move {
            Err(DeviceError::UnsupportedCapability { capability: cap })
        })
    }

    /// Bind an external session/window to `target_key` (e.g. UU GameViewer HWND binding).
    fn bind_session(
        &self,
        target_key: &str,
        _ctx: AdapterConnectContext,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
        let cap = format!("lifecycle_bind_{target_key}").to_ascii_lowercase();
        Box::pin(async move {
            Err(DeviceError::UnsupportedCapability { capability: cap })
        })
    }

    /// Open a native client application for `target_key` (e.g. UU GameViewer client).
    fn open_client(
        &self,
        target_key: &str,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Option<String>, DeviceError>> {
        let cap = format!("lifecycle_open_client_{target_key}").to_ascii_lowercase();
        Box::pin(async move {
            Err(DeviceError::UnsupportedCapability { capability: cap })
        })
    }

    /// Optionally start a native push screen producer (e.g. scrcpy v4 H.264 Annex B,
    /// V42 `desktop stream` H.264 Annex B, or RFB `RectV1` framebuffer updates) directly
    /// into `screen_hub`.
    ///
    /// Implementations that return `true` MUST move `guard` into the spawned push task
    /// so `DeviceRuntime` clears its producer slot immediately upon task exit.
    #[allow(clippy::too_many_arguments)]
    fn start_native_stream(
        &self,
        _target_key: &str,
        _generation: u64,
        _geometry_rev: u32,
        _codec: MediaKind,
        _screen_hub: Arc<ScreenHub>,
        _cancel: CancellationToken,
        _guard: NativeStreamGuard,
    ) -> bool {
        false
    }

    /// Disconnect/detach `target_key` (never deletes saved config; releases own inputs).
    fn disconnect(
        &self,
        target_key: &str,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<(), DeviceError>>;

    /// Capture one frame. When `options.passive` is `true`, MUST NOT advance writer
    /// `observation_id` and MUST NOT steal window focus.
    fn observe(
        &self,
        target_key: &str,
        options: &ObserveOptions,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterObserveOutput, DeviceError>>;

    /// Commit or invalidate a driver's input-release ID. Runs inside the catalog
    /// commit: store the ID only, without I/O or calling back into the runtime.
    fn commit_writer(&self, _target_key: &str, _observation_id: Option<u64>) {}

    /// Execute an original envelope only when the negotiated remote kernel owns
    /// projection and settlement. Never replay an unconfirmed batch as legacy steps.
    fn execute_batch<'a>(
        &'a self,
        _batch: divekit_core::execution::Dispatch<'a>,
    ) -> BoxFuture<
        'a,
        Result<(crate::ActionReceipt, Option<AdapterObserveOutput>), AdapterStepOutcome>,
    > {
        Box::pin(async {
            Err(AdapterStepOutcome::rejected(
                "unsupported_step",
                "remote batch not available",
            ))
        })
    }

    /// Execute ordered micro-action steps on `target_key`.
    ///
    /// Implementations MUST check `cancel` and `write_fence` atomically at each
    /// write point before dispatching OS/remote input, and return
    /// [`AdapterStepOutcome::UncertainAfterDispatch`] if a failure occurs after
    /// dispatch started.
    #[allow(clippy::too_many_arguments)]
    fn execute_steps(
        &self,
        target_key: &str,
        geometry: &TargetGeometry,
        observation_id: u64,
        frame_transform: Option<&FrameTransform>,
        write_fence: Option<&WriteFence>,
        coordinate_mode: CoordinateMode,
        steps: &[ActionStep],
        cancel: CancellationToken,
    ) -> BoxFuture<'_, AdapterStepOutcome>;

    /// Returns the session's outstanding clipboard restore, not an inferred Type index.
    fn pending_paste(&self, _target_key: &str) -> BoxFuture<'_, Option<crate::model::PasteReference>> {
        Box::pin(async { None })
    }

    /// Immediately release all keys/buttons/pointer slots held by this adapter in-place.
    fn release_all_inputs(&self) -> BoxFuture<'_, Result<(), DeviceError>>;

    /// Release ONLY keys/buttons currently tracked as held by `owner_id` so
    /// releasing an old owner's lease never disturbs a newer owner's held gesture.
    fn release_inputs_for_owner(&self, _owner_id: &str) -> BoxFuture<'_, Result<(), DeviceError>> {
        self.release_all_inputs()
    }

    /// Release ONLY keys/buttons held on `target_key` (scoped to `owner_id` when
    /// `Some`, or all holders on `target_key` when `None` for takeover/disconnect),
    /// ensuring multi-target adapters (RFB/PVE, Android, V42, UU) never disturb an
    /// unrelated active target's held mouse/keys when releasing or taking over one target.
    fn release_inputs_for_target(
        &self,
        _target_key: &str,
        owner_id: Option<&str>,
    ) -> BoxFuture<'_, Result<(), DeviceError>> {
        match owner_id {
            Some(owner) => self.release_inputs_for_owner(owner),
            None => self.release_all_inputs(),
        }
    }

    /// Optional top-level window enumeration (implemented by local desktop / UU / V42).
    fn list_windows(
        &self,
        _target_key: &str,
        _query: Option<&str>,
    ) -> BoxFuture<'_, Result<Vec<LocalWindowEntry>, DeviceError>> {
        Box::pin(async {
            Err(DeviceError::UnsupportedCapability {
                capability: "list_windows".into(),
            })
        })
    }

    /// Optional window focus/restore/rescue operation.
    fn window_action(
        &self,
        _action: &str,
        _window_id: &str,
    ) -> BoxFuture<'_, Result<bool, DeviceError>> {
        Box::pin(async { Ok(false) })
    }

    /// Optional execution-mode hook (e.g. `Standard` vs `DryRun`/`Guide` on local desktop).
    fn set_execution_mode(&self, _mode: divekit_contract::ExecutionMode) {}

    /// Whether this adapter currently allows mutating input injection.
    fn is_write_allowed(&self) -> bool {
        true
    }
}

#[cfg(feature = "desktop")]
mod lower;

#[cfg(feature = "desktop")]
mod local_desktop {
    use std::collections::{BTreeMap, HashMap};
    use std::path::Path;
    use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use divekit_contract::{
        CaptureRequest, ExecutionMode, InputDomain, MonitorInfo, NormPoint,
        PhysicalDomainKey, Primitive, Rect,
    };
    use divekit_desktop::control::{CoreControlHandle, DesktopClaim};
    use divekit_desktop::desktop::{DesktopBackend, DesktopError};
    use futures::future::BoxFuture;
    use tokio_util::sync::CancellationToken;

    use super::{
        AdapterConnectOutput, AdapterObserveOutput, AdapterStepOutcome, DeviceAdapter, WriteFence,
    };
    use crate::model::{
        ActionStep, CapabilityState, ConnectionPhase, ConnectionState, ControlState,
        CoordinateMode, DeviceError, DeviceKind, FrameTransform, LocalWindowEntry,
        ObserveOptions, TargetGeometry, TargetOrigin, TargetPresence, TargetRecord, now_unix_ms,
    };
    use crate::stream::MediaKind;

    use super::lower::{lower_step, LoweredOp};

    fn encode_mode(mode: ExecutionMode) -> u8 {
        match mode {
            ExecutionMode::Standard => 0,
            ExecutionMode::StepConfirm => 1,
            ExecutionMode::DryRun => 2,
            ExecutionMode::Guide => 3,
        }
    }

    fn decode_mode(raw: u8) -> ExecutionMode {
        match raw {
            0 => ExecutionMode::Standard,
            1 => ExecutionMode::StepConfirm,
            2 => ExecutionMode::DryRun,
            _ => ExecutionMode::Guide,
        }
    }

    fn canonical_local_bucket(target_key: &str) -> String {
        let trimmed = target_key.trim();
        let lower = trimmed.to_ascii_lowercase();
        if lower == "local:desktop" || lower == "local:primary" {
            "local:primary".to_owned()
        } else {
            lower
        }
    }

    /// Local 4K/multi-monitor desktop adapter built directly on `divekit_desktop`'s
    /// [`DesktopBackend`] and optional shared [`CoreControlHandle`].
    ///
    /// When the host process already owns a [`DesktopBackend`] / [`DesktopClaim`]
    /// (e.g. Form B `resident_daemon` or embedded Kiki), inject that existing
    /// handle via [`Self::new_with_mode`] or [`Self::with_core_control_and_mode`] —
    /// it NEVER acquires a second `DesktopClaim`. Standalone writable callers use
    /// [`Self::platform`] / [`Self::platform_in_lock_dir`] which hold the process-level
    /// OS [`DesktopClaim`] for [`InputDomain::local_desktop`].
    fn mouse_button_slot(b: divekit_contract::MouseButton) -> u8 {
        match b {
            divekit_contract::MouseButton::Left => 0,
            divekit_contract::MouseButton::Right => 1,
            divekit_contract::MouseButton::Middle => 2,
        }
    }

    #[derive(Default)]
    struct HeldInputsTracker {
        button_owners: BTreeMap<u8, (divekit_contract::MouseButton, String)>,
        key_owners: BTreeMap<String, String>,
    }

    impl HeldInputsTracker {
        fn record_press(&mut self, button: divekit_contract::MouseButton, owner: &str) {
            self.button_owners
                .insert(mouse_button_slot(button), (button, owner.to_owned()));
        }

        fn can_release_button(&self, button: divekit_contract::MouseButton, owner: &str) -> bool {
            match self.button_owners.get(&mouse_button_slot(button)) {
                Some((_, holder)) => holder == owner,
                None => true,
            }
        }

        fn record_release(&mut self, button: divekit_contract::MouseButton, owner: &str) {
            let slot = mouse_button_slot(button);
            if self
                .button_owners
                .get(&slot)
                .map(|(_, h)| h.as_str())
                == Some(owner)
            {
                self.button_owners.remove(&slot);
            }
        }

        fn record_key_down(&mut self, key: &str, owner: &str) {
            self.key_owners.insert(key.to_owned(), owner.to_owned());
        }

        fn can_release_key(&self, key: &str, owner: &str) -> bool {
            match self.key_owners.get(key) {
                Some(holder) => holder == owner,
                None => true,
            }
        }

        fn record_key_up(&mut self, key: &str, owner: &str) {
            if self.key_owners.get(key).map(String::as_str) == Some(owner) {
                self.key_owners.remove(key);
            }
        }

        fn owner_inputs(&self, owner: &str) -> (Vec<divekit_contract::MouseButton>, Vec<String>, bool) {
            let buttons: Vec<_> = self
                .button_owners
                .values()
                .filter_map(|(button, holder)| (holder == owner).then_some(*button))
                .collect();
            let keys: Vec<_> = self
                .key_owners
                .iter()
                .filter(|(_, holder)| holder.as_str() == owner)
                .map(|(key, _)| key.clone())
                .collect();
            let shared = buttons.len() != self.button_owners.len() || keys.len() != self.key_owners.len();
            (buttons, keys, shared)
        }

        fn clear_all(&mut self) {
            self.button_owners.clear();
            self.key_owners.clear();
        }
    }

    pub struct LocalDesktopAdapter {
        desktop: Arc<dyn DesktopBackend>,
        core_control: Option<CoreControlHandle>,
        execution_mode: Arc<AtomicU8>,
        is_native_win32: bool,
        _desktop_claim: Option<DesktopClaim>,
        source_seq: AtomicU64,
        writer_obs_by_target: Mutex<HashMap<String, u64>>,
        /// F06: Per-target monotonic `connection_generation` so connecting or
        /// refreshing a secondary display NEVER bumps the primary display's generation.
        generation_by_target: Mutex<HashMap<String, u64>>,
        input_lock: tokio::sync::Mutex<()>,
        held_inputs: Mutex<HeldInputsTracker>,
    }

    impl LocalDesktopAdapter {
        #[must_use]
        pub fn new(desktop: Arc<dyn DesktopBackend>) -> Self {
            Self::new_with_mode(desktop, ExecutionMode::Standard, false)
        }

        #[must_use]
        pub fn new_with_mode(
            desktop: Arc<dyn DesktopBackend>,
            mode: ExecutionMode,
            is_native_win32: bool,
        ) -> Self {
            Self {
                desktop,
                core_control: None,
                execution_mode: Arc::new(AtomicU8::new(encode_mode(mode))),
                is_native_win32,
                _desktop_claim: None,
                source_seq: AtomicU64::new(0),
                writer_obs_by_target: Mutex::new(HashMap::new()),
                generation_by_target: Mutex::new(HashMap::new()),
                input_lock: tokio::sync::Mutex::new(()),
                held_inputs: Mutex::new(HeldInputsTracker::default()),
            }
        }

        /// Share an already-running in-process [`CoreControlHandle`] so desktop
        /// observations and claims reuse the single OS owner.
        #[must_use]
        pub fn with_core_control(
            desktop: Arc<dyn DesktopBackend>,
            core_control: CoreControlHandle,
        ) -> Self {
            Self::with_core_control_and_mode(
                desktop,
                core_control,
                ExecutionMode::Standard,
                cfg!(target_os = "windows"),
            )
        }

        #[must_use]
        pub fn with_core_control_and_mode(
            desktop: Arc<dyn DesktopBackend>,
            core_control: CoreControlHandle,
            mode: ExecutionMode,
            is_native_win32: bool,
        ) -> Self {
            Self {
                desktop,
                core_control: Some(core_control),
                execution_mode: Arc::new(AtomicU8::new(encode_mode(mode))),
                is_native_win32,
                _desktop_claim: None,
                source_seq: AtomicU64::new(0),
                writer_obs_by_target: Mutex::new(HashMap::new()),
                generation_by_target: Mutex::new(HashMap::new()),
                input_lock: tokio::sync::Mutex::new(()),
                held_inputs: Mutex::new(HeldInputsTracker::default()),
            }
        }

        /// Construct a standalone writable platform desktop adapter holding the OS-level
        /// [`DesktopClaim`] for [`InputDomain::local_desktop`]. Fails closed if another
        /// acting process already holds the desktop claim.
        pub fn platform() -> Result<Self, DeviceError> {
            let claim = DesktopClaim::try_acquire_domain(&InputDomain::local_desktop()).map_err(
                |e| DeviceError::ResourceBusy {
                    detail: format!("local desktop claim busy: {e}"),
                },
            )?;
            let desktop = divekit_desktop::desktop::platform_desktop().map_err(|e| {
                DeviceError::TargetUnavailable {
                    target: "local:primary".to_owned(),
                    reason: e.to_string(),
                }
            })?;
            Ok(Self {
                desktop,
                core_control: None,
                execution_mode: Arc::new(AtomicU8::new(encode_mode(ExecutionMode::Standard))),
                is_native_win32: cfg!(target_os = "windows"),
                _desktop_claim: Some(claim),
                source_seq: AtomicU64::new(0),
                writer_obs_by_target: Mutex::new(HashMap::new()),
                generation_by_target: Mutex::new(HashMap::new()),
                input_lock: tokio::sync::Mutex::new(()),
                held_inputs: Mutex::new(HeldInputsTracker::default()),
            })
        }

        /// Construct a standalone writable platform desktop adapter locked under `lock_dir`
        /// (isolated multi-process test helper).
        pub fn platform_in_lock_dir(lock_dir: &Path) -> Result<Self, DeviceError> {
            let claim =
                DesktopClaim::try_acquire_domain_in(lock_dir, &InputDomain::local_desktop())
                    .map_err(|e| DeviceError::ResourceBusy {
                        detail: format!("local desktop claim busy: {e}"),
                    })?;
            let desktop = divekit_desktop::desktop::platform_desktop().map_err(|e| {
                DeviceError::TargetUnavailable {
                    target: "local:primary".to_owned(),
                    reason: e.to_string(),
                }
            })?;
            Ok(Self {
                desktop,
                core_control: None,
                execution_mode: Arc::new(AtomicU8::new(encode_mode(ExecutionMode::Standard))),
                is_native_win32: cfg!(target_os = "windows"),
                _desktop_claim: Some(claim),
                source_seq: AtomicU64::new(0),
                writer_obs_by_target: Mutex::new(HashMap::new()),
                generation_by_target: Mutex::new(HashMap::new()),
                input_lock: tokio::sync::Mutex::new(()),
                held_inputs: Mutex::new(HeldInputsTracker::default()),
            })
        }

        /// Construct a read-only (`ExecutionMode::DryRun`) platform desktop adapter that
        /// never contends for an OS write claim and never injects physical input.
        pub fn platform_read_only() -> Result<Self, DeviceError> {
            let desktop = divekit_desktop::desktop::platform_desktop().map_err(|e| {
                DeviceError::TargetUnavailable {
                    target: "local:primary".to_owned(),
                    reason: e.to_string(),
                }
            })?;
            Ok(Self::new_with_mode(
                desktop,
                ExecutionMode::DryRun,
                cfg!(target_os = "windows"),
            ))
        }

        #[must_use]
        pub fn desktop(&self) -> &Arc<dyn DesktopBackend> {
            &self.desktop
        }

        pub fn set_execution_mode(&self, mode: ExecutionMode) {
            self.execution_mode
                .store(encode_mode(mode), Ordering::Release);
        }

        #[must_use]
        pub fn execution_mode(&self) -> ExecutionMode {
            decode_mode(self.execution_mode.load(Ordering::Acquire))
        }

        #[must_use]
        pub fn is_write_allowed(&self) -> bool {
            matches!(self.execution_mode(), ExecutionMode::Standard)
        }

        fn generation_for(&self, target_key: &str) -> u64 {
            let bucket = canonical_local_bucket(target_key);
            let mut map = self
                .generation_by_target
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *map.entry(bucket).or_insert(1)
        }

        fn bump_generation_for(&self, target_key: &str) -> u64 {
            let bucket = canonical_local_bucket(target_key);
            let mut map = self
                .generation_by_target
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let entry = map.entry(bucket).or_insert(1);
            *entry = entry.saturating_add(1);
            *entry
        }

        /// Last active writer observation ID recorded on `target_key` (never falls back
        /// across different displays).
        #[must_use]
        pub fn last_writer_observation_id_for(&self, target_key: &str) -> u64 {
            let bucket = canonical_local_bucket(target_key);
            self.writer_obs_by_target
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&bucket)
                .copied()
                .unwrap_or(0)
        }

        async fn release_owner_inputs_locked(&self, owner: &str, obs_id: u64) {
            let _ = self.release_owner_inputs_locked_result(owner, obs_id).await;
        }

        async fn release_owner_inputs_locked_result(
            &self,
            owner: &str,
            obs_id: u64,
        ) -> Result<(), DeviceError> {
            let (buttons, keys, any_other_owner) = self
                .held_inputs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .owner_inputs(owner);
            if !any_other_owner {
                return self.release_all_inputs().await;
            }
            let failed = |err: DesktopError| DeviceError::AdapterFailure {
                message: err.to_string(),
            };
            for button in buttons {
                self.desktop
                    .apply(obs_id, Primitive::Release { button }, CancellationToken::new())
                    .await
                    .map_err(failed)?;
                self.held_inputs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record_release(button, owner);
            }
            for key in keys {
                self.desktop
                    .apply(obs_id, Primitive::KeyUp { key: key.clone() }, CancellationToken::new())
                    .await
                    .map_err(failed)?;
                self.held_inputs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record_key_up(&key, owner);
            }
            Ok(())
        }

        /// Last active writer observation ID recorded on `"local:primary"`.
        #[must_use]
        pub fn last_writer_observation_id(&self) -> u64 {
            self.last_writer_observation_id_for("local:primary")
        }

        async fn sample_ax(&self, requested: bool, window_id: Option<&str>) -> divekit_contract::AxSummary {
            use divekit_contract::{AxStatus, AxSummary, EffectiveA11yConfig};
            if !requested {
                return AxSummary::default();
            }
            let budget = EffectiveA11yConfig::default();
            let sample = self.desktop.accessibility_summary_with_config(window_id, budget);
            match tokio::time::timeout(Duration::from_millis(budget.timeout_ms), sample).await {
                Err(_) => AxSummary {
                    status: AxStatus::TimedOut,
                    ..Default::default()
                },
                Ok(summary)
                    if summary.status == AxStatus::Ok
                        && window_id
                            .zip(summary.window_id.as_deref())
                            .is_some_and(|(expected, actual)| expected != actual) =>
                {
                    AxSummary {
                        status: AxStatus::WindowChanged,
                        ..Default::default()
                    }
                }
                Ok(summary) => summary,
            }
        }

        fn monitor_geometry(monitor: &MonitorInfo, rev: u32) -> TargetGeometry {
            let dpi = if monitor.scale_factor.is_finite() && monitor.scale_factor > 0.0 {
                monitor.scale_factor as f32
            } else {
                1.0
            };
            let logical_w = ((monitor.bounds.width as f32) / dpi).round().max(1.0) as u32;
            let logical_h = ((monitor.bounds.height as f32) / dpi).round().max(1.0) as u32;
            TargetGeometry {
                rev,
                source_px: (monitor.bounds.width, monitor.bounds.height),
                logical_px: (logical_w, logical_h),
                origin_px: (monitor.bounds.x, monitor.bounds.y),
                crop: None,
                content_rect: Rect {
                    x: 0,
                    y: 0,
                    width: monitor.bounds.width,
                    height: monitor.bounds.height,
                },
                rotation: 0,
                dpi,
                display_id: Some(monitor.id.clone()),
            }
        }

        fn resolve_monitor_id_from_topology<'a>(
            target_key: &str,
            monitors: &'a [MonitorInfo],
        ) -> Option<&'a MonitorInfo> {
            if target_key.eq_ignore_ascii_case("local:primary")
                || target_key.eq_ignore_ascii_case("local:desktop")
            {
                return monitors.iter().find(|m| m.primary).or_else(|| monitors.first());
            }
            if let Some(rest) = target_key
                .strip_prefix("local:monitor-")
                .or_else(|| target_key.strip_prefix("LOCAL:MONITOR-"))
            {
                if let Ok(idx) = rest.parse::<usize>() {
                    return monitors.get(idx);
                }
            }
            monitors.iter().find(|m| m.id.eq_ignore_ascii_case(target_key))
        }

        fn to_norm_point(
            x: f64,
            y: f64,
            mode: CoordinateMode,
            geometry: &TargetGeometry,
            frame_transform: Option<&FrameTransform>,
        ) -> Result<NormPoint, String> {
            if mode == CoordinateMode::ImagePixels && frame_transform.is_none() {
                return Err("image_pixels requires a writer frame".into());
            }
            let coords = crate::model::ActionCoordinates::new(mode, geometry, frame_transform)?;
            let (px, py) = coords.point(x, y)?;
            if frame_transform.and_then(|tf| tf.crop_bounds).is_none() {
                match mode {
                    CoordinateMode::Normalized1000 => return NormPoint::from_norm1000(x, y).map_err(|e| e.to_string()),
                    CoordinateMode::Normalized01 => return Ok(NormPoint { x, y }),
                    _ => {}
                }
            }
            NormPoint::from_pixel(geometry.content_rect, px, py).map_err(|e| e.to_string())
        }

        fn normalize_roi(bounds: Rect, roi: Rect) -> Result<(Rect, Rect), DeviceError> {
            let local = Rect { x: 0, y: 0, ..bounds };
            // A complete local or virtual desktop ROI takes precedence over clipping.
            if !local.contains_rect(roi) && bounds.contains_rect(roi) {
                return Ok((roi, Rect { x: roi.x - bounds.x, y: roi.y - bounds.y, ..roi }));
            }
            if let Ok(clipped) = local.clip_roi(roi) {
                return Ok((
                    Rect {
                        x: bounds.x + clipped.x,
                        y: bounds.y + clipped.y,
                        ..clipped
                    },
                    clipped,
                ));
            }
            let absolute = bounds
                .clip_roi(roi)
                .map_err(|e| DeviceError::InvalidRequest { message: e.to_string() })?;
            Ok((
                absolute,
                Rect {
                    x: absolute.x - bounds.x,
                    y: absolute.y - bounds.y,
                    ..absolute
                },
            ))
        }


        fn build_records_from_monitors(
            &self,
            monitors: &[MonitorInfo],
            backend_can_input: bool,
            mode: ExecutionMode,
        ) -> Vec<TargetRecord> {
            let now = now_unix_ms();
            let mut records = Vec::new();
            let supported = vec![
                "observe".to_owned(),
                "stream".to_owned(),
                "windows".to_owned(),
                "input".to_owned(),
            ];
            let mut usable = vec![
                "observe".to_owned(),
                "stream".to_owned(),
                "windows".to_owned(),
            ];
            let mut blocked_by = BTreeMap::new();
            let mode_allows_input = matches!(mode, ExecutionMode::Standard);
            if !mode_allows_input {
                blocked_by.insert(
                    "input".to_owned(),
                    match mode {
                        ExecutionMode::DryRun => "dry_run_mode".to_owned(),
                        ExecutionMode::Guide => "guide_mode".to_owned(),
                        ExecutionMode::StepConfirm => "step_confirm_requires_approval".to_owned(),
                        _ => "execution_mode_readonly".to_owned(),
                    },
                );
            } else if !backend_can_input {
                blocked_by.insert("input".to_owned(), "backend_input_unavailable".to_owned());
            } else {
                usable.push("input".to_owned());
            }

            for (idx, monitor) in monitors.iter().enumerate() {
                let geom = Self::monitor_geometry(monitor, 1);
                let key = if monitor.primary {
                    "local:primary".to_owned()
                } else {
                    format!("local:monitor-{idx}")
                };
                let mut aliases = vec![monitor.id.clone()];
                if monitor.primary {
                    aliases.push(format!("local:monitor-{idx}"));
                    aliases.push("local:desktop".to_owned());
                }
                let label = if monitor.primary {
                    format!(
                        "Primary Display ({}x{} @ {:.2}x)",
                        monitor.bounds.width, monitor.bounds.height, geom.dpi
                    )
                } else {
                    format!(
                        "Display {} ({}x{} @ {:.2}x)",
                        idx, monitor.bounds.width, monitor.bounds.height, geom.dpi
                    )
                };
                let target_gen = self.generation_for(&key);
                records.push(TargetRecord {
                    key,
                    aliases,
                    kind: DeviceKind::LocalDisplay,
                    label,
                    origin: TargetOrigin::System,
                    saved: false,
                    endpoints: Vec::new(),
                    presence: TargetPresence::Online,
                    connection: ConnectionState {
                        phase: ConnectionPhase::Ready,
                        generation: target_gen,
                        live_ref: Some(monitor.id.clone()),
                        transport: Some("native-desktop".to_owned()),
                        reason: None,
                    },
                    caps: CapabilityState {
                        supported: supported.clone(),
                        usable: usable.clone(),
                        blocked_by: blocked_by.clone(),
                    },
                    last_verified_at_ms: Some(now),
                    stale_since_ms: None,
                    geometry: Some(geom),
                    input_domains: vec![PhysicalDomainKey::Local],
                    control: ControlState::default(),
                    revision: 0,
                });
            }
            records
        }
    }

    impl DeviceAdapter for LocalDesktopAdapter {
        fn adapter_id(&self) -> &'static str {
            "local-desktop"
        }

        fn commit_writer(&self, target_key: &str, observation_id: Option<u64>) {
            let key = canonical_local_bucket(target_key);
            let mut writers = self.writer_obs_by_target.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(id) = observation_id {
                writers.insert(key, id);
            } else {
                writers.remove(&key);
            }
        }

        fn capabilities(&self) -> &'static [&'static str] {
            if LocalDesktopAdapter::is_write_allowed(self) {
                &["local.desktop.v1", "local.desktop.input.v1"]
            } else {
                &["local.desktop.v1", "local.desktop.readonly.v1"]
            }
        }

        fn owns_target(&self, target_key: &str) -> bool {
            let lower = target_key.trim().to_ascii_lowercase();
            lower == "local:primary"
                || lower == "local:desktop"
                || lower.starts_with("local:monitor-")
                || lower.starts_with("local:window:")
                || lower.starts_with(r"\\.\display")
        }

        fn supported_codecs(&self) -> &'static [MediaKind] {
            &[MediaKind::Jpeg, MediaKind::Png, MediaKind::RgbaRaw]
        }

        fn discover_targets(
            &self,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<Vec<TargetRecord>, DeviceError>> {
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "discover cancelled".to_owned(),
                    });
                }
                let topology = match &self.core_control {
                    Some(core) => core.display_topology().await.map_err(|e| {
                        DeviceError::TargetUnavailable {
                            target: "local:primary".to_owned(),
                            reason: e.to_string(),
                        }
                    })?,
                    None => self.desktop.display_topology().await.map_err(|e| {
                        DeviceError::TargetUnavailable {
                            target: "local:primary".to_owned(),
                            reason: e.to_string(),
                        }
                    })?,
                };
                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "discover cancelled".to_owned(),
                    });
                }
                let caps = self.desktop.capabilities();
                let records = self.build_records_from_monitors(
                    &topology.monitors,
                    caps.input_injection,
                    self.execution_mode(),
                );
                if records.is_empty() {
                    return Err(DeviceError::TargetUnavailable {
                        target: "local:primary".to_owned(),
                        reason: "no displays reported by platform desktop".to_owned(),
                    });
                }
                Ok(records)
            })
        }

        fn connect(
            &self,
            target_key: &str,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
            let target_key = target_key.to_owned();
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "connect cancelled".to_owned(),
                    });
                }
                let caps = self.desktop.capabilities();
                let mode = self.execution_mode();
                let mode_allows_input = matches!(mode, ExecutionMode::Standard);
                let supported = vec![
                    "observe".to_owned(),
                    "stream".to_owned(),
                    "windows".to_owned(),
                    "input".to_owned(),
                ];
                let mut usable = vec![
                    "observe".to_owned(),
                    "stream".to_owned(),
                    "windows".to_owned(),
                ];
                let mut blocked_by = BTreeMap::new();
                if !mode_allows_input {
                    blocked_by.insert(
                        "input".to_owned(),
                        match mode {
                            ExecutionMode::DryRun => "dry_run_mode".to_owned(),
                            ExecutionMode::Guide => "guide_mode".to_owned(),
                            ExecutionMode::StepConfirm => {
                                "step_confirm_requires_approval".to_owned()
                            }
                            _ => "execution_mode_readonly".to_owned(),
                        },
                    );
                } else if !caps.input_injection {
                    blocked_by.insert("input".to_owned(), "backend_input_unavailable".to_owned());
                } else {
                    usable.push("input".to_owned());
                }

                if let Some(hwnd_str) = target_key
                    .strip_prefix("local:window:")
                    .or_else(|| target_key.strip_prefix("LOCAL:WINDOW:"))
                {
                    #[cfg(target_os = "windows")]
                    if self.is_native_win32 {
                        let target_hwnd = divekit_desktop::desktop::win32::parse_window_hwnd(hwnd_str)
                            .ok_or_else(|| DeviceError::TargetNotFound {
                                target: target_key.clone(),
                            })?;
                        let snapshots = divekit_desktop::desktop::win32::list_window_snapshots()
                            .await
                            .map_err(|e| DeviceError::AdapterFailure {
                                message: format!("list_window_snapshots failed: {e}"),
                            })?;
                        let snap = snapshots
                            .into_iter()
                            .find(|w| w.hwnd == target_hwnd)
                            .ok_or_else(|| DeviceError::TargetNotFound {
                                target: target_key.clone(),
                            })?;
                        if cancel.is_cancelled() {
                            return Err(DeviceError::Cancelled {
                                reason: "connect cancelled".to_owned(),
                            });
                        }
                        if snap.bounds.width == 0 || snap.bounds.height == 0 {
                            return Err(DeviceError::TargetUnavailable {
                                target: target_key.clone(),
                                reason: format!(
                                    "window {} has empty bounds ({}x{})",
                                    snap.id, snap.bounds.width, snap.bounds.height
                                ),
                            });
                        }
                        // F04: Native Win32 windows are observe/manage-only targets
                        // (Win32 SendInput targets display coordinates, not occluded
                        // per-window surfaces). Never advertise `input` as usable on
                        // window targets or fabricate observation_id=0 active frames.
                        usable.retain(|c| c != "input");
                        if snap.elevated {
                            blocked_by.insert(
                                "input".to_owned(),
                                "uipi_elevated_window".to_owned(),
                            );
                        } else if !blocked_by.contains_key("input") {
                            blocked_by.insert(
                                "input".to_owned(),
                                "window_observe_only".to_owned(),
                            );
                        }
                        let dpi = if snap.dpi_scale.is_finite() && snap.dpi_scale > 0.0 {
                            snap.dpi_scale
                        } else {
                            1.0
                        };
                        let logical_w =
                            ((snap.bounds.width as f32) / dpi).round().max(1.0) as u32;
                        let logical_h =
                            ((snap.bounds.height as f32) / dpi).round().max(1.0) as u32;
                        let geometry = TargetGeometry {
                            rev: 1,
                            source_px: (snap.bounds.width, snap.bounds.height),
                            logical_px: (logical_w, logical_h),
                            origin_px: (snap.bounds.x, snap.bounds.y),
                            crop: None,
                            content_rect: Rect {
                                x: 0,
                                y: 0,
                                width: snap.bounds.width,
                                height: snap.bounds.height,
                            },
                            rotation: 0,
                            dpi,
                            display_id: Some(snap.id.clone()),
                        };
                        return Ok(AdapterConnectOutput {
                            live_ref: Some(snap.id),
                            transport: "native-window".to_owned(),
                            geometry: Some(geometry),
                            supported_caps: supported,
                            usable_caps: usable,
                            blocked_by,
                        });
                    }
                    // Non-native / non-Windows desktop backends do not fake primary display geometry
                    // for a window target.
                    let windows = self.desktop.list_windows().await.map_err(|e| {
                        DeviceError::AdapterFailure {
                            message: e.to_string(),
                        }
                    })?;
                    let exists = windows
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .any(|w| w.id.eq_ignore_ascii_case(hwnd_str));
                    if !exists {
                        return Err(DeviceError::TargetNotFound {
                            target: target_key.clone(),
                        });
                    }
                    return Err(DeviceError::UnsupportedCapability {
                        capability: "native_window_target".to_owned(),
                    });
                }

                let topology = self.desktop.display_topology().await.map_err(|e| {
                    DeviceError::TargetUnavailable {
                        target: target_key.clone(),
                        reason: e.to_string(),
                    }
                })?;
                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "connect cancelled".to_owned(),
                    });
                }
                let monitor =
                    Self::resolve_monitor_id_from_topology(&target_key, &topology.monitors)
                        .ok_or_else(|| DeviceError::TargetNotFound {
                            target: target_key.clone(),
                        })?;
                let _ = self.bump_generation_for(&target_key);
                let geometry = Self::monitor_geometry(monitor, 1);
                Ok(AdapterConnectOutput {
                    live_ref: Some(monitor.id.clone()),
                    transport: "native-desktop".to_owned(),
                    geometry: Some(geometry),
                    supported_caps: supported,
                    usable_caps: usable,
                    blocked_by,
                })
            })
        }

        fn disconnect(
            &self,
            target_key: &str,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<(), DeviceError>> {
            let bucket = canonical_local_bucket(target_key);
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "disconnect cancelled".to_owned(),
                    });
                }
                self.writer_obs_by_target
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&bucket);
                self.desktop
                    .release_all_inputs()
                    .await
                    .map_err(|e| DeviceError::AdapterFailure {
                        message: format!("release_all_inputs failed during disconnect: {e}"),
                    })?;
                Ok(())
            })
        }

        fn observe(
            &self,
            target_key: &str,
            options: &ObserveOptions,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<AdapterObserveOutput, DeviceError>> {
            let target_key = target_key.to_owned();
            let options = options.clone();
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "observe cancelled".to_owned(),
                    });
                }

                // Native Win32 window capture (never falls back to primary monitor).
                if let Some(hwnd_str) = target_key
                    .strip_prefix("local:window:")
                    .or_else(|| target_key.strip_prefix("LOCAL:WINDOW:"))
                {
                    if !options.passive {
                        return Err(DeviceError::UnsupportedCapability {
                            capability: "window_active_writer_observe".to_owned(),
                        });
                    }
                    #[cfg(target_os = "windows")]
                    if self.is_native_win32 {
                        let hwnd = divekit_desktop::desktop::win32::parse_window_hwnd(hwnd_str)
                            .ok_or_else(|| DeviceError::TargetNotFound {
                                target: target_key.clone(),
                            })?;
                        let (dpi, title) = divekit_desktop::desktop::win32::list_window_snapshots()
                            .await
                            .ok()
                            .and_then(|list| list.into_iter().find(|w| w.hwnd == hwnd))
                            .map(|w| (w.dpi_scale, w.title))
                            .unwrap_or((1.0, String::new()));
                        let target_for_err = target_key.clone();
                        let frame = tokio::task::spawn_blocking(move || {
                            let ext = divekit_desktop::desktop::win32::a11y_host::WgcDxgiCaptureHost;
                            divekit_desktop::desktop::win32::capture::capture_window_with_extensions(
                                hwnd, &ext,
                            )
                            .map_err(|err| match err {
                                divekit_desktop::desktop::win32::capture::CaptureError::InvalidWindow {
                                    ..
                                } => DeviceError::TargetNotFound {
                                    target: target_for_err.clone(),
                                },
                                other => DeviceError::TargetUnavailable {
                                    target: target_for_err.clone(),
                                    reason: other.to_string(),
                                },
                            })
                        })
                        .await
                        .map_err(|e| DeviceError::AdapterFailure {
                            message: format!("window capture task failed: {e}"),
                        })??;
                        if cancel.is_cancelled() {
                            return Err(DeviceError::Cancelled {
                                reason: "observe cancelled".to_owned(),
                            });
                        }
                        let win_bounds = Rect {
                            x: frame.geometry.left,
                            y: frame.geometry.top,
                            width: frame.geometry.width.max(1) as u32,
                            height: frame.geometry.height.max(1) as u32,
                        };
                        let local_roi = match options.roi {
                            Some(roi) => Some(Self::normalize_roi(win_bounds, roi)?.1),
                            None => None,
                        };
                        let accessibility = self
                            .sample_ax(options.include_accessibility, Some(hwnd_str))
                            .await;
                        let (bytes, w, h) = crate::pixels::encode_view_with_nodes(
                            &frame.image,
                            win_bounds,
                            local_roi,
                            &options,
                            &accessibility.nodes,
                        )?;
                        let dpi = if dpi.is_finite() && dpi > 0.0 { dpi } else { 1.0 };
                        let logical_w =
                            ((win_bounds.width as f32) / dpi).round().max(1.0) as u32;
                        let logical_h =
                            ((win_bounds.height as f32) / dpi).round().max(1.0) as u32;
                        let geometry = TargetGeometry {
                            rev: 1,
                            source_px: (win_bounds.width, win_bounds.height),
                            logical_px: (logical_w, logical_h),
                            origin_px: (win_bounds.x, win_bounds.y),
                            crop: None,
                            content_rect: Rect {
                                x: 0,
                                y: 0,
                                width: win_bounds.width,
                                height: win_bounds.height,
                            },
                            rotation: 0,
                            dpi,
                            display_id: Some(hwnd_str.to_owned()),
                        };
                        let source_seq = self.source_seq.fetch_add(1, Ordering::AcqRel) + 1;
                        return Ok(AdapterObserveOutput {
                            remote: None,
                            observation_id: 0,
                            source_seq,
                            captured_at_ms: now_unix_ms(),
                            encoding: options.encoding,
                            width: w,
                            height: h,
                            geometry,
                            bytes,
                            pointer: None,
                            active_window_title: if title.is_empty() { None } else { Some(title) },
                            accessibility,
                            crop_applied: local_roi,
                        });
                    }
                    return Err(DeviceError::UnsupportedCapability {
                        capability: "native_window_capture".to_owned(),
                    });
                }

                let topology = self.desktop.display_topology().await.map_err(|e| {
                    DeviceError::TargetUnavailable {
                        target: target_key.clone(),
                        reason: e.to_string(),
                    }
                })?;
                let monitor =
                    Self::resolve_monitor_id_from_topology(&target_key, &topology.monitors)
                        .ok_or_else(|| DeviceError::TargetNotFound {
                            target: target_key.clone(),
                        })?;

                let roi_pair = match options.roi {
                    Some(roi) => Some(Self::normalize_roi(monitor.bounds, roi)?),
                    None => None,
                };
                let max_size_eff = options.max_size.filter(|&(w, h)| w > 0 && h > 0);

                // CRITICAL INVARIANT (63A §7.3 & §9):
                // Passive observation MUST use `observe_passive` / `observe_passive_roi`
                // so it NEVER advances the writer's `observation_id` or mutates the
                // foreground source pool. Active observation uses `observe` which DOES
                // advance writer `observation_id`.
                let mut captured_roi = None;
                let obs = if options.passive {
                    if let Some((screen_roi, _)) = roi_pair {
                        self.desktop
                            .observe_passive_roi(
                                CaptureRequest {
                                    monitor_id: Some(monitor.id.clone()),
                                    max_size: None,
                                },
                                screen_roi,
                            )
                            .await
                            .map(|cap| {
                                captured_roi = Some(cap.captured_roi);
                                cap.observation
                            })
                    } else {
                        self.desktop
                            .observe_passive(CaptureRequest {
                                monitor_id: Some(monitor.id.clone()),
                                max_size: max_size_eff,
                            })
                            .await
                    }
                } else {
                    self.desktop
                        .observe(CaptureRequest {
                            monitor_id: Some(monitor.id.clone()),
                            max_size: if roi_pair.is_some() {
                                None
                            } else {
                                max_size_eff
                            },
                        })
                        .await
                }
                .map_err(|e| DeviceError::AdapterFailure {
                    message: e.to_string(),
                })?;

                if cancel.is_cancelled() {
                    return Err(DeviceError::Cancelled {
                        reason: "observe cancelled".to_owned(),
                    });
                }

                let crop_applied = roi_pair.map(|(_, local)| local);
                let raster_roi = crop_applied.filter(|_| captured_roi != roi_pair.map(|(screen, _)| screen));

                let source_seq = self.source_seq.fetch_add(1, Ordering::AcqRel) + 1;
                let geometry = Self::monitor_geometry(monitor, 1);

                let pointer = obs.pointer.and_then(|p| p.point.to_pixel(monitor.bounds).ok());
                let accessibility = self
                    .sample_ax(
                        options.include_accessibility,
                        obs.active_window.as_ref().map(|w| w.id.as_str()),
                    )
                    .await;
                let (bytes, w, h) = crate::pixels::encode_view_with_nodes(
                    &obs.frame,
                    obs.bounds,
                    raster_roi,
                    &options,
                    &accessibility.nodes,
                )?;
                let active_window_title = obs.active_window.map(|w| w.title);

                Ok(AdapterObserveOutput {
                    remote: None,
                    observation_id: if options.passive {
                        0
                    } else {
                        obs.observation_id
                    },
                    source_seq,
                    captured_at_ms: now_unix_ms(),
                    encoding: options.encoding,
                    width: w,
                    height: h,
                    geometry,
                    bytes,
                    pointer,
                    active_window_title,
                    accessibility,
                    crop_applied,
                })
            })
        }

        fn execute_steps(
            &self,
            target_key: &str,
            geometry: &TargetGeometry,
            observation_id: u64,
            frame_transform: Option<&FrameTransform>,
            write_fence: Option<&WriteFence>,
            coordinate_mode: CoordinateMode,
            steps: &[ActionStep],
            cancel: CancellationToken,
        ) -> BoxFuture<'_, AdapterStepOutcome> {
            let target_key = target_key.to_owned();
            let geometry = geometry.clone();
            let frame_transform = frame_transform.cloned();
            let write_fence = write_fence.cloned();
            let steps = steps.to_vec();
            Box::pin(async move {
                // F04: Never silently route local window writes onto the primary monitor.
                if target_key.len() >= "local:window:".len()
                    && target_key[.."local:window:".len()].eq_ignore_ascii_case("local:window:")
                {
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: 0,
                        error_code: "window_observe_only".to_owned(),
                        error_message: format!(
                            "window target '{target_key}' is observe/manage-only; target the containing display for physical input"
                        ),
                    };
                }
                // F01: Never inject physical input in DryRun, Guide, or unapproved StepConfirm modes.
                if !self.is_write_allowed() {
                    let mode = self.execution_mode();
                    let code = match mode {
                        ExecutionMode::DryRun => "dry_run_mode",
                        ExecutionMode::Guide => "guide_mode",
                        ExecutionMode::StepConfirm => "step_confirm_requires_approval",
                        _ => "execution_mode_readonly",
                    };
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: 0,
                        error_code: code.to_owned(),
                        error_message: format!(
                            "local desktop execution mode {mode:?} forbids direct physical input injection"
                        ),
                    };
                }
                if cancel.is_cancelled() {
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: 0,
                        error_code: "cancelled".to_owned(),
                        error_message: "action cancelled before dispatch".to_owned(),
                    };
                }

                let preview =
                    frame_transform.is_none() && write_fence.as_ref().is_some_and(|f| f.trusted_human_passthrough);
                let cached_obs = self.last_writer_observation_id_for(&target_key);
                let effective_obs_id = if preview && cached_obs == 0 {
                    // DesktopBackend::apply needs a real writer ID. Only bootstrap it
                    // on a cold display, without encoding or copying a screenshot.
                    let observed = self
                        .desktop
                        .observe(CaptureRequest {
                            monitor_id: geometry.display_id.clone(),
                            max_size: None,
                        })
                        .await;
                    let obs = match observed {
                        Ok(obs) => obs,
                        Err(err) => {
                            return AdapterStepOutcome::FailedBeforeDispatch {
                                completed_steps: 0,
                                error_code: "desktop_observe_error".into(),
                                error_message: err.to_string(),
                            };
                        }
                    };
                    let live = Self::resolve_monitor_id_from_topology(&target_key, &obs.monitors);
                    if live.is_none_or(|m| Self::monitor_geometry(m, geometry.rev) != geometry) {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: 0,
                            error_code: "stale_observation".into(),
                            error_message: format!("display geometry changed on {target_key}"),
                        };
                    }
                    *self
                        .writer_obs_by_target
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .entry(canonical_local_bucket(&target_key))
                        .or_insert(obs.observation_id)
                } else if observation_id > 0 {
                    observation_id
                } else if preview {
                    cached_obs
                } else {
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: 0,
                        error_code: "stale_observation".to_owned(),
                        error_message: format!(
                            "no active writer observation recorded for {target_key}; observe this target first or provide frame_ref"
                        ),
                    };
                };

                let point = |x, y| Self::to_norm_point(x, y, coordinate_mode, &geometry, frame_transform.as_ref());
                let mut lowered_steps = Vec::with_capacity(steps.len());
                for (index, step) in steps.iter().enumerate() {
                    match lower_step(step, index, point) {
                        Ok(ops) => lowered_steps.push(ops),
                        Err(rejection) => return rejection,
                    }
                }

                // Serialize OS input injection across local desktop batches.
                let _serial_guard = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: 0,
                            error_code: "cancelled".to_owned(),
                            error_message: "action cancelled before acquiring local input lock".to_owned(),
                        };
                    }
                    guard = self.input_lock.lock() => guard,
                };

                let owner_tag = write_fence
                    .as_ref()
                    .map(|f| f.owner_id.clone())
                    .unwrap_or_else(|| "unscoped".to_owned());

                let mut completed = 0usize;
                let mut dispatched_any = false;
                for (step_idx, ops) in lowered_steps.into_iter().enumerate() {
                    for op in ops {
                        // F01: Re-check live execution mode on every micro-op so a hot
                        // downgrade to DryRun/Guide/StepConfirm immediately stops queued
                        // suffix steps instead of bypassing read-only mode.
                        if !self.is_write_allowed() {
                            if dispatched_any {
                                self.release_owner_inputs_locked(&owner_tag, effective_obs_id)
                                    .await;
                            }
                            let mode = self.execution_mode();
                            let code = match mode {
                                ExecutionMode::DryRun => "dry_run_mode",
                                ExecutionMode::Guide => "guide_mode",
                                ExecutionMode::StepConfirm => "step_confirm_requires_approval",
                                _ => "execution_mode_readonly",
                            };
                            return if dispatched_any {
                                AdapterStepOutcome::UncertainAfterDispatch {
                                    completed_steps: completed,
                                    first_unknown_step: step_idx,
                                    error_code: code.to_owned(),
                                    error_message: format!(
                                        "execution mode downgraded to {mode:?} mid-batch"
                                    ),
                                }
                            } else {
                                AdapterStepOutcome::FailedBeforeDispatch {
                                    completed_steps: completed,
                                    error_code: code.to_owned(),
                                    error_message: format!(
                                        "local desktop execution mode {mode:?} forbids direct physical input injection"
                                    ),
                                }
                            };
                        }
                        // Atomic write-point verification inside `input_lock`: check BOTH
                        // cancellation token AND live `(owner, lease_id, lease_epoch)` fence
                        // right before every OS input call!
                        let fence_err = write_fence
                            .as_ref()
                            .and_then(|f| f.verify_live().err());
                        if cancel.is_cancelled() || fence_err.is_some() {
                            if dispatched_any {
                                self.release_owner_inputs_locked(&owner_tag, effective_obs_id)
                                    .await;
                            }
                            let (code, msg) = match fence_err {
                                Some(err) => (err.code().to_owned(), err.to_string()),
                                None => (
                                    if dispatched_any {
                                        "cancelled_in_flight"
                                    } else {
                                        "cancelled"
                                    }
                                    .to_owned(),
                                    if dispatched_any {
                                        "action revoked/cancelled mid-batch"
                                    } else {
                                        "action cancelled before dispatching step"
                                    }
                                    .to_owned(),
                                ),
                            };
                            return if dispatched_any {
                                AdapterStepOutcome::UncertainAfterDispatch {
                                    completed_steps: completed,
                                    first_unknown_step: step_idx,
                                    error_code: code,
                                    error_message: msg,
                                }
                            } else {
                                AdapterStepOutcome::FailedBeforeDispatch {
                                    completed_steps: completed,
                                    error_code: code,
                                    error_message: msg,
                                }
                            };
                        }
                        match op {
                            LoweredOp::ReleaseAll => {
                                dispatched_any = true;
                                if let Err(err) = self
                                    .release_owner_inputs_locked_result(
                                        &owner_tag,
                                        effective_obs_id,
                                    )
                                    .await
                                {
                                    return AdapterStepOutcome::UncertainAfterDispatch {
                                        completed_steps: completed,
                                        first_unknown_step: step_idx,
                                        error_code: "release_failed".to_owned(),
                                        error_message: err.to_string(),
                                    };
                                }
                            }
                            LoweredOp::Primitive(prim) => {
                                // Prevent an owner's UP from releasing a button/key currently
                                // owned by a different active owner!
                                let skip_foreign_up = {
                                    let held = self
                                        .held_inputs
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    match &prim {
                                        Primitive::Release { button } => {
                                            !held.can_release_button(*button, &owner_tag)
                                        }
                                        Primitive::KeyUp { key } => {
                                            !held.can_release_key(key, &owner_tag)
                                        }
                                        _ => false,
                                    }
                                };
                                if skip_foreign_up {
                                    continue;
                                }
                                let prim_for_track = prim.clone();
                                match self
                                    .desktop
                                    .apply(effective_obs_id, prim, cancel.clone())
                                    .await
                                {
                                    Ok(_) => {
                                        dispatched_any = true;
                                        let mut held = self
                                            .held_inputs
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        match prim_for_track {
                                            Primitive::Press { button } => {
                                                held.record_press(button, &owner_tag);
                                            }
                                            Primitive::Release { button } => {
                                                held.record_release(button, &owner_tag);
                                            }
                                            Primitive::KeyDown { key } => {
                                                held.record_key_down(&key, &owner_tag);
                                            }
                                            Primitive::KeyUp { key } => {
                                                held.record_key_up(&key, &owner_tag);
                                            }
                                            _ => {}
                                        }
                                    }
                                    Err(DesktopError::StaleObservation(_)) => {
                                        if !dispatched_any {
                                            return AdapterStepOutcome::FailedBeforeDispatch {
                                                completed_steps: completed,
                                                error_code: "stale_observation".to_owned(),
                                                error_message: format!(
                                                    "observation {effective_obs_id} is stale on local desktop"
                                                ),
                                            };
                                        }
                                        self.release_owner_inputs_locked(
                                            &owner_tag,
                                            effective_obs_id,
                                        )
                                        .await;
                                        return AdapterStepOutcome::UncertainAfterDispatch {
                                            completed_steps: completed,
                                            first_unknown_step: step_idx,
                                            error_code: "stale_observation".to_owned(),
                                            error_message: format!(
                                                "observation {effective_obs_id} became stale mid-batch"
                                            ),
                                        };
                                    }
                                    Err(DesktopError::Cancelled) => {
                                        if dispatched_any {
                                            self.release_owner_inputs_locked(
                                                &owner_tag,
                                                effective_obs_id,
                                            )
                                            .await;
                                        }
                                        return if dispatched_any {
                                            AdapterStepOutcome::UncertainAfterDispatch {
                                                completed_steps: completed,
                                                first_unknown_step: step_idx,
                                                error_code: "cancelled_in_flight".to_owned(),
                                                error_message:
                                                    "step cancelled during OS input dispatch"
                                                        .to_owned(),
                                            }
                                        } else {
                                            AdapterStepOutcome::FailedBeforeDispatch {
                                                completed_steps: completed,
                                                error_code: "cancelled".to_owned(),
                                                error_message:
                                                    "step cancelled before OS input dispatch"
                                                        .to_owned(),
                                            }
                                        };
                                    }
                                    Err(err) => {
                                        if dispatched_any {
                                            self.release_owner_inputs_locked(
                                                &owner_tag,
                                                effective_obs_id,
                                            )
                                            .await;
                                        }
                                        return AdapterStepOutcome::UncertainAfterDispatch {
                                            completed_steps: completed,
                                            first_unknown_step: step_idx,
                                            error_code: "desktop_input_error".to_owned(),
                                            error_message: err.to_string(),
                                        };
                                    }
                                }
                            }
                            LoweredOp::Wait(wait_dur) => {
                                tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => {
                                        if dispatched_any {
                                            self.release_owner_inputs_locked(
                                                &owner_tag,
                                                effective_obs_id,
                                            )
                                            .await;
                                        }
                                        return if dispatched_any {
                                            AdapterStepOutcome::UncertainAfterDispatch {
                                                completed_steps: completed,
                                                first_unknown_step: step_idx,
                                                error_code: "cancelled_during_wait".to_owned(),
                                                error_message: "cancelled while holding/waiting".to_owned(),
                                            }
                                        } else {
                                            AdapterStepOutcome::FailedBeforeDispatch {
                                                completed_steps: completed,
                                                error_code: "cancelled".to_owned(),
                                                error_message: "cancelled before dispatching step".to_owned(),
                                            }
                                        };
                                    }
                                    _ = tokio::time::sleep(wait_dur) => {}
                                }
                            }
                        }
                    }
                    completed += 1;
                }

                AdapterStepOutcome::Executed {
                    completed_steps: completed,
                }
            })
        }

        fn release_all_inputs(&self) -> BoxFuture<'_, Result<(), DeviceError>> {
            Box::pin(async move {
                self.desktop
                    .release_all_inputs()
                    .await
                    .map_err(|e| DeviceError::AdapterFailure { message: e.to_string() })?;
                self.held_inputs.lock().unwrap_or_else(|e| e.into_inner()).clear_all();
                Ok(())
            })
        }

        fn release_inputs_for_owner(&self, owner_id: &str) -> BoxFuture<'_, Result<(), DeviceError>> {
            let owner = owner_id.to_owned();
            Box::pin(async move {
                let _guard = self.input_lock.lock().await;
                let obs_id = self
                    .writer_obs_by_target
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .values()
                    .copied()
                    .max()
                    .unwrap_or(0);
                self.release_owner_inputs_locked_result(&owner, obs_id).await
            })
        }

        fn list_windows(
            &self,
            _target_key: &str,
            query: Option<&str>,
        ) -> BoxFuture<'_, Result<Vec<LocalWindowEntry>, DeviceError>> {
            let query = query.map(|s| s.to_ascii_lowercase());
            Box::pin(async move {
                #[cfg(target_os = "windows")]
                if self.is_native_win32 {
                    let snapshots = divekit_desktop::desktop::win32::list_window_snapshots()
                        .await
                        .map_err(|e| DeviceError::AdapterFailure {
                            message: format!("list_window_snapshots failed: {e}"),
                        })?;
                    let mut out = Vec::new();
                    for w in snapshots {
                        if let Some(ref q) = query {
                            let title_match = w.title.to_ascii_lowercase().contains(q);
                            let app_match = w
                                .process
                                .as_deref()
                                .is_some_and(|a| a.to_ascii_lowercase().contains(q));
                            if !title_match && !app_match {
                                continue;
                            }
                        }
                        out.push(LocalWindowEntry {
                            hwnd: w.id,
                            title: w.title,
                            process_name: w.process,
                            bounds: w.bounds,
                            dpi: Some(w.dpi_scale),
                            elevated_uipi: w.elevated,
                            visible: w.visible,
                        });
                    }
                    return Ok(out);
                }

                let raw = self
                    .desktop
                    .list_windows()
                    .await
                    .map_err(|e| DeviceError::AdapterFailure {
                        message: e.to_string(),
                    })?
                    .ok_or_else(|| DeviceError::UnsupportedCapability { capability: "list_windows".into() })?;
                let mut out = Vec::new();
                for w in raw {
                    if let Some(ref q) = query {
                        let title_match = w.title.to_ascii_lowercase().contains(q);
                        let app_match = w
                            .app
                            .as_deref()
                            .is_some_and(|a| a.to_ascii_lowercase().contains(q));
                        if !title_match && !app_match {
                            continue;
                        }
                    }
                    out.push(LocalWindowEntry {
                        hwnd: w.id,
                        title: w.title,
                        process_name: w.app,
                        bounds: Rect {
                            x: 0,
                            y: 0,
                            width: 0,
                            height: 0,
                        },
                        dpi: None,
                        elevated_uipi: false,
                        visible: true,
                    });
                }
                Ok(out)
            })
        }

        fn window_action(
            &self,
            action: &str,
            window_id: &str,
        ) -> BoxFuture<'_, Result<bool, DeviceError>> {
            let action = action.to_ascii_lowercase();
            let window_id = window_id.to_owned();
            Box::pin(async move {
                if !self.is_write_allowed() {
                    return Err(DeviceError::NotPermitted {
                        reason: format!(
                            "local desktop execution mode {:?} forbids window mutation '{action}'",
                            self.execution_mode()
                        ),
                    });
                }
                match action.as_str() {
                    "focus" => self
                        .desktop
                        .focus_window_by_id(&window_id)
                        .await
                        .map_err(|e| DeviceError::AdapterFailure {
                            message: e.to_string(),
                        }),
                    "restore" => {
                        #[cfg(target_os = "windows")]
                        if self.is_native_win32 {
                            return divekit_desktop::desktop::win32::restore_window_by_id(&window_id)
                                .await
                                .map_err(|e| DeviceError::AdapterFailure {
                                    message: format!("restore_window_by_id failed: {e}"),
                                });
                        }
                        self.desktop
                            .focus_window_by_id(&window_id)
                            .await
                            .map_err(|e| DeviceError::AdapterFailure {
                                message: e.to_string(),
                            })
                    }
                    _ => Err(DeviceError::UnsupportedCapability {
                        capability: format!("local_window_{action}"),
                    }),
                }
            })
        }

        fn set_execution_mode(&self, mode: ExecutionMode) {
            LocalDesktopAdapter::set_execution_mode(self, mode);
        }

        fn is_write_allowed(&self) -> bool {
            LocalDesktopAdapter::is_write_allowed(self)
        }
    }
}

#[cfg(feature = "desktop")]
pub use local_desktop::LocalDesktopAdapter;
