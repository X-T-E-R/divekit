//! Thin [`DeviceAdapter`] mounting `divekit-devices-remote::v42` (Vibe42 remote desktop
//! control + H.264 Annex-B `v42 desktop stream`) onto [`crate::DeviceRuntime`].

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use divekit_contract::{CoordMapper, MouseButton, canonical_domains_for_target, strip_prefix_ascii_ci};
use divekit_devices_remote::error::RemoteDriverError;
use divekit_devices_remote::v42::cli::list_windows;
use divekit_devices_remote::v42::control::V42NativeTarget;
use divekit_devices_remote::v42::{
    V42CliProbe, V42ComputerCatalog, V42ControlConfig, V42ControlSession, V42DesktopStream,
    V42GlobalOptions, V42StreamConfig, list_computers,
};
use futures::future::BoxFuture;
use parking_lot::Mutex as SyncMutex;
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterConnectContext, AdapterConnectOutput, AdapterObserveOutput, AdapterStepOutcome,
    DeviceAdapter, NativeStreamGuard, WriteFence,
};
use crate::adapters::{
    build_target_geometry, prepare_steps, transcode_image_bytes_for_observe,
};
use crate::model::{
    ActionStep, CapabilityState, ConnectionPhase, ConnectionState, ControlState, CoordinateMode,
    DeviceError, DeviceKind, FrameTransform, LocalWindowEntry, ObserveOptions, TargetGeometry, TargetOrigin,
    TargetPresence, TargetRecord, now_unix_ms,
};
use crate::stream::{
    MediaKind, ScreenFrameHeader, ScreenFramePacket, ScreenHub, generation_to_wire_epoch,
    media_flags,
};

mod cua;

/// Configurable runtime budgets for [`V42DeviceAdapter`].
#[derive(Clone, Debug)]
pub struct V42AdapterConfig {
    /// Timeout for `v42 computer list` discovery calls (milliseconds).
    pub list_timeout_ms: u64,
    /// Interpolation step count for `v42` drag operations.
    pub default_drag_steps: u32,
}

impl Default for V42AdapterConfig {
    fn default() -> Self {
        Self {
            list_timeout_ms: 8_000,
            default_drag_steps: 10,
        }
    }
}

#[derive(Clone)]
struct LiveV42Session {
    context: V42GlobalOptions,
    computer_id: String,
    session: Arc<V42ControlSession>,
}

/// Thin Vibe42 remote desktop adapter delegating CLI probing, NDJSON control,
/// and H.264 Annex-B desktop streaming directly to `divekit-devices-remote::v42`.
pub struct V42DeviceAdapter {
    probe: V42CliProbe,
    global_opts: V42GlobalOptions,
    config: V42AdapterConfig,
    /// Donor-parsed catalog mapping `target_id -> (V42GlobalOptions, computer_id)` (S06).
    known_targets: Arc<SyncMutex<HashMap<String, (V42GlobalOptions, String)>>>,
    sessions: Arc<SyncMutex<HashMap<String, LiveV42Session>>>,
    obs_seq: AtomicU64,
}

impl Default for V42DeviceAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl V42DeviceAdapter {
    #[must_use]
    pub fn new() -> Self {
        Self::with_config(
            V42CliProbe::new(),
            V42GlobalOptions::default(),
            V42AdapterConfig::default(),
        )
    }

    #[must_use]
    pub fn with_probe(probe: V42CliProbe, global_opts: V42GlobalOptions) -> Self {
        Self::with_config(probe, global_opts, V42AdapterConfig::default())
    }

    #[must_use]
    pub fn with_config(
        probe: V42CliProbe,
        global_opts: V42GlobalOptions,
        config: V42AdapterConfig,
    ) -> Self {
        Self {
            probe,
            global_opts,
            config,
            known_targets: Arc::new(SyncMutex::new(HashMap::new())),
            sessions: Arc::new(SyncMutex::new(HashMap::new())),
            obs_seq: AtomicU64::new(0),
        }
    }

    /// Attach a pre-constructed [`V42ControlSession`] (e.g. backed by `tokio::io::duplex`
    /// via `V42ControlSession::from_stdio`) for deterministic contract testing without
    /// spawning an external `v42` CLI process.
    pub fn attach_session_for_test(
        &self,
        target_key: &str,
        computer_id: impl Into<String>,
        session: Arc<V42ControlSession>,
    ) {
        let cid = computer_id.into();
        let ctx = self.global_opts.clone();
        self.known_targets
            .lock()
            .insert(target_key.to_owned(), (ctx.clone(), cid.clone()));
        self.sessions.lock().insert(
            target_key.to_owned(),
            LiveV42Session {
                context: ctx,
                computer_id: cid,
                session,
            },
        );
    }

    /// Resolve the donor `(V42GlobalOptions, computer_id)` pair for `target_key` (S06).
    ///
    /// Uses the donor-discovered catalog first; for directly addressed canonical keys
    /// matching `RemoteTargetKey::V42Desktop::canonical_id` (`v42:[<namespace>/]<computer_id>:desktop`),
    /// reconstructs the exact namespace options (`profile:`, `team:`, `companion:`, `data_dir:`)
    /// and pure `computer_id` without guessing by last colon.
    fn resolve_context_and_computer_id(
        &self,
        target_key: &str,
    ) -> Result<(V42GlobalOptions, String), DeviceError> {
        if let Some(live) = self.sessions.lock().get(target_key) {
            return Ok((live.context.clone(), live.computer_id.clone()));
        }
        if let Some(known) = self.known_targets.lock().get(target_key) {
            return Ok(known.clone());
        }

        let rest = strip_prefix_ascii_ci(target_key, "v42:").ok_or_else(|| {
            DeviceError::InvalidRequest {
                message: format!("invalid V42 target key '{target_key}'"),
            }
        })?;
        let body = rest.trim();
        let without_suffix = body.strip_suffix(":desktop").unwrap_or(body).trim();
        if without_suffix.is_empty() {
            return Err(DeviceError::InvalidRequest {
                message: format!("empty V42 computer_id in '{target_key}'"),
            });
        }

        let mut opts = self.global_opts.clone();
        let computer_id = if let Some((ns_part, comp_part)) = without_suffix.rsplit_once('/') {
            let comp = comp_part.trim();
            if comp.is_empty() {
                return Err(DeviceError::InvalidRequest {
                    message: format!("empty V42 computer_id in '{target_key}'"),
                });
            }
            for segment in ns_part.split('|').map(str::trim).filter(|s| !s.is_empty()) {
                if let Some(v) = segment.strip_prefix("profile:") {
                    opts.profile = Some(v.to_owned());
                } else if let Some(v) = segment.strip_prefix("team:") {
                    opts.team_id = Some(v.to_owned());
                } else if let Some(v) = segment.strip_prefix("companion:") {
                    opts.companion_root = Some(v.to_owned());
                } else if let Some(v) = segment.strip_prefix("data_dir:") {
                    opts.data_dir = Some(v.to_owned());
                } else {
                    return Err(DeviceError::InvalidRequest {
                        message: format!(
                            "unrecognized V42 namespace qualifier '{segment}' in '{target_key}'"
                        ),
                    });
                }
            }
            comp.to_owned()
        } else {
            without_suffix.to_owned()
        };

        Ok((opts, computer_id))
    }

    fn geometry(target: V42NativeTarget) -> TargetGeometry {
        let mut geometry = build_target_geometry(target.width, target.height, (0, 0), None, 1);
        geometry.display_id = Some(match target.window_id {
            Some(window) => format!("{}/window:{window}", target.display_id),
            None => target.display_id.to_string(),
        });
        geometry
    }

    fn map_button(button: MouseButton) -> &'static str {
        match button {
            MouseButton::Left => "left",
            MouseButton::Right => "right",
            MouseButton::Middle => "middle",
        }
    }

    fn map_remote_error(err: RemoteDriverError) -> DeviceError {
        match err {
            RemoteDriverError::Cancelled { operation } => DeviceError::Cancelled {
                reason: operation,
            },
            RemoteDriverError::Unsupported(msg) => DeviceError::UnsupportedCapability {
                capability: msg,
            },
            RemoteDriverError::InvalidArguments(msg) => DeviceError::InvalidRequest { message: msg },
            other => DeviceError::AdapterFailure {
                message: other.to_string(),
            },
        }
    }
}

impl DeviceAdapter for V42DeviceAdapter {
    fn adapter_id(&self) -> &'static str {
        "v42-desktop"
    }

    fn capabilities(&self) -> &'static [&'static str] {
        &["remote.v42.v1"]
    }

    fn owns_target(&self, target_key: &str) -> bool {
        strip_prefix_ascii_ci(target_key, "v42:").is_some()
    }

    fn supported_codecs(&self) -> &'static [MediaKind] {
        &[MediaKind::H264AnnexB, MediaKind::Jpeg, MediaKind::Png]
    }

    fn supported_codecs_for_target(&self, target_key: &str) -> Vec<MediaKind> {
        if self.has_active_session(target_key) {
            vec![MediaKind::H264AnnexB, MediaKind::Jpeg, MediaKind::Png]
        } else {
            vec![MediaKind::Jpeg, MediaKind::Png]
        }
    }

    fn has_active_session(&self, target_key: &str) -> bool {
        self.sessions.lock().contains_key(target_key)
    }

    fn discover_targets(
        &self,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<Vec<TargetRecord>, DeviceError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(DeviceError::Cancelled {
                    reason: "v42 discover cancelled".to_owned(),
                });
            }
            let info = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(DeviceError::Cancelled {
                        reason: "v42 probe cancelled".to_owned(),
                    });
                }
                res = self.probe.probe() => match res {
                    Ok(info) => info,
                    // Clean hosts without `v42` CLI installed legitimately have zero V42 targets.
                    Err(RemoteDriverError::NotFound(_)) => return Ok(Vec::new()),
                    // Real CLI failure (auth/broken binary/exec error) must NOT masquerade as an empty catalog (F06).
                    Err(err) => return Err(Self::map_remote_error(err)),
                },
            };
            let computers = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(DeviceError::Cancelled {
                        reason: "v42 list_computers cancelled".to_owned(),
                    });
                }
                res = list_computers(
                    std::path::Path::new(&info.path),
                    &self.global_opts,
                    self.config.list_timeout_ms,
                ) => res.map_err(Self::map_remote_error)?,
            };

            let catalog = V42ComputerCatalog::from_records(computers);
            let mut known_updates = Vec::new();
            let mut out = Vec::new();
            for comp in catalog.records() {
                if !comp.has_desktop {
                    continue;
                }
                let key = comp.target_id();
                known_updates.push((key.clone(), (comp.context.clone(), comp.computer_id.clone())));

                let live_opt = self.sessions.lock().get(&key).cloned();
                let (presence, phase, generation, live_ref, usable, blocked, geom) =
                    if let Some(live) = live_opt {
                        if live.session.is_closed().await {
                            // F06: Prune dead closed session instead of projecting Ready.
                            self.sessions.lock().remove(&key);
                            let mut b = BTreeMap::new();
                            b.insert("observe".to_owned(), "session_closed".to_owned());
                            b.insert("act".to_owned(), "session_closed".to_owned());
                            (
                                TargetPresence::Offline,
                                ConnectionPhase::Lost,
                                0,
                                None,
                                vec!["connect".to_owned()],
                                b,
                                None,
                            )
                        } else {
                            let control_enabled = live.session.is_control_enabled().await;
                            let geom = live.session.native_target().await.map(Self::geometry);
                            let mut usable = vec!["observe".to_owned(), "stream".to_owned()];
                            let mut blocked = BTreeMap::new();
                            if control_enabled == Some(false) {
                                blocked.insert(
                                    "act".to_owned(),
                                    "remote_control_disabled".to_owned(),
                                );
                            } else if geom.is_some() {
                                usable.push("act".to_owned());
                                cua::advertise(&live.session, &mut usable).await;
                            }
                            (
                                TargetPresence::Online,
                                ConnectionPhase::Ready,
                                1,
                                Some(comp.computer_id.clone()),
                                usable,
                                blocked,
                                geom,
                            )
                        }
                    } else if comp.online {
                        let mut b = BTreeMap::new();
                        b.insert("observe".to_owned(), "not_connected".to_owned());
                        b.insert("act".to_owned(), "not_connected".to_owned());
                        (
                            TargetPresence::Configured,
                            ConnectionPhase::Detached,
                            0,
                            None,
                            vec!["connect".to_owned()],
                            b,
                            None,
                        )
                    } else {
                        let mut b = BTreeMap::new();
                        b.insert("connect".to_owned(), "computer_offline".to_owned());
                        (
                            TargetPresence::Offline,
                            ConnectionPhase::Detached,
                            0,
                            None,
                            Vec::new(),
                            b,
                            None,
                        )
                    };

                out.push(TargetRecord {
                    key: key.clone(),
                    aliases: vec![comp.computer_id.clone()],
                    kind: DeviceKind::V42Desktop,
                    label: if comp.label.trim().is_empty() {
                        key.clone()
                    } else {
                        comp.label.clone()
                    },
                    origin: TargetOrigin::Discovered,
                    saved: false,
                    endpoints: Vec::new(),
                    presence,
                    connection: ConnectionState {
                        phase,
                        generation,
                        live_ref,
                        transport: Some("v42-cli".to_owned()),
                        reason: None,
                    },
                    caps: CapabilityState {
                        supported: cua::supported(&usable, true),
                        usable,
                        blocked_by: blocked,
                    },
                    last_verified_at_ms: Some(now_unix_ms()),
                    stale_since_ms: None,
                    geometry: geom,
                    input_domains: canonical_domains_for_target(&key),
                    control: ControlState::default(),
                    revision: 0,
                });
            }

            {
                let mut known = self.known_targets.lock();
                for (k, v) in known_updates {
                    known.insert(k, v);
                }
            }
            Ok(out)
        })
    }

    fn connect(
        &self,
        target_key: &str,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
        self.connect_with_context(target_key, AdapterConnectContext::default(), cancel)
    }

    fn connect_with_context(
        &self,
        target_key: &str,
        ctx: AdapterConnectContext,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
        let key = target_key.to_owned();
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(DeviceError::Cancelled {
                    reason: "v42 connect cancelled".to_owned(),
                });
            }
            let (context, computer_id) = self.resolve_context_and_computer_id(&key)?;
            let info = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(DeviceError::Cancelled {
                        reason: "v42 probe cancelled".to_owned(),
                    });
                }
                res = self.probe.probe() => res.map_err(Self::map_remote_error)?,
            };

            let mut cfg = V42ControlConfig::new(&computer_id);
            cfg.context = context.clone();
            let session = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(DeviceError::Cancelled {
                        reason: "v42 control connect cancelled".to_owned(),
                    });
                }
                res = V42ControlSession::connect(&info, &cfg) => Arc::new(res.map_err(Self::map_remote_error)?),
            };

            if let Some(secret) = ctx.secret {
                let unlock_res = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        let _ = session.disconnect().await;
                        return Err(DeviceError::Cancelled {
                            reason: "v42 unlock cancelled".to_owned(),
                        });
                    }
                    res = session.unlock(secret.as_str()) => res,
                };
                if let Err(err) = unlock_res {
                    let _ = session.disconnect().await;
                    return Err(Self::map_remote_error(err));
                }
            }

            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let _ = session.disconnect().await;
                    return Err(DeviceError::Cancelled {
                        reason: "v42 status check cancelled".to_owned(),
                    });
                }
                res = session.status() => if let Err(err) = res {
                    let _ = session.disconnect().await;
                    return Err(Self::map_remote_error(err));
                },
            };

            if cancel.is_cancelled() {
                let _ = session.disconnect().await;
                return Err(DeviceError::Cancelled {
                    reason: "v42 connect cancelled".to_owned(),
                });
            }

            // F06: Verify session is genuinely open and project real `control` flag.
            if session.is_closed().await {
                let reason = session
                    .closed_reason()
                    .await
                    .unwrap_or_else(|| "v42 session closed during connect".to_owned());
                return Err(DeviceError::AdapterFailure { message: reason });
            }
            let control_enabled = session.is_control_enabled().await;
            let mut usable_caps = vec!["observe".to_owned(), "stream".to_owned()];
            let mut blocked_by = BTreeMap::new();
            if control_enabled == Some(false) {
                blocked_by.insert("act".to_owned(), "remote_control_disabled".to_owned());
            } else {
                usable_caps.push("act".to_owned());
                cua::advertise(&session, &mut usable_caps).await;
            }

            let Some(target) = session.native_target().await else {
                let _ = session.disconnect().await;
                return Err(DeviceError::AdapterFailure {
                    message: "V42 status missing native display/window geometry".into(),
                });
            };
            self.known_targets
                .lock()
                .insert(key.clone(), (context.clone(), computer_id.clone()));
            self.sessions.lock().insert(
                key,
                LiveV42Session {
                    context,
                    computer_id: computer_id.clone(),
                    session,
                },
            );
            Ok(AdapterConnectOutput {
                live_ref: Some(computer_id),
                transport: "v42-cli".to_owned(),
                geometry: Some(Self::geometry(target)),
                supported_caps: cua::supported(&usable_caps, false),
                usable_caps,
                blocked_by,
            })
        })
    }

    fn disconnect(
        &self,
        target_key: &str,
        _cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<(), DeviceError>> {
        let key = target_key.to_owned();
        Box::pin(async move {
            let live = self.sessions.lock().remove(&key);
            if let Some(live) = live {
                let _ = live.session.disconnect().await;
            }
            Ok(())
        })
    }

    fn observe(
        &self,
        target_key: &str,
        options: &ObserveOptions,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterObserveOutput, DeviceError>> {
        let key = target_key.to_owned();
        let mut opts = options.clone();
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(DeviceError::Cancelled {
                    reason: "v42 observe cancelled".to_owned(),
                });
            }
            let live = self
                .sessions
                .lock()
                .get(&key)
                .cloned()
                .ok_or_else(|| DeviceError::TargetNotFound {
                    target: key.clone(),
                })?;
            if live.session.is_closed().await {
                self.sessions.lock().remove(&key);
                return Err(DeviceError::AdapterFailure {
                    message: format!("V42 session '{key}' is closed"),
                });
            }
            if live.session.negotiated("observe", &[]).await {
                return self.observe_cua(&live.session, &opts, cancel).await;
            }
            let val = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(DeviceError::Cancelled {
                        reason: "v42 screenshot cancelled".to_owned(),
                    });
                }
                res = live.session.screenshot() => res.map_err(Self::map_remote_error)?,
            };
            let target = V42NativeTarget::from_payload(&val).ok_or_else(|| DeviceError::AdapterFailure {
                message: "V42 screenshot missing native display/window geometry".into(),
            })?;
            let geometry = Self::geometry(target);
            let raw_bytes = if let Some(b64) = val
                .get("data")
                .or_else(|| val.get("image"))
                .or_else(|| val.get("png_base64"))
                .and_then(|v| v.as_str())
            {
                let stripped = b64.split_once(',').map_or(b64, |(_, tail)| tail);
                base64::engine::general_purpose::STANDARD
                    .decode(stripped)
                    .map_err(|e| DeviceError::AdapterFailure {
                        message: format!("invalid base64 in V42 screenshot: {e}"),
                    })?
            } else if let Some(path) = val.get("path").and_then(|v| v.as_str()) {
                tokio::fs::read(path)
                    .await
                    .map_err(|e| DeviceError::AdapterFailure {
                        message: format!("failed to read V42 screenshot path '{path}': {e}"),
                    })?
            } else {
                return Err(DeviceError::AdapterFailure {
                    message: "V42 screenshot response did not contain image data or path"
                        .to_owned(),
                });
            };

            let crop_applied = if let Some(roi) = opts.roi {
                let picture = image::ImageReader::new(std::io::Cursor::new(&raw_bytes))
                    .with_guessed_format()
                    .map_err(|err| DeviceError::AdapterFailure {
                        message: err.to_string(),
                    })?
                    .into_dimensions()
                    .map_err(|err| DeviceError::AdapterFailure {
                        message: err.to_string(),
                    })?;
                let bounds = geometry.content_rect;
                let mapper = bounds
                    .clip_roi(roi)
                    .and_then(|crop| CoordMapper::new(bounds, crop, picture, None))
                    .map_err(|err| DeviceError::InvalidRequest {
                        message: err.to_string(),
                    })?;
                opts.roi = Some(mapper.sampled_roi());
                Some(mapper.roi)
            } else {
                None
            };
            let (encoded, _, _) = transcode_image_bytes_for_observe(&raw_bytes, &opts, &[])?;
            let obs_id = if opts.passive {
                self.obs_seq.load(Ordering::Relaxed)
            } else {
                self.obs_seq.fetch_add(1, Ordering::Relaxed) + 1
            };
            Ok(AdapterObserveOutput {
                remote: None,
                observation_id: obs_id,
                source_seq: obs_id,
                captured_at_ms: now_unix_ms(),
                encoding: encoded.encoding,
                width: encoded.width,
                height: encoded.height,
                geometry,
                bytes: encoded.bytes,
                pointer: None,
                active_window_title: None,
                accessibility: Default::default(),
                crop_applied,
            })
        })
    }

    fn start_native_stream(
        &self,
        target_key: &str,
        generation: u64,
        geometry_rev: u32,
        codec: MediaKind,
        screen_hub: Arc<ScreenHub>,
        cancel: CancellationToken,
        guard: NativeStreamGuard,
    ) -> bool {
        if codec != MediaKind::H264AnnexB {
            return false;
        }
        // Only start native H.264 stream when a live session exists (F05), and use the
        // exact donor `(context, computer_id)` from `resolve_context_and_computer_id` (S06).
        let Some(live) = self.sessions.lock().get(target_key).cloned() else {
            return false;
        };
        let probe = self.probe.clone();
        let key = target_key.to_owned();
        tokio::spawn(async move {
            let _guard = guard;
            let info = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                res = probe.probe() => match res {
                    Ok(i) => i,
                    Err(_) => {
                        let _ = screen_hub.emit_lost(&key, "v42_cli_unavailable");
                        return;
                    }
                },
            };
            let Some(target) = live.session.native_target().await else {
                screen_hub.close_codec_consumers(&key, codec, "v42_missing_native_geometry");
                return;
            };
            let geometry = Self::geometry(target);
            let mut cfg = V42StreamConfig::new(&live.computer_id);
            cfg.context = live.context.clone();
            cfg.window = target.window_id;
            cfg.display_id = target.window_id.is_none().then_some(target.display_id);
            let mut stream = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                res = V42DesktopStream::spawn(&info, &cfg) => match res {
                    Ok(s) => s,
                    Err(_) => {
                        let _ = screen_hub.emit_lost(&key, "v42_stream_spawn_failed");
                        return;
                    }
                },
            };

            let sub_change = screen_hub.subscriber_change_notify(&key);
            let mut frame_seq = 0u32;
            while !cancel.is_cancelled()
                && screen_hub.subscriber_count_for_codec(&key, MediaKind::H264AnnexB) > 0
            {
                // F03: Allocate capture-start watermark BEFORE awaiting upstream access units.
                let capture_seq = screen_hub.begin_capture(&key);
                let next = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    // F04: Wake immediately when last H.264 subscriber closes even if idle.
                    _ = sub_change.notified() => {
                        if screen_hub.subscriber_count_for_codec(&key, MediaKind::H264AnnexB) == 0 {
                            break;
                        }
                        continue;
                    }
                    res = stream.next_access_units() => res,
                };
                match next {
                    Ok(units) => {
                        // Config width/height describe the encoded picture. Never publish a frame
                        // for a different surface under the subscriber's original binding.
                        let status = stream.status().await;
                        if status.geometry_invalidated
                            || status.display_id.is_some_and(|id| id != target.display_id)
                            || status.window.is_some_and(|window| {
                                window.id != target.window_id
                                    || window.display_id != Some(target.display_id)
                                    || window.width != Some(target.width)
                                    || window.height != Some(target.height)
                            })
                            || live.session.native_target().await != Some(target)
                        {
                            screen_hub.close_codec_consumers(&key, codec, "v42_stream_target_changed");
                            break;
                        }
                        if units.is_empty() && stream.is_closed() {
                            let _ = screen_hub.emit_lost(&key, "v42_stream_eof");
                            break;
                        }
                        for au in units {
                            frame_seq = frame_seq.wrapping_add(1);
                            let mut flags = 0u16;
                            if au.keyframe || au.has_idr {
                                flags |= media_flags::KEYFRAME;
                            }
                            if au.has_sps && au.has_pps {
                                flags |= media_flags::CONFIG;
                            }
                            let hdr = ScreenFrameHeader::new(
                                MediaKind::H264AnnexB,
                                flags,
                                generation_to_wire_epoch(generation),
                                geometry_rev,
                                frame_seq,
                                0,
                                now_unix_ms().saturating_mul(1000),
                            );
                            screen_hub.publish_frame_for_generation_with_capture(
                                &key,
                                generation,
                                capture_seq,
                                Some(&geometry),
                                ScreenFramePacket {
                                    header: hdr,
                                    payload: Arc::from(au.annex_b),
                                },
                            );
                        }
                    }
                    Err(_) => {
                        let _ = screen_hub.emit_lost(&key, "v42_stream_error");
                        break;
                    }
                }
            }
            stream.disconnect().await;
        });
        true
    }

    fn execute_batch<'a>(
        &'a self,
        batch: divekit_core::execution::Dispatch<'a>,
    ) -> BoxFuture<
        'a,
        Result<(crate::ActionReceipt, Option<AdapterObserveOutput>), AdapterStepOutcome>,
    > {
        Box::pin(self.execute_cua(batch))
    }

    fn execute_steps(
        &self,
        target_key: &str,
        geometry: &TargetGeometry,
        _observation_id: u64,
        frame_transform: Option<&FrameTransform>,
        write_fence: Option<&WriteFence>,
        coordinate_mode: CoordinateMode,
        steps: &[ActionStep],
        cancel: CancellationToken,
    ) -> BoxFuture<'_, AdapterStepOutcome> {
        let key = target_key.to_owned();
        let steps_vec = prepare_steps(
            DeviceKind::V42Desktop,
            coordinate_mode,
            geometry,
            frame_transform,
            steps,
        );
        let fence = write_fence.cloned();
        let default_drag_steps = self.config.default_drag_steps.max(1);
        let expected_size = geometry.source_px;
        let expected_id = geometry.display_id.clone();

        Box::pin(async move {
            let steps_vec = match steps_vec {
                Ok(steps) => steps,
                Err(rejection) => return rejection,
            };
            let Some(live) = self.sessions.lock().get(&key).cloned() else {
                return AdapterStepOutcome::FailedBeforeDispatch {
                    completed_steps: 0,
                    error_code: "target_not_found".to_owned(),
                    error_message: format!("no active V42 control session for '{key}'"),
                };
            };
            let session = live.session;
            if session.is_closed().await {
                self.sessions.lock().remove(&key);
                return AdapterStepOutcome::FailedBeforeDispatch {
                    completed_steps: 0,
                    error_code: "session_closed".to_owned(),
                    error_message: format!("V42 control session '{key}' is closed"),
                };
            }
            if session.is_control_enabled().await == Some(false) {
                return AdapterStepOutcome::FailedBeforeDispatch {
                    completed_steps: 0,
                    error_code: "remote_control_disabled".to_owned(),
                    error_message: format!("V42 desktop '{key}' has remote control disabled"),
                };
            }

            if session.negotiated("act", &[]).await {
                return AdapterStepOutcome::rejected(
                    "unsupported_step",
                    "negotiated V42 batches require an action envelope",
                );
            }
            if steps_vec.iter().any(|s| {
                matches!(
                    s,
                    ActionStep::Drag {
                        duration_ms: Some(_),
                        ..
                    }
                )
            }) {
                return AdapterStepOutcome::rejected(
                    "unsupported_step",
                    "legacy V42 drag has no duration field",
                );
            }
            let mut completed = 0usize;
            for step in &steps_vec {
                if cancel.is_cancelled() {
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: completed,
                        error_code: "cancelled".to_owned(),
                        error_message: "V42 action batch cancelled".to_owned(),
                    };
                }
                if let Some(ref f) = fence
                    && let Err(err) = f.verify_live()
                {
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: completed,
                        error_code: "lease_revoked".to_owned(),
                        error_message: err.to_string(),
                    };
                }

                let current = session.native_target().await.map(Self::geometry);
                if current.is_none_or(|g| g.source_px != expected_size || g.display_id != expected_id) {
                    return AdapterStepOutcome::FailedBeforeDispatch {
                        completed_steps: completed,
                        error_code: "stale_observation".into(),
                        error_message: "V42 native display/window changed or unavailable".into(),
                    };
                }

                let res = match step {
                    ActionStep::Wait { duration_ms } => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                return AdapterStepOutcome::FailedBeforeDispatch {
                                    completed_steps: completed,
                                    error_code: "cancelled".to_owned(),
                                    error_message: "V42 wait cancelled".to_owned(),
                                };
                            }
                            _ = tokio::time::sleep(Duration::from_millis(*duration_ms)) => Ok(serde_json::Value::Null),
                        }
                    }
                    ActionStep::ReleaseAll => {
                        // V42 NDJSON control protocol executes atomic commands without held state.
                        Ok(serde_json::Value::Null)
                    }
                    ActionStep::Move { x, y } => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_move".to_owned() }),
                            r = session.move_pointer(*x, *y) => r,
                        }
                    }
                    ActionStep::Click {
                        x,
                        y,
                        button,
                        count,
                        modifiers,
                    } => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_click".to_owned() }),
                            r = session.click_with_modifiers(
                                *x,
                                *y,
                                Self::map_button(*button),
                                (*count).max(1),
                                modifiers,
                            ) => r,
                        }
                    }
                    ActionStep::Drag {
                        start_x,
                        start_y,
                        end_x,
                        end_y,
                        button,
                        steps,
                        ..
                    } => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_drag".to_owned() }),
                            r = session.drag(
                                *start_x,
                                *start_y,
                                *end_x,
                                *end_y,
                                Self::map_button(*button),
                                steps.unwrap_or(default_drag_steps),
                            ) => r,
                        }
                    }
                    ActionStep::Scroll {
                        x,
                        y,
                        delta_x,
                        delta_y,
                    } => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_scroll".to_owned() }),
                            r = session.scroll(
                                delta_x.round() as i32,
                                delta_y.round() as i32,
                                x.zip(*y),
                            ) => r,
                        }
                    }
                    ActionStep::KeyDown { key } | ActionStep::KeyUp { key } if key.trim().is_empty() => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "invalid_input".into(),
                            error_message: "empty key".into(),
                        };
                    }
                    ActionStep::Key { keys } => {
                        if keys.is_empty() {
                            return AdapterStepOutcome::FailedBeforeDispatch {
                                completed_steps: completed,
                                error_code: "invalid_request".to_owned(),
                                error_message: "V42 key step requires at least one key".to_owned(),
                            };
                        }
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_key".to_owned() }),
                            r = session.key(serde_json::Value::String(keys.join("+"))) => r,
                        }
                    }
                    ActionStep::Type { text, submit } => {
                        let r = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_type".to_owned() }),
                            r = session.type_text(text) => r,
                        };
                        if r.is_ok() && *submit {
                            if cancel.is_cancelled() {
                                Err(RemoteDriverError::Cancelled {
                                    operation: "v42_type_submit".to_owned(),
                                })
                            } else {
                                tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => Err(RemoteDriverError::Cancelled { operation: "v42_type_submit".to_owned() }),
                                    r2 = session.key(serde_json::Value::String("Return".to_owned())) => r2,
                                }
                            }
                        } else {
                            r
                        }
                    }
                    other => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "unsupported_step".to_owned(),
                            error_message: format!("V42 adapter does not support step {other:?}"),
                        };
                    }
                };

                match res {
                    Ok(_) => completed += 1,
                    // R3-10: Preserve explicit remote `409/human_controlling` as a deterministic
                    // pre-dispatch refusal scoped to this target (never flattened into
                    // `v42_dispatch_failed` / Unknown or conflated with local EmergencyStop).
                    Err(RemoteDriverError::HumanTakeoverActive {
                        target_id,
                        external,
                        reason,
                    }) => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "human_takeover_active".to_owned(),
                            error_message: format!(
                                "remote target '{target_id}' is under human control (external={external}): {reason}"
                            ),
                        };
                    }
                    Err(RemoteDriverError::NotDispatched { reason }) => {
                        let error_code = if reason.starts_with("v42_conflict") {
                            "v42_conflict"
                        } else {
                            "v42_not_dispatched"
                        };
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: error_code.to_owned(),
                            error_message: reason,
                        };
                    }
                    Err(RemoteDriverError::AuthRequired { target_id, message }) => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "v42_auth_required".to_owned(),
                            error_message: format!("{target_id}: {message}"),
                        };
                    }
                    Err(RemoteDriverError::AuthFailed { target_id, message }) => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "v42_auth_failed".to_owned(),
                            error_message: format!("{target_id}: {message}"),
                        };
                    }
                    Err(RemoteDriverError::TargetStopped { target_id, reason }) => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "v42_target_stopped".to_owned(),
                            error_message: format!("{target_id}: {reason}"),
                        };
                    }
                    Err(RemoteDriverError::InvalidArguments(msg)) => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "invalid_arguments".to_owned(),
                            error_message: msg,
                        };
                    }
                    Err(RemoteDriverError::Unsupported(msg)) => {
                        return AdapterStepOutcome::FailedBeforeDispatch {
                            completed_steps: completed,
                            error_code: "unsupported".to_owned(),
                            error_message: msg,
                        };
                    }
                    Err(err) => {
                        return AdapterStepOutcome::UncertainAfterDispatch {
                            completed_steps: completed,
                            first_unknown_step: completed,
                            error_code: if matches!(err, RemoteDriverError::Cancelled { .. }) {
                                "control_revoked".to_owned()
                            } else {
                                "v42_dispatch_failed".to_owned()
                            },
                            error_message: err.to_string(),
                        };
                    }
                }
            }

            AdapterStepOutcome::Executed {
                completed_steps: completed,
            }
        })
    }

    fn list_windows(
        &self,
        target_key: &str,
        query: Option<&str>,
    ) -> BoxFuture<'_, Result<Vec<LocalWindowEntry>, DeviceError>> {
        let route = self.resolve_context_and_computer_id(target_key);
        let query = query.map(|s| s.trim().to_lowercase());
        Box::pin(async move {
            let (context, computer_id) = route?;
            let info = self.probe.probe().await.map_err(Self::map_remote_error)?;
            let entries = list_windows(
                std::path::Path::new(&info.path),
                &context,
                &computer_id,
                self.config.list_timeout_ms,
            )
            .await
            .map_err(Self::map_remote_error)?;
            Ok(entries
                .into_iter()
                .filter(|window| {
                    query.as_ref().is_none_or(|q| {
                        window.title.to_lowercase().contains(q) || window.app_name.to_lowercase().contains(q)
                    })
                })
                .map(|window| LocalWindowEntry {
                    hwnd: window.id.to_string(),
                    title: window.title,
                    process_name: Some(window.app_name),
                    bounds: window.frame,
                    dpi: None,
                    elevated_uipi: false,
                    visible: !window.minimized,
                })
                .collect())
        })
    }

    fn release_all_inputs(&self) -> BoxFuture<'_, Result<(), DeviceError>> {
        Box::pin(async { Ok(()) })
    }

    fn release_inputs_for_target(
        &self,
        _target_key: &str,
        _owner_id: Option<&str>,
    ) -> BoxFuture<'_, Result<(), DeviceError>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod r3_v42_closure_tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    fn test_geometry() -> TargetGeometry {
        let mut geometry = build_target_geometry(1280, 720, (0, 0), None, 1);
        geometry.display_id = Some("1".into());
        geometry
    }

    async fn attach_mock_v42_session(
        responses: Vec<Option<String>>,
    ) -> (V42DeviceAdapter, tokio::task::JoinHandle<()>) {
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (client_read, client_write) = tokio::io::split(client_io);
        let (server_read, mut server_write) = tokio::io::split(server_io);

        let peer = tokio::spawn(async move {
            server_write
                .write_all(
                    b"{\"event\":\"status\",\"control\":true,\"display\":{\"id\":1,\"width\":1280,\"height\":720}}\n",
                )
                .await
                .unwrap();
            server_write.flush().await.unwrap();

            let mut lines = BufReader::new(server_read).lines();
            for reply_tpl in responses {
                let Some(line) = lines.next_line().await.unwrap() else {
                    break;
                };
                let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                let id = req.get("id").and_then(|v| v.as_u64()).unwrap_or(1);
                match reply_tpl {
                    Some(tpl) => {
                        let out = tpl.replace("__ID__", &id.to_string());
                        server_write.write_all(out.as_bytes()).await.unwrap();
                        server_write.write_all(b"\n").await.unwrap();
                        server_write.flush().await.unwrap();
                    }
                    None => {
                        // Simulate mid-flight transport drop right after write.
                        drop(server_write);
                        return;
                    }
                }
            }
        });

        let session = V42ControlSession::from_stdio(
            "m1-test",
            "v42:m1-test:desktop",
            client_read,
            client_write,
        )
        .await
        .expect("v42 duplex handshake");

        let adapter = V42DeviceAdapter::new();
        adapter.attach_session_for_test("v42:m1-test:desktop", "m1-test", Arc::new(session));
        (adapter, peer)
    }

    #[tokio::test]
    async fn r3_10_adapter_distinguishes_human_takeover_409_generic_conflict_and_transport_drop() {
        // 1. Explicit 409 human_controlling -> FailedBeforeDispatch("human_takeover_active").
        // 2. Generic 409 resource_conflict -> FailedBeforeDispatch("v42_conflict").
        // 3. Generic 409 conflict whose free-form message mentions "human" -> still FailedBeforeDispatch("v42_conflict").
        // 4. Transport EOF -> UncertainAfterDispatch("v42_dispatch_failed").
        let (adapter, peer) = attach_mock_v42_session(vec![
            Some(
                r#"{"id":__ID__,"ok":false,"error":{"status":409,"code":"human_controlling","message":"human is actively controlling remote desktop"}}"#
                    .to_owned(),
            ),
            Some(
                r#"{"id":__ID__,"ok":false,"error":{"status":409,"code":"resource_conflict","message":"window busy"}}"#
                    .to_owned(),
            ),
            Some(
                r#"{"id":__ID__,"ok":false,"error":{"status":409,"code":"conflict","message":"cannot rename human-resources folder while locked"}}"#
                    .to_owned(),
            ),
            None,
        ])
        .await;

        let click = vec![ActionStep::Click {
            x: 120.0,
            y: 240.0,
            button: MouseButton::Left,
            count: 1,
            modifiers: Vec::new(),
        }];
        let geom = test_geometry();

        // V42 only accepts atomic key chords. Unsupported edges must leave all replies unread.
        for (step, code) in [
            (ActionStep::KeyDown { key: "w".into() }, "unsupported_step"),
            (ActionStep::KeyUp { key: "w".into() }, "unsupported_step"),
            (ActionStep::KeyDown { key: String::new() }, "invalid_input"),
        ] {
            let result = adapter.execute_steps(
                "v42:m1-test:desktop", &geom, 1, None, None, CoordinateMode::TargetPixels,
                &[step], CancellationToken::new(),
            ).await;
            assert!(matches!(result, AdapterStepOutcome::FailedBeforeDispatch {
                completed_steps: 0, ref error_code, ..
            } if error_code == code));
        }

        let out_human = adapter
            .execute_steps(
                "v42:m1-test:desktop",
                &geom,
                1,
                None,
                None,
                CoordinateMode::TargetPixels,
                &click,
                CancellationToken::new(),
            )
            .await;
        match out_human {
            AdapterStepOutcome::FailedBeforeDispatch {
                completed_steps,
                error_code,
                error_message,
            } => {
                assert_eq!(completed_steps, 0);
                assert_eq!(error_code, "human_takeover_active");
                assert!(
                    error_message.contains("external=true"),
                    "msg: {error_message}"
                );
            }
            other => panic!("expected FailedBeforeDispatch(human_takeover_active), got {other:?}"),
        }

        // 2. Generic HTTP 409 (not human_controlling) -> FailedBeforeDispatch("v42_conflict"),
        // NEVER misclassified as human_takeover_active or UncertainAfterDispatch.
        let out_conflict = adapter
            .execute_steps(
                "v42:m1-test:desktop",
                &geom,
                2,
                None,
                None,
                CoordinateMode::TargetPixels,
                &click,
                CancellationToken::new(),
            )
            .await;
        match out_conflict {
            AdapterStepOutcome::FailedBeforeDispatch {
                completed_steps,
                error_code,
                error_message,
            } => {
                assert_eq!(completed_steps, 0);
                assert_eq!(error_code, "v42_conflict");
                assert!(
                    error_message.contains("resource_conflict"),
                    "msg: {error_message}"
                );
            }
            other => panic!("expected FailedBeforeDispatch(v42_conflict), got {other:?}"),
        }

        // 2b. Generic 409 whose free-form message happens to contain "human" MUST NOT be
        // misclassified as human_takeover_active.
        let out_human_word_conflict = adapter
            .execute_steps(
                "v42:m1-test:desktop",
                &geom,
                3,
                None,
                None,
                CoordinateMode::TargetPixels,
                &click,
                CancellationToken::new(),
            )
            .await;
        match out_human_word_conflict {
            AdapterStepOutcome::FailedBeforeDispatch {
                completed_steps,
                error_code,
                error_message,
            } => {
                assert_eq!(completed_steps, 0);
                assert_eq!(error_code, "v42_conflict");
                assert!(
                    error_message.contains("human-resources"),
                    "msg: {error_message}"
                );
            }
            other => {
                panic!("expected FailedBeforeDispatch(v42_conflict) for generic 409 mentioning 'human', got {other:?}")
            }
        }

        // 3. Transport EOF after write -> UncertainAfterDispatch("v42_dispatch_failed").
        let out_eof = adapter
            .execute_steps(
                "v42:m1-test:desktop",
                &geom,
                4,
                None,
                None,
                CoordinateMode::TargetPixels,
                &click,
                CancellationToken::new(),
            )
            .await;
        match out_eof {
            AdapterStepOutcome::UncertainAfterDispatch {
                completed_steps,
                first_unknown_step,
                error_code,
                ..
            } => {
                assert_eq!(completed_steps, 0);
                assert_eq!(first_unknown_step, 0);
                assert_eq!(error_code, "v42_dispatch_failed");
            }
            other => panic!("expected UncertainAfterDispatch(v42_dispatch_failed), got {other:?}"),
        }

        peer.await.unwrap();
    }
}

#[cfg(test)]
mod split_tests {
    use super::*;
    use crate::{ActionEnvelope, Binding, DeliveryStatus, DeviceRuntime, FrameEncoding};
    use divekit_contract::Rect;
    use serde_json::{Value, json};
    use std::fs;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    const KEY: &str = "v42:a:desktop";

    // Exercise the probe, catalog, control and desktop windows argv of the real CLI runner.
    fn local_cli() -> (tempfile::TempDir, Arc<V42DeviceAdapter>) {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let (name, script) = (
            "v42.cmd",
            r#"@echo off
setlocal EnableDelayedExpansion
cd /d "%~dp0"
if "%1"=="--version" (echo v42 1& exit /b)
if "%1"=="--help" (echo computer& exit /b)
if "%2"=="--help" (echo control& echo windows& echo stream& exit /b)
:next
if "%1"=="" exit /b 2
if "%1"=="list" (type computers& exit /b)
if "%1"=="windows" goto windows
if "%1"=="control" goto control
if "%1"=="stream" goto stream
shift
goto next
:stream
>stream-args echo %*
type frame.h264
exit /b 0
:windows
type %2.json
if "%2"=="old" exit /b 6
exit /b 0
:control
echo {"event":"status","control":true,"display":{"id":1,"width":800,"height":600}}
for %%i in (1 2 3) do (
set /p line=
>>received echo !line!
type reply%%i
)
set /p line=
"#,
        );
        #[cfg(not(windows))]
        let (name, script) = (
            "v42.sh",
            r#"#!/bin/sh
cd "${0%/*}"
while [ "$#" -gt 0 ]; do
case "$1" in
--version) echo 'v42 1'; exit;;
--help) printf 'computer\ncontrol\nwindows\nstream\n'; exit;;
stream) echo "$*" >stream-args; cat frame.h264; exit;;
list) cat computers; exit;;
windows) cat "$2.json"; if [ "$2" = old ]; then exit 6; fi; exit 0;;
control) echo '{"event":"status","control":true,"display":{"id":1,"width":800,"height":600}}'
for i in 1 2 3; do read -r line; echo "$line" >> received; cat "reply$i"; done
read -r line; exit;;
esac
shift
done
exit 2
"#,
        );
        let script_path = dir.path().join(name);
        fs::write(&script_path, script).unwrap();
        let put = |name: &str, value: Value| fs::write(dir.path().join(name), format!("{value}\n")).unwrap();
        put(
            "computers",
            json!({"ok":true,"data":{"computers":[{
                "id":"a", "online":true, "featureset":["desktop.v1","desktop.windows.v1"]
            }]}}),
        );
        put(
            "reply1",
            json!({"ok":true,"id":1,"data":{
                "computer_id":"a", "control":true,
                "display":{"id":2,"width":1920,"height":1080},
                "window":{"id":8,"display_id":2,"width":512,"height":288},
                "picture":{"width":256,"height":144}
            }}),
        );
        for id in [2, 3] {
            put(
                &format!("reply{id}"),
                json!({"ok":true,"id":id,"data":{"display_id":2}}),
            );
        }
        for (computer, title, id) in [("a", "Editor", 51), ("b", "Calendar", 52)] {
            put(
                &format!("{computer}.json"),
                json!({"ok":true,"data":{"computer_id":computer,"windows":[{
                    "id":id,"title":title,"app_name":"Work","frame":{"x":-10,"y":2,"width":50,"height":80},"minimized":false
                }]}}),
            );
        }
        put(
            "old.json",
            json!({"ok":false,"error":{"code":"desktop_unsupported","message":"not available"}}),
        );
        let adapter =
            V42DeviceAdapter::with_probe(V42CliProbe::with_override(script_path), V42GlobalOptions::default());
        (dir, Arc::new(adapter))
    }

    fn click(modifiers: Vec<String>) -> ActionStep {
        ActionStep::Click {
            x: 500.,
            y: 500.,
            count: 1,
            button: MouseButton::Left,
            modifiers,
        }
    }

    fn batch(rt: &DeviceRuntime, binding: Binding, id: &str, steps: Vec<ActionStep>) -> ActionEnvelope {
        ActionEnvelope {
            binding,
            lease_epoch: rt.arbiter().domain_epoch(&canonical_domains_for_target(KEY)[0]),
            lease_id: None,
            owner_id: "split".into(),
            frame_ref: None,
            call_id: id.into(),
            coordinate_mode: CoordinateMode::Normalized1000,
            steps,
            observe_after: false,
            override_human_takeover: None,
        }
    }

    #[tokio::test]
    async fn split_v42_list_windows_routes_two_computers_and_distinguishes_unsupported() {
        let (dir, adapter) = local_cli();
        let rt = DeviceRuntime::new_in_memory();
        rt.register_adapter(adapter);
        for (key, id, title) in [(KEY, "51", "Editor"), ("v42:b:desktop", "52", "Calendar")] {
            let windows = rt.list_windows(Some(key), None).await.unwrap();
            assert_eq!(windows.len(), 1);
            assert_eq!(windows[0].hwnd, id);
            assert_eq!(windows[0].title, title);
            assert_eq!(windows[0].bounds.x, -10);
        }
        assert!(rt.list_windows(Some(KEY), Some("calendar")).await.unwrap().is_empty());
        assert_eq!(rt.list_windows(Some(KEY), Some("WORK")).await.unwrap().len(), 1);
        fs::copy(dir.path().join("b.json"), dir.path().join("a.json")).unwrap();
        assert!(matches!(
            rt.list_windows(Some(KEY), None).await,
            Err(DeviceError::AdapterFailure { .. })
        ));
        assert!(matches!(
            rt.list_windows(Some("v42:old:desktop"), None).await,
            Err(DeviceError::UnsupportedCapability { .. })
        ));
    }

    #[tokio::test]
    async fn split_v42_connect_and_discover_use_selected_window_before_first_screenshot() {
        let (dir, adapter) = local_cli();
        let out = adapter.connect(KEY, CancellationToken::new()).await.unwrap();
        let geom = out.geometry.expect("native window from status reply");
        assert_eq!(geom.source_px, (512, 288));
        let discovered = adapter.discover_targets(CancellationToken::new()).await.unwrap();
        assert_eq!(discovered[0].geometry.as_ref(), Some(&geom));
        for (mode, step) in [
            (CoordinateMode::Normalized1000, click(vec![])),
            (CoordinateMode::TargetPixels, ActionStep::Move { x: 511., y: 287. }),
        ] {
            let out = adapter
                .execute_steps(KEY, &geom, 0, None, None, mode, &[step], CancellationToken::new())
                .await;
            assert_eq!(out, AdapterStepOutcome::Executed { completed_steps: 1 });
        }
        adapter.disconnect(KEY, CancellationToken::new()).await.unwrap();
        let received: Vec<Value> = fs::read_to_string(dir.path().join("received"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(received[0]["op"], "status");
        assert_eq!(received[1]["x"], 256.);
        assert_eq!(received[1]["y"], 144.);
        assert_eq!(received[2]["x"], 511.);
        assert_eq!(received[2]["y"], 287.);
    }

    fn shot() -> Value {
        let image = image::RgbaImage::from_fn(256, 144, |x, y| image::Rgba([x as u8, y as u8, 12, 255]));
        let mut png = std::io::Cursor::new(Vec::new());
        image.write_to(&mut png, image::ImageFormat::Png).unwrap();
        json!({"width":256,"height":144,"display":{"id":1,"width":512,"height":288},"window":null,
            "png_base64":base64::engine::general_purpose::STANDARD.encode(png.into_inner())})
    }

    async fn duplex(
        adapter: &V42DeviceAdapter,
        mut screenshot: Value,
    ) -> (Arc<V42ControlSession>, Arc<SyncMutex<Vec<Value>>>) {
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(client);
        peer.write_all(b"{\"event\":\"status\",\"control\":true,\"display\":{\"id\":1,\"width\":512,\"height\":288},\"picture\":{\"width\":256,\"height\":144}}\n").await.unwrap();
        let session = Arc::new(V42ControlSession::from_stdio("a", KEY, read, write).await.unwrap());
        adapter.attach_session_for_test(KEY, "a", session.clone());
        let inputs = Arc::new(SyncMutex::new(vec![]));
        let wire = inputs.clone();
        tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(peer);
            let mut lines = BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                let req: Value = serde_json::from_str(&line).unwrap();
                let data = match req["op"].as_str().unwrap() {
                    "close" => break,
                    "screenshot" => screenshot.clone(),
                    "select_display" => {
                        assert_eq!(req["display"], 2);
                        screenshot["display"]["id"] = json!(2);
                        let event =
                            json!({"event":"status","control":true,"display":screenshot["display"],"window":null});
                        write.write_all(format!("{event}\n").as_bytes()).await.unwrap();
                        json!({"display":screenshot["display"],"window":null,"control":true})
                    }
                    "move" | "click" | "drag" | "scroll" => {
                        wire.lock().push(req.clone());
                        json!({"display_id":screenshot["display"]["id"]})
                    }
                    op => panic!("unexpected {op}"),
                };
                let reply = json!({"id":req["id"],"ok":true,"data":data});
                write.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            }
        });
        (session, inputs)
    }

    async fn cua_runtime() -> (
        tempfile::TempDir,
        Arc<DeviceRuntime>,
        tokio::io::DuplexStream,
    ) {
        let (dir, adapter) = local_cli();
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(client);
        let status = json!({"event":"status","control":true,"display":{"id":1,"width":512,"height":288},
            "control_ops":{"act":["steps","call_id","coord_mode","shot_id","context_id","target_generation","observe_after"],
                "observe":["format","include_image","register_shot","include_a11y"]}});
        peer.write_all(format!("{status}\n").as_bytes())
            .await
            .unwrap();
        let session = Arc::new(
            V42ControlSession::from_stdio("a", KEY, read, write)
                .await
                .unwrap(),
        );
        adapter.attach_session_for_test(KEY, "a", session);
        let rt = DeviceRuntime::new_in_memory();
        rt.register_adapter(adapter);
        rt.refresh_all(CancellationToken::new()).await;
        (dir, rt, peer)
    }

    fn cua_state() -> Value {
        json!({"owner_kind":"agent", "epoch":9,"manual_lock":false,"active_gesture":false,"soft_yield_remaining_ms":0,"soft_yield_window_ms":0,"physical_watch_active":true,"emergency_cooldown_remaining_ms":0})
    }

    #[tokio::test]
    async fn fusion_v42_observe_after_failure_preserves_accepted_batch() {
        let (_dir, rt, peer) = cua_runtime().await;
        let mut action = batch(
            &rt,
            rt.current_binding(KEY).unwrap(),
            "after",
            vec![
                ActionStep::Key {
                    keys: vec!["Tab".into()],
                },
                ActionStep::Key {
                    keys: vec!["Enter".into()],
                },
            ],
        );
        action.observe_after = true;
        let respond = async {
            let mut peer = BufReader::new(peer);
            let mut line = String::new();
            peer.read_line(&mut line).await.unwrap();
            let req: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(req["op"], "act");
            assert_eq!(req["call_id"], "after");
            assert_eq!(req["observe_after"], true);
            assert_eq!(
                req["steps"],
                json!([{"op":"key","keys":["Tab"]},{"op":"key","keys":["Enter"]}])
            );
            let reply = json!({"id":req["id"],"ok":true,"data":{
                "call_id":"after","context_id":"ctx","delivery_status":"accepted",
                "completed_steps":2,"total_steps":2,"deduplicated":false,"cleanup_unconfirmed":false,
                "control_state":cua_state(),"observation":null,"step_results":[
                    {"index":0,"op":"key","delivery_status":"accepted"},
                    {"index":1,"op":"key","delivery_status":"accepted","error":{
                        "code":"stale_observation","message":"observation invalidated","retryable":false}}
                ]}});
            peer.get_mut()
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(rt.act(action, CancellationToken::new()), respond)
        })
        .await
        .unwrap();
        let receipt = result.unwrap();
        assert_eq!(
            receipt.delivery_status,
            DeliveryStatus::Accepted,
            "{receipt:?}"
        );
        assert_eq!(receipt.completed_steps, 2);
        assert_eq!(receipt.first_unknown_step, None);
        assert_eq!(receipt.error_code, None);
        assert_eq!(receipt.error_message, None);
        assert_eq!(
            receipt.observe_after_error.as_deref(),
            Some("observation invalidated")
        );
    }

    #[tokio::test]
    async fn fusion_v42_routes_refs_and_original_coordinates_only_as_one_negotiated_batch() {
        let (_dir, rt, peer) = cua_runtime().await;
        let peer = tokio::spawn(async move {
            let mut peer = BufReader::new(peer);
            let control = cua_state();
            for id in 1..=4 {
                let mut line = String::new();
                peer.read_line(&mut line).await.unwrap();
                let req: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(req["id"], id);
                let data = if id <= 2 {
                    assert_eq!(req["op"], "observe");
                    assert_eq!(req["include_a11y"], true);
                    json!({"shot_id":format!("shot:{id}"), "context_id":"ctx", "target_generation":54321,"geometry_rev":44,"captured_at_ms":1234,
                        "geometry":{"kind":"display","display_id":1,"origin_x":-512,"origin_y":0,"width":512,"height":288,"scale_percent":100,"rotation_deg":0,"occluded":false,"delivered_width":256,"delivered_height":144},
                        "format":"png","image_base64":shot()["png_base64"],"control_state":control,
                        "a11y":{"nodes":[{"ref_id":"ax:2","role":"button","enabled":true,"focused":false,"evidence":"retained"}],"truncated":false,"coord_space":"target_pixels"}})
                } else {
                    assert_eq!(req["op"], "act");
                    assert_eq!(req["call_id"], if id == 3 { "batch" } else { "partial" });
                    assert_eq!(req["context_id"], "ctx");
                    assert_eq!(req["target_generation"], 54321);
                    assert_eq!(req["shot_id"], "shot:1");
                    assert_eq!(req["coord_mode"], "image_pixels");
                    assert_eq!(
                        req["steps"],
                        json!([
                            {"op":"click_ref","ref_id":"ax:2","button":"left","count":1,"modifiers":[]},
                            {"op":"type_ref","ref_id":"ax:2","text":"字","newline_mode":"shift_enter"},
                            {"op":"scroll","dx":0,"dy":-7},
                            {"op":"drag","x1":2.5,"y1":1.,"x2":255.,"y2":143.,"button":"left","steps":37,"duration_ms":80}
                        ])
                    );
                    if id == 3 {
                        json!({"call_id":"batch","context_id":"ctx","delivery_status":"accepted","completed_steps":4,"total_steps":4,"deduplicated":true,"cleanup_unconfirmed":false,"control_state":control,
                            "step_results":[{"index":0,"op":"click_ref","delivery_status":"accepted"},{"index":1,"op":"type_ref","delivery_status":"accepted"},{"index":2,"op":"scroll","delivery_status":"accepted"},{"index":3,"op":"drag","delivery_status":"accepted"}]})
                    } else {
                        json!({"call_id":"partial","context_id":"ctx","delivery_status":"unknown","completed_steps":1,"total_steps":4,"first_uncertain_step":1,"deduplicated":false,"cleanup_unconfirmed":true,"control_state":control,
                            "step_results":[{"index":0,"op":"click_ref","delivery_status":"accepted"},{"index":1,"op":"type_ref","delivery_status":"unknown","error":{"code":"disconnected","message":"lost","retryable":false}}]})
                    }
                };
                let reply = json!({"id":id,"ok":true,"data":data});
                peer.get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .await
                    .unwrap();
            }
        });
        let opts = ObserveOptions {
            include_accessibility: true,
            ..Default::default()
        };
        let shot = rt
            .observe(KEY, opts.clone(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(shot.frame_ref.captured_at_ms, 1234);
        assert_eq!(shot.accessibility.nodes[0].node_ref, "ax:2");
        rt.observe(KEY, opts, CancellationToken::new())
            .await
            .unwrap();
        let mut action = batch(&rt, shot.frame_ref.binding.clone(), "batch", serde_json::from_value(json!([
            {"kind":"click_ref","ref_id":"ax:2"}, {"kind":"type_ref","ref_id":"ax:2","text":"字"},
            {"kind":"scroll","deltaY":-7}, {"kind":"drag","startX":2.5,"startY":1,"endX":255,"endY":143,"steps":37,"durationMs":80}
        ])).unwrap());
        action.frame_ref = Some(shot.frame_ref);
        action.coordinate_mode = CoordinateMode::ImagePixels;
        let receipt = rt
            .act(action.clone(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            receipt.delivery_status,
            DeliveryStatus::Accepted,
            "{receipt:?}"
        );
        assert!(receipt.deduplicated);
        assert_eq!(receipt.completed_steps, 4);
        action.call_id = "partial".into();
        let partial = rt.act(action, CancellationToken::new()).await.unwrap();
        assert_eq!(partial.delivery_status, DeliveryStatus::Unknown);
        assert_eq!(
            (partial.completed_steps, partial.first_unknown_step),
            (1, Some(1))
        );
        assert_eq!(partial.error_code.as_deref(), Some("disconnected"));
        assert!(partial.cleanup_unconfirmed.is_some());
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn split_v42_native_click_drag_scroll_and_modifier_batch() {
        let (_dir, adapter) = local_cli();
        let (_session, wire) = duplex(&adapter, shot()).await;
        let rt = DeviceRuntime::new_in_memory();
        rt.register_adapter(adapter);
        rt.refresh_all(CancellationToken::new()).await;
        let frame = rt
            .observe(KEY, ObserveOptions::default(), CancellationToken::new())
            .await
            .unwrap();
        let binding = frame.frame_ref.binding;
        let refusal = batch(
            &rt,
            binding.clone(),
            "old-ref",
            vec![
                click(vec![]),
                serde_json::from_value(json!({"kind":"click_ref","ref_id":"opaque"})).unwrap(),
            ],
        );
        let refusal = rt.act(refusal, CancellationToken::new()).await.unwrap();
        assert_eq!(refusal.delivery_status, DeliveryStatus::NotDispatched);
        assert_eq!(refusal.error_code.as_deref(), Some("unsupported_step"));
        assert!(wire.lock().is_empty());
        let bad = batch(
            &rt,
            binding.clone(),
            "ctrl",
            vec![click(vec![]), click(vec!["Ctrl".into()])],
        );
        let receipt = rt.act(bad, CancellationToken::new()).await.unwrap();
        assert_eq!(
            (receipt.delivery_status, receipt.completed_steps, wire.lock().len()),
            (DeliveryStatus::NotDispatched, 0, 0)
        );
        let good = batch(
            &rt,
            binding,
            "normal",
            vec![
                click(vec![]),
                ActionStep::Drag {
                    start_x: 0.,
                    start_y: 0.,
                    end_x: 1000.,
                    end_y: 1000.,
                    button: MouseButton::Left,
                    duration_ms: None,
                    steps: None,
                },
                ActionStep::Scroll {
                    x: Some(500.),
                    y: Some(1000.),
                    delta_x: 2.,
                    delta_y: -3.,
                },
                serde_json::from_value(json!({"kind":"scroll", "delta_y":7})).unwrap(),
                serde_json::from_value(json!({"kind":"drag", "startX":0, "startY":0, "endX":1000, "endY":1000, "steps":37})).unwrap(),
            ],
        );
        let receipt = rt.act(good, CancellationToken::new()).await.unwrap();
        assert_eq!(receipt.delivery_status, DeliveryStatus::Accepted, "{receipt:?}");
        let wire = wire.lock();
        assert_eq!(wire.len(), 5);
        assert_eq!(
            wire[0],
            json!({"id":2,"op":"click","x":256.,"y":144.,"button":"left","count":1})
        );
        assert_eq!(
            wire[1],
            json!({"id":3,"op":"drag","x1":0.,"y1":0.,"x2":511.,"y2":287.,"button":"left","steps":10})
        );
        assert_eq!(wire[2], json!({"id":4,"op":"scroll","x":256.,"y":287.,"dx":2,"dy":-3}));
        assert_eq!(wire[3], json!({"id":5,"op":"scroll","dx":0,"dy":7}));
        assert_eq!(
            wire[4],
            json!({"id":6,"op":"drag","x1":0.,"y1":0.,"x2":511.,"y2":287.,"button":"left","steps":37})
        );
    }

    #[tokio::test]
    async fn split_v42_native_roi_selects_picture_pixels_and_requires_native_geometry() {
        let adapter = V42DeviceAdapter::new();
        let mut missing = shot();
        missing["display"] = Value::Null;
        let _ = duplex(&adapter, missing).await;
        assert!(
            adapter
                .observe(KEY, &ObserveOptions::default(), CancellationToken::new())
                .await
                .is_err()
        );
        let mut window = shot();
        window["window"] = json!({"id":3,"display_id":1,"width":1024,"height":576});
        let _ = duplex(&adapter, window).await;
        let roi = Rect {
            x: 801,
            y: 400,
            width: 30,
            height: 200,
        };
        let opts = ObserveOptions {
            encoding: FrameEncoding::RgbaRaw,
            roi: Some(roi),
            ..Default::default()
        };
        let out = adapter.observe(KEY, &opts, CancellationToken::new()).await.unwrap();
        assert_eq!(out.geometry.source_px, (1024, 576));
        assert_eq!(out.crop_applied, Some(Rect { height: 176, ..roi }));
        assert_eq!((out.width, out.height), (8, 44));
        assert_eq!(&out.bytes[..4], &[200, 100, 12, 255]);
        assert_eq!(&out.bytes[out.bytes.len() - 4..], &[207, 143, 12, 255]);
    }

    #[tokio::test]
    async fn split_v42_stream_uses_selected_surface_and_native_binding() {
        use crate::stream::{ScreenEvent, ScreenOffer};
        let (dir, adapter) = local_cli();
        let mut window = shot();
        window["window"] = json!({"id":8,"display_id":1,"width":480,"height":270});
        let _ = duplex(&adapter, window).await;
        // Annex B SPS + PPS + IDR from v42_migration_contract::v42_stream_args_annexb_and_frames.
        let frame = b"\0\0\0\x01\x67\x42\xe0\x1f\xab\0\0\0\x01\x68\xce\x3c\x80\0\0\0\x01\x65\x88\x84";
        fs::write(dir.path().join("frame.h264"), frame).unwrap();
        let rt = DeviceRuntime::new_in_memory();
        rt.register_adapter(adapter);
        rt.refresh_all(CancellationToken::new()).await;
        let binding = rt
            .observe(KEY, ObserveOptions::default(), CancellationToken::new())
            .await
            .unwrap()
            .frame_ref
            .binding;
        let sub = rt.subscribe(binding.clone(), &ScreenOffer::default()).unwrap();
        assert_eq!(sub.ready().geometry.as_ref().unwrap().source_px, (480, 270));
        let event = tokio::time::timeout(Duration::from_secs(5), sub.recv()).await.unwrap();
        let Some(ScreenEvent::Frame(packet)) = event else {
            panic!("{event:?}")
        };
        assert_eq!(packet.header.geometry_rev, binding.geometry_rev);
        assert_eq!(&*packet.payload, frame);
        let argv = fs::read_to_string(dir.path().join("stream-args")).unwrap();
        assert!(argv.contains("--window 8") && !argv.contains("--display"), "{argv}");
    }

    #[tokio::test]
    async fn split_v42_same_size_display_switch_rejects_old_binding_before_observe() {
        let (_dir, adapter) = local_cli();
        let (session, wire) = duplex(&adapter, shot()).await;
        let rt = DeviceRuntime::new_in_memory();
        rt.register_adapter(adapter);
        rt.refresh_all(CancellationToken::new()).await;
        let capture = || rt.observe(KEY, ObserveOptions::default(), CancellationToken::new());
        let old = capture().await.unwrap().frame_ref.binding;
        session.select_display(2).await.unwrap();
        let stale = batch(&rt, old.clone(), "old", vec![click(vec![])]);
        let receipt = rt.act(stale, CancellationToken::new()).await.unwrap();
        assert_eq!(
            (receipt.delivery_status, wire.lock().len()),
            (DeliveryStatus::NotDispatched, 0)
        );
        let new = capture().await.unwrap().frame_ref.binding;
        assert_eq!(new.geometry_rev, old.geometry_rev + 1);
        let stale = batch(&rt, old, "old-after-rebind", vec![click(vec![])]);
        assert_eq!(
            rt.act(stale, CancellationToken::new()).await.unwrap().delivery_status,
            DeliveryStatus::NotDispatched
        );
        let fresh = batch(&rt, new, "new", vec![click(vec![])]);
        assert_eq!(
            rt.act(fresh, CancellationToken::new()).await.unwrap().delivery_status,
            DeliveryStatus::Accepted
        );
        assert_eq!(wire.lock().len(), 1);
    }
}
