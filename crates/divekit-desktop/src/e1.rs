use std::{
    io,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Duration,
};

use divekit_contract::{
    CoreIpcRequest, CoreIpcResponse, ExecutionReceipt, IPC_PROTOCOL_VERSION, IpcErrorCode,
    ServiceCapabilities,
};
use divekit_contract::InstanceMetadata;
use divekit_local_ipc::{
    CoreClientWireRequest, LocalListener, MAX_REQUEST, MAX_RESPONSE, is_browser_request,
    peer_pid, receive_raw, request_or_disconnect, send_msgpack, serve_until_cancelled,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use crate::control::{
    BrowserRuntime, BrowserServiceAdapter, CoreControlError, CoreControlHandle, CoreResultMsg,
    DesktopClaim, ExecutionMode, SessionResetReason,
};
/// Model-free `E1` IPC service shared by Form A and Form B.
///
/// High-priority control requests (`Stop`, `Pause`, `Resume`, `Status`,
/// `AcquireLease`, `ReleaseLease`, `UpdateCoexistence`, `ResetSession`,
/// `Shutdown`) use [`CoreControlHandle`]'s dedicated control lane ahead of the
/// serialized `Observe`/`Submit` request queue.
#[derive(Clone)]
pub struct CoreDaemonServer {
    inner: Arc<CoreDaemonInner>,
}

struct CoreDaemonInner {
    control: CoreControlHandle,
    /// Held for the server's entire lifetime so the process-level desktop
    /// claim cannot be taken while the service is running.
    _claim: Option<DesktopClaim>,
    instance: InstanceMetadata,
    cancel: CancellationToken,
    browser: OnceLock<BrowserRuntime>,
    /// Execution mode governing side-effecting `BrowserRequest::Run` scripts.
    /// `CoreControlHandle` does not expose its active mode, so Form A callers
    /// that mount a browser backend synchronize it via
    /// [`CoreDaemonServer::with_execution_mode`]. Fails closed to `DryRun`.
    execution_mode: std::sync::Arc<std::sync::Mutex<ExecutionMode>>,
}

impl CoreDaemonServer {
    pub fn new(control: CoreControlHandle, claim: Option<DesktopClaim>) -> Self {
        let instance = InstanceMetadata {
            pid: std::process::id(),
            nonce: control.service_instance_id(),
            protocol_version: IPC_PROTOCOL_VERSION,
        };
        Self {
            inner: Arc::new(CoreDaemonInner {
                control,
                _claim: claim,
                instance,
                cancel: CancellationToken::new(),
                browser: OnceLock::new(),
                execution_mode: std::sync::Arc::new(std::sync::Mutex::new(ExecutionMode::DryRun)),
            }),
        }
    }

    /// Sets the execution mode used to gate side-effecting browser scripts on
    /// this Form A service (match the `CoreControlConfig.execution_mode` used
    /// to start the wrapped [`CoreControlHandle`]).
    pub fn with_execution_mode(self, mode: ExecutionMode) -> Self {
        *self.inner.execution_mode.lock().unwrap_or_else(|e| e.into_inner()) = mode;
        self
    }

    /// Mounts a model-free `ego.v1` browser backend adapter onto this service.
    pub fn with_browser(self, adapter: Arc<dyn BrowserServiceAdapter>) -> Self {
        let mode = self.inner.execution_mode.clone();
        let runtime = BrowserRuntime::new(self.control().browser_stop_hub(), adapter)
            .with_execution_mode_source(move || *mode.lock().unwrap_or_else(|e| e.into_inner()));
        let _ = self.inner.browser.set(runtime);
        self
    }

    /// Mounts a pre-configured [`BrowserRuntime`] onto this service, binding it
    /// to this service's configured execution mode.
    pub fn with_browser_runtime(self, runtime: BrowserRuntime) -> Self {
        let mode = self.inner.execution_mode.clone();
        let runtime = runtime.with_execution_mode_source(move || *mode.lock().unwrap_or_else(|e| e.into_inner()));
        let _ = self.inner.browser.set(runtime);
        self
    }

    pub fn browser_runtime(&self) -> Option<&BrowserRuntime> {
        self.inner.browser.get()
    }

    pub fn capabilities(&self) -> ServiceCapabilities {
        ServiceCapabilities {
            ego_v1: self.inner.browser.get().is_some(),
            desktop_batch: true,
            observe_view: true,
        }
    }

    pub fn instance(&self) -> &InstanceMetadata {
        &self.inner.instance
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.cancel.clone()
    }

    pub fn control(&self) -> &CoreControlHandle {
        &self.inner.control
    }

    pub async fn request(&self, request: CoreIpcRequest) -> CoreIpcResponse {
        self.request_with_peer_pid(request, None).await
    }

    pub async fn request_with_peer_pid(
        &self,
        request: CoreIpcRequest,
        peer_pid: Option<u32>,
    ) -> CoreIpcResponse {
        match request {
            CoreIpcRequest::Status => {
                let session = match self.control().status().await {
                    Ok(session) => session,
                    Err(error) => return core_error_response(error),
                };
                let coexistence = match self.control().coexistence_policy().await {
                    Ok(policy) => policy,
                    Err(error) => return core_error_response(error),
                };
                CoreIpcResponse::Status {
                    session,
                    coexistence,
                    instance: self.instance().clone(),
                    capabilities: self.capabilities(),
                    route: None,
                }
            }
            CoreIpcRequest::ListMonitors => match self.control().display_topology().await {
                Ok(topology) => CoreIpcResponse::Monitors(topology),
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::Observe(capture) => self.observe(capture).await,
            CoreIpcRequest::ObservePassive(capture) => self.observe_passive(capture).await,
            CoreIpcRequest::ObserveView(req) => match self.control().observe_view(req).await {
                Ok((meta, image)) => CoreIpcResponse::ObservationView { meta, image },
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::AcquireLease {
                holder,
                domain,
                ttl_ms,
            } => match self
                .control()
                .acquire_lease_with_peer_pid(holder, domain, ttl_ms.map(Duration::from_millis), peer_pid)
                .await
            {
                Ok(Ok(lease)) => CoreIpcResponse::LeaseGranted(lease),
                Ok(Err(owner)) => CoreIpcResponse::Busy { owner },
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::ReleaseLease { lease_id, holder } => {
                match self.control().release_lease(lease_id, holder).await {
                    Ok(true) => CoreIpcResponse::LeaseReleased,
                    Ok(false) => CoreIpcResponse::Error {
                        code: IpcErrorCode::LeaseInvalid,
                        message: "Lease is not active or was already released".into(),
                    },
                    Err(error) => core_error_response(error),
                }
            }
            CoreIpcRequest::Submit {
                lease,
                envelope,
                action,
            } => match self
                .control()
                .submit_with_lease(lease, envelope, action)
                .await
            {
                Ok(CoreResultMsg::Executed { receipt, timings }) => {
                    CoreIpcResponse::Submitted {
                        receipt: ExecutionReceipt {
                            observation_id: receipt.observation_id,
                            queued_ms: u64::try_from(timings.queued.as_millis())
                                .unwrap_or(u64::MAX),
                            grounding_ms: None,
                            execution_ms: u64::try_from(timings.execution.as_millis())
                                .unwrap_or(u64::MAX),
                        },
                    }
                }
                Ok(CoreResultMsg::Batch(receipt)) => CoreIpcResponse::BatchSubmitted { receipt },
                Ok(CoreResultMsg::Planned {
                    observation_id,
                    planned_steps,
                }) => CoreIpcResponse::Planned {
                    observation_id,
                    planned_steps,
                },
                Ok(CoreResultMsg::Failed(message)) => CoreIpcResponse::Error {
                    code: IpcErrorCode::InvalidRequest,
                    message,
                },
                Ok(CoreResultMsg::Nack {
                    reason,
                    current_generation,
                    current_revision,
                }) => CoreIpcResponse::Error {
                    code: IpcErrorCode::RevisionConflict,
                    message: format!(
                        "{reason} (generation {current_generation}, revision {current_revision})"
                    ),
                },
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::Stop => match self.control().stop_with_report().await {
                Ok(report) => CoreIpcResponse::Stopped(report),
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::Pause => match self.control().pause().await {
                Ok(()) => CoreIpcResponse::Accepted,
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::Resume => match self.control().resume().await {
                Ok(()) => CoreIpcResponse::Accepted,
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::ResetSession => match self
                .control()
                .reset_session(SessionResetReason::UserRequested)
                .await
            {
                Ok(_) => CoreIpcResponse::Accepted,
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::UpdateCoexistence(policy) => match self
                .control()
                .set_coexistence_policy(policy)
                .await
            {
                Ok(_) => CoreIpcResponse::Accepted,
                Err(error) => core_error_response(error),
            },
            CoreIpcRequest::Browser(call) => {
                let Some(browser) = self.inner.browser.get() else {
                    return browser_backend_unavailable();
                };
                CoreIpcResponse::Browser(browser.execute(call).await)
            }
            CoreIpcRequest::BrowserCancel { command_id, caller } => {
                let Some(browser) = self.inner.browser.get() else {
                    return browser_backend_unavailable();
                };
                CoreIpcResponse::Browser(browser.cancel(command_id, &caller))
            }
            #[cfg(feature = "desktop-direct")]
            CoreIpcRequest::DesktopDirectCapabilities
            | CoreIpcRequest::DesktopDirect { .. }
            | CoreIpcRequest::CancelActive { .. } => CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                message: "DesktopDirect is served by the Form B daemon".into(),
            },
            CoreIpcRequest::Shutdown => match self.control().shutdown().await {
                Ok(()) => CoreIpcResponse::Accepted,
                Err(error) => core_error_response(error),
            },
            #[cfg(not(feature = "desktop-direct"))]
            #[allow(unreachable_patterns)]
            _ => CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                message: "DesktopDirect is served by the Form B daemon".into(),
            },
        }
    }

    async fn observe(&self, capture: crate::desktop::CaptureRequest) -> CoreIpcResponse {
        let before = self.control().boundary_snapshot();
        let observation = match self.control().observe(capture).await {
            Ok(observation) => observation,
            Err(error) => return core_error_response(error),
        };
        let frame = observation.frame.clone();
        let encoded = tokio::task::spawn_blocking(move || {
            divekit_frame::encode_jpeg_rgba(
                frame.as_ref(),
                divekit_contract::DEFAULT_JPEG_QUALITY,
                divekit_contract::JpegSubsampling::S444,
            )
        })
        .await;
        // W01-07: Refuse to emit an observation encoded before a Stop or ResetSession boundary.
        let after = self.control().boundary_snapshot();
        if after.session_id != before.session_id
            || after.generation_id != before.generation_id
            || after.execution_epoch != before.execution_epoch
            || matches!(
                after.state,
                divekit_contract::SessionState::Paused
                    | divekit_contract::SessionState::Terminated
                    | divekit_contract::SessionState::Editing
            )
        {
            return CoreIpcResponse::Error {
                code: IpcErrorCode::Blocked,
                message: "Observation superseded by stop or session reset".into(),
            };
        }
        match encoded {
            Ok(Ok(image)) => CoreIpcResponse::Observation {
                observation_id: observation.observation_id,
                bounds: observation.bounds.into(),
                image,
                monitors: observation.monitors.into_iter().map(Into::into).collect(),
                active_window: observation.active_window.map(Into::into),
                pointer: observation.pointer.map(Into::into),
            },
            Ok(Err(error)) => CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                message: format!("JPEG encode failed: {error}"),
            },
            Err(error) => CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                message: format!("Capture encode task aborted: {error}"),
            },
        }
    }

    async fn observe_passive(&self, capture: crate::desktop::CaptureRequest) -> CoreIpcResponse {
        let observation = match self.control().observe_passive(capture).await {
            Ok(observation) => observation,
            Err(error) => return core_error_response(error),
        };
        let frame = observation.frame.clone();
        let encoded = tokio::task::spawn_blocking(move || {
            divekit_frame::encode_jpeg_rgba(
                frame.as_ref(),
                divekit_contract::DEFAULT_JPEG_QUALITY,
                divekit_contract::JpegSubsampling::S444,
            )
        })
        .await;
        match encoded {
            Ok(Ok(image)) => CoreIpcResponse::Observation {
                observation_id: observation.observation_id,
                bounds: observation.bounds.into(),
                image,
                monitors: observation.monitors.into_iter().map(Into::into).collect(),
                active_window: observation.active_window.map(Into::into),
                pointer: observation.pointer.map(Into::into),
            },
            Ok(Err(error)) => CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                message: format!("JPEG encode failed: {error}"),
            },
            Err(error) => CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                message: format!("Capture encode task aborted: {error}"),
            },
        }
    }
}

fn browser_backend_unavailable() -> CoreIpcResponse {
    CoreIpcResponse::Error {
        code: IpcErrorCode::BrowserBackendUnavailable,
        message: "Browser backend (ego.v1) is not mounted on this service".into(),
    }
}

fn core_error_response(error: CoreControlError) -> CoreIpcResponse {
    match error {
        CoreControlError::Busy(owner) => CoreIpcResponse::Busy { owner },
        CoreControlError::LeaseRejected { code, message } => {
            CoreIpcResponse::Error { code, message }
        }
        CoreControlError::BackgroundStrictDenied => CoreIpcResponse::Error {
            code: IpcErrorCode::BackgroundStrictDenied,
            message: CoreControlError::BackgroundStrictDenied.to_string(),
        },
        CoreControlError::ConfirmationRequired => CoreIpcResponse::Error {
            code: IpcErrorCode::Blocked,
            message: CoreControlError::ConfirmationRequired.to_string(),
        },
        other @ CoreControlError::CleanupPending(_) => CoreIpcResponse::Error {
            code: IpcErrorCode::ControlUnavailable,
            message: other.to_string(),
        },
        CoreControlError::Claim(claim_err) => {
            let code = match claim_err {
                crate::control::ClaimError::Busy(_) => IpcErrorCode::Busy,
                crate::control::ClaimError::Io { .. } => IpcErrorCode::IoError,
            };
            CoreIpcResponse::Error {
                code,
                message: claim_err.to_string(),
            }
        }
        other => {
            let code = match &other {
                CoreControlError::Unavailable => IpcErrorCode::ControlUnavailable,
                CoreControlError::Blocked(_) => IpcErrorCode::Blocked,
                CoreControlError::InvalidRequest(_) | CoreControlError::InvalidRoi { .. } => {
                    IpcErrorCode::InvalidRequest
                }
                CoreControlError::StaleBinding(_) => IpcErrorCode::StaleBinding,
                CoreControlError::Desktop(desktop) => match desktop {
                    crate::desktop::DesktopError::Unavailable(_)
                    | crate::desktop::DesktopError::Backend(_) => IpcErrorCode::ControlUnavailable,
                    crate::desktop::DesktopError::StaleObservation(_)
                    | crate::desktop::DesktopError::InvalidInput(_) => IpcErrorCode::InvalidRequest,
                    crate::desktop::DesktopError::Cancelled => IpcErrorCode::Blocked,
                },
                CoreControlError::Busy(_)
                | CoreControlError::LeaseRejected { .. }
                | CoreControlError::BackgroundStrictDenied
                | CoreControlError::ConfirmationRequired
                | CoreControlError::CleanupPending(_)
                | CoreControlError::Claim(_) => IpcErrorCode::ControlUnavailable,
            };
            CoreIpcResponse::Error {
                code,
                message: other.to_string(),
            }
        }
    }
}

/// Bind synchronously so a successful return means this instance owns the endpoint.
pub fn spawn_core_ipc_server(
    endpoint: impl Into<PathBuf>,
    server: CoreDaemonServer,
) -> io::Result<JoinHandle<io::Result<()>>> {
    let mut listener = LocalListener::bind(endpoint.into(), server.instance())?;
    let cancel = server.cancellation_token();
    let guard = cancel.clone().drop_guard();
    Ok(tokio::spawn(async move {
        let _guard = guard;
        serve_until_cancelled(&mut listener, &cancel, |stream| {
            let peer_pid = peer_pid(&stream);
            serve_core(stream, server.clone(), peer_pid)
        })
        .await;
        Ok(())
    }))
}

async fn serve_core(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    server: CoreDaemonServer,
    peer_pid: Option<u32>,
) -> io::Result<()> {
    let bytes = tokio::time::timeout(
        Duration::from_secs(10),
        receive_raw(&mut stream, MAX_REQUEST),
    )
    .await??;
    let wire = match rmp_serde::from_slice::<CoreClientWireRequest>(&bytes) {
        Ok(wire) => {
            if wire.protocol_version != IPC_PROTOCOL_VERSION {
                let response = CoreIpcResponse::Error {
                    code: IpcErrorCode::ProtocolMismatch,
                    message: format!(
                        "IPC protocol v{IPC_PROTOCOL_VERSION} required: protocol version mismatch: expected {IPC_PROTOCOL_VERSION}, got {}",
                        wire.protocol_version
                    ),
                };
                return send_msgpack(&mut stream, &response, MAX_RESPONSE).await;
            }
            wire
        }
        Err(_) => {
            // Never fall back to an untagged legacy frame or execute it.
            let response = CoreIpcResponse::Error {
                code: IpcErrorCode::ProtocolMismatch,
                message: "Incompatible or legacy IPC protocol frame".into(),
            };
            return send_msgpack(&mut stream, &response, MAX_RESPONSE).await;
        }
    };
    let shutdown = matches!(wire.request, CoreIpcRequest::Shutdown);
    let response = if is_browser_request(&wire.request) {
        match request_or_disconnect(server.request_with_peer_pid(wire.request, peer_pid), &mut stream).await {
            Some(response) => response,
            None => return Ok(()),
        }
    } else {
        server.request_with_peer_pid(wire.request, peer_pid).await
    };
    let accepted_shutdown = shutdown && matches!(response, CoreIpcResponse::Accepted);
    let result = send_msgpack(&mut stream, &response, MAX_RESPONSE).await;
    if accepted_shutdown {
        server.cancellation_token().cancel();
    }
    result
}

#[cfg(test)]
mod core_tests {
    use std::sync::Arc;

    use divekit_local_ipc::CoreLocalIpcClient;
    use divekit_contract::{
        ActionPacing, Capabilities, ClientIdentity, CoexistencePolicy, CoreAction, Envelope,
        GrantOwner, InputDomain, OperationMode, SessionState,
    };
    use futures::future::BoxFuture;
    use futures::stream::BoxStream;
    use image::GenericImageView;
    use tokio::sync::Notify;

    use super::*;
    use crate::{
        control::CoreControlConfig,
        desktop::{
            CaptureRequest, DesktopBackend, DesktopError, FakeDesktop, InputEvent, MonitorInfo,
            Observation, Primitive, Receipt, Rect,
        },
    };

    fn endpoint_for_test() -> (PathBuf, Option<tempfile::TempDir>) {
        #[cfg(windows)]
        {
            let endpoint = PathBuf::from(format!(
                r"\\.\pipe\deskdive-core-test-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            (endpoint, None)
        }
        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().unwrap();
            let endpoint = dir.path().join("core.sock");
            (endpoint, Some(dir))
        }
    }

    fn small_desktop() -> FakeDesktop {
        FakeDesktop::with_monitors(vec![MonitorInfo {
            id: "primary".into(),
            bounds: Rect {
                x: 0,
                y: 0,
                width: 64,
                height: 48,
            },
            scale_factor: 1.0,
            primary: true,
            work_area: None,
        }])
        .unwrap()
    }

    async fn start_core(
        desktop: Arc<dyn DesktopBackend>,
    ) -> (
        CoreDaemonServer,
        CoreLocalIpcClient,
        JoinHandle<io::Result<()>>,
        (Option<tempfile::TempDir>, tempfile::TempDir),
    ) {
        let lock_dir = tempfile::tempdir().unwrap();
        let config = CoreControlConfig {
            lock_root: Some(lock_dir.path().to_path_buf()),
            ..CoreControlConfig::default()
        };
        let control = CoreControlHandle::start(config, desktop).await.unwrap();
        let server = CoreDaemonServer::new(control, None);
        let (endpoint, guard) = endpoint_for_test();
        let handle = spawn_core_ipc_server(endpoint.clone(), server.clone()).unwrap();
        let client = CoreLocalIpcClient::new(endpoint).with_timeout(Duration::from_secs(5));
        (server, client, handle, (guard, lock_dir))
    }

    async fn shutdown_core(server: &CoreDaemonServer, handle: JoinHandle<io::Result<()>>) {
        server.cancellation_token().cancel();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn core_ipc_round_trip_lease_observe_submit_and_shutdown() {
        let (server, client, handle, _guard) = start_core(Arc::new(small_desktop())).await;

        assert_eq!(server.instance().pid, std::process::id());
        assert_eq!(server.instance().protocol_version, IPC_PROTOCOL_VERSION);
        assert_eq!(
            server.instance().nonce,
            server.control().service_instance_id()
        );

        let status = match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status {
                session,
                coexistence,
                instance,
                capabilities,
                route,
            } => {
                assert_eq!(instance, *server.instance());
                assert_eq!(coexistence, CoexistencePolicy::default());
                assert!(!capabilities.ego_v1);
                assert_eq!(route, None);
                session
            }
            other => panic!("unexpected status reply: {other:?}"),
        };
        assert_eq!(status.state, SessionState::Ready);

        let observation_id = match client
            .request(CoreIpcRequest::Observe(CaptureRequest::default()))
            .await
            .unwrap()
        {
            CoreIpcResponse::Observation {
                observation_id,
                bounds,
                image,
                monitors,
                ..
            } => {
                assert_eq!(
                    bounds,
                    divekit_contract::Rect {
                        x: 0,
                        y: 0,
                        width: 64,
                        height: 48,
                    }
                );
                assert_eq!(monitors.len(), 1);
                assert!(image.starts_with(&[0xff, 0xd8]));
                let decoded = image::load_from_memory(&image).unwrap();
                assert_eq!(decoded.dimensions(), (64, 48));
                observation_id
            }
            other => panic!("unexpected observe reply: {other:?}"),
        };

        let holder = ClientIdentity::new("worker-3", GrantOwner::Cli, Some(std::process::id()));
        let domain = InputDomain::local_desktop();
        let lease = match client
            .request(CoreIpcRequest::AcquireLease {
                holder: holder.clone(),
                domain: domain.clone(),
                ttl_ms: Some(5_000),
            })
            .await
            .unwrap()
        {
            CoreIpcResponse::LeaseGranted(lease) => {
                assert_eq!(lease.holder, holder);
                assert_eq!(lease.domain, domain);
                assert_eq!(
                    lease.service_instance_id,
                    server.control().service_instance_id()
                );
                assert_eq!(lease.ttl_ms, Some(5_000));
                lease
            }
            other => panic!("unexpected lease reply: {other:?}"),
        };

        let other_holder = ClientIdentity::new("other", GrantOwner::Mcp, None);
        assert!(matches!(
            client
                .request(CoreIpcRequest::AcquireLease {
                    holder: other_holder,
                    domain: domain.clone(),
                    ttl_ms: None,
                })
                .await
                .unwrap(),
            CoreIpcResponse::Busy {
                owner: GrantOwner::Cli
            }
        ));

        let policy = CoexistencePolicy {
            operation_mode: OperationMode::Foreground,
            auto_yield: true,
            deadband_px: 12,
        };
        assert_eq!(
            client
                .request(CoreIpcRequest::UpdateCoexistence(policy))
                .await
                .unwrap(),
            CoreIpcResponse::Accepted
        );
        match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status { coexistence, .. } => assert_eq!(coexistence, policy),
            other => panic!("unexpected status reply: {other:?}"),
        }

        let envelope = Envelope {
            session_id: status.session_id.clone(),
            generation_id: status.generation_id,
            seq: 1,
            command_id: "inspect-1".into(),
            observation_id: Some(observation_id),
            scene_revision: status.scene_revision,
        };
        match client
            .request(CoreIpcRequest::Submit {
                lease: lease.clone(),
                envelope: envelope.clone(),
                action: CoreAction::Inspect { target: None },
            })
            .await
            .unwrap()
        {
            CoreIpcResponse::Submitted { receipt } => {
                assert_eq!(receipt.grounding_ms, None);
                assert!(receipt.observation_id > 0);
            }
            other => panic!("unexpected submit reply: {other:?}"),
        }

        // Lease validation errors keep their exact contract codes.
        let mut wrong_holder = lease.clone();
        wrong_holder.holder = ClientIdentity::new("intruder", GrantOwner::Cli, None);
        assert!(matches!(
            client
                .request(CoreIpcRequest::Submit {
                    lease: wrong_holder,
                    envelope: envelope.clone(),
                    action: CoreAction::Inspect { target: None },
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::HolderMismatch,
                ..
            }
        ));

        let mut wrong_domain = lease.clone();
        wrong_domain.domain = InputDomain::new("remote:desktop");
        assert!(matches!(
            client
                .request(CoreIpcRequest::Submit {
                    lease: wrong_domain,
                    envelope: envelope.clone(),
                    action: CoreAction::Inspect { target: None },
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::DomainMismatch,
                ..
            }
        ));

        let mut wrong_instance = lease.clone();
        wrong_instance.service_instance_id = uuid::Uuid::new_v4();
        assert!(matches!(
            client
                .request(CoreIpcRequest::Submit {
                    lease: wrong_instance,
                    envelope: envelope.clone(),
                    action: CoreAction::Inspect { target: None },
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::InstanceMismatch,
                ..
            }
        ));

        let mut wrong_lease = lease.clone();
        wrong_lease.lease_id = divekit_contract::GrantId(lease.lease_id.0.saturating_add(999));
        assert!(matches!(
            client
                .request(CoreIpcRequest::Submit {
                    lease: wrong_lease,
                    envelope: envelope.clone(),
                    action: CoreAction::Inspect { target: None },
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::LeaseInvalid,
                ..
            }
        ));

        // Only the exact holder may release the lease.
        assert!(matches!(
            client
                .request(CoreIpcRequest::ReleaseLease {
                    lease_id: lease.lease_id,
                    holder: ClientIdentity::new("intruder", GrantOwner::Cli, None),
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::HolderMismatch,
                ..
            }
        ));
        assert_eq!(
            client
                .request(CoreIpcRequest::ReleaseLease {
                    lease_id: lease.lease_id,
                    holder: holder.clone(),
                })
                .await
                .unwrap(),
            CoreIpcResponse::LeaseReleased
        );
        assert!(matches!(
            client
                .request(CoreIpcRequest::ReleaseLease {
                    lease_id: lease.lease_id,
                    holder,
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::LeaseInvalid,
                ..
            }
        ));
        assert!(matches!(
            client
                .request(CoreIpcRequest::Submit {
                    lease,
                    envelope,
                    action: CoreAction::Inspect { target: None },
                })
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::LeaseInvalid,
                ..
            }
        ));

        assert_eq!(
            client.request(CoreIpcRequest::Pause).await.unwrap(),
            CoreIpcResponse::Accepted
        );
        assert!(matches!(
            client
                .request(CoreIpcRequest::Observe(CaptureRequest::default()))
                .await
                .unwrap(),
            CoreIpcResponse::Error {
                code: IpcErrorCode::Blocked,
                ..
            }
        ));
        assert_eq!(
            client.request(CoreIpcRequest::Resume).await.unwrap(),
            CoreIpcResponse::Accepted
        );

        assert_eq!(
            client.request(CoreIpcRequest::ResetSession).await.unwrap(),
            CoreIpcResponse::Accepted
        );
        match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status { session, .. } => {
                assert_ne!(session.session_id, status.session_id);
            }
            other => panic!("unexpected status reply: {other:?}"),
        }

        match client.request(CoreIpcRequest::Stop).await.unwrap() {
            CoreIpcResponse::Stopped(report) => {
                assert!(report.cleanup_confirmed);
                assert_eq!(report.applied_prefix, 0);
                assert!(!report.in_flight_unknown);
            }
            other => panic!("expected Stopped(StopReport), got {other:?}"),
        }
        match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status { session, .. } => {
                assert_eq!(session.state, SessionState::Terminated);
            }
            other => panic!("unexpected status reply: {other:?}"),
        }

        assert_eq!(
            client.request(CoreIpcRequest::Shutdown).await.unwrap(),
            CoreIpcResponse::Accepted
        );
        server.cancellation_token().cancelled().await;
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn core_ipc_rejects_wrong_protocol_and_legacy_frames_without_executing() {
        let (server, client, handle, _guard) = start_core(Arc::new(small_desktop())).await;

        let wrong_version = client
            .request_with_version(IPC_PROTOCOL_VERSION + 1, CoreIpcRequest::Status)
            .await
            .unwrap();
        assert!(matches!(
            wrong_version,
            CoreIpcResponse::Error {
                code: IpcErrorCode::ProtocolMismatch,
                ..
            }
        ));
        let wrong_version_mutation = client
            .request_with_version(1, CoreIpcRequest::Stop)
            .await
            .unwrap();
        assert!(matches!(
            wrong_version_mutation,
            CoreIpcResponse::Error {
                code: IpcErrorCode::ProtocolMismatch,
                ..
            }
        ));

        // Untagged legacy v2 frames and unknown variants are rejected, never executed.
        for raw in [
            rmp_serde::to_vec_named(&"stop").unwrap(),
            rmp_serde::to_vec_named(&"status").unwrap(),
            rmp_serde::to_vec_named(&serde_json::json!({
                "observe": {"monitor_id": null, "max_size": null}
            }))
            .unwrap(),
            rmp_serde::to_vec_named(&serde_json::json!({
                "protocol_version": IPC_PROTOCOL_VERSION,
                "request": "unknown_variant"
            }))
            .unwrap(),
            rmp_serde::to_vec_named(&serde_json::Value::Null).unwrap(),
            vec![0xc1],
        ] {
            let reply = client.send_raw_bytes(&raw).await.unwrap();
            assert_eq!(
                reply,
                CoreIpcResponse::Error {
                    code: IpcErrorCode::ProtocolMismatch,
                    message: "Incompatible or legacy IPC protocol frame".into(),
                }
            );
        }

        match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status { session, .. } => {
                assert_eq!(session.state, SessionState::Ready);
            }
            other => panic!("unexpected status reply: {other:?}"),
        }

        shutdown_core(&server, handle).await;
    }

    struct BlockingApply {
        inner: FakeDesktop,
        entered: Arc<Notify>,
    }

    impl DesktopBackend for BlockingApply {
        fn observe(
            &self,
            request: CaptureRequest,
        ) -> BoxFuture<'_, Result<Observation, DesktopError>> {
            DesktopBackend::observe(&self.inner, request)
        }

        fn apply(
            &self,
            observation_id: u64,
            primitive: Primitive,
            cancellation_token: CancellationToken,
        ) -> BoxFuture<'_, Result<Receipt, DesktopError>> {
            DesktopBackend::apply(&self.inner, observation_id, primitive, cancellation_token)
        }

        fn apply_paced(
            &self,
            observation_id: u64,
            primitive: Primitive,
            pacing: ActionPacing,
            cancellation_token: CancellationToken,
        ) -> BoxFuture<'_, Result<Receipt, DesktopError>> {
            let entered = self.entered.clone();
            let dispatched = DesktopBackend::apply_paced(
                &self.inner,
                observation_id,
                primitive,
                pacing,
                cancellation_token.clone(),
            );
            Box::pin(async move {
                entered.notify_one();
                cancellation_token.cancelled().await;
                dispatched.await
            })
        }

        fn events(&self) -> BoxStream<'static, Result<InputEvent, DesktopError>> {
            DesktopBackend::events(&self.inner)
        }

        fn release_all_inputs(&self) -> BoxFuture<'_, Result<(), DesktopError>> {
            DesktopBackend::release_all_inputs(&self.inner)
        }

        fn capabilities(&self) -> Capabilities {
            DesktopBackend::capabilities(&self.inner)
        }
    }

    #[tokio::test]
    async fn high_priority_stop_preempts_an_in_flight_submit_on_another_connection() {
        let entered = Arc::new(Notify::new());
        let desktop: Arc<dyn DesktopBackend> = Arc::new(BlockingApply {
            inner: small_desktop(),
            entered: entered.clone(),
        });
        let (server, client, handle, _guard) = start_core(desktop).await;

        let status = match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status { session, .. } => session,
            other => panic!("unexpected status reply: {other:?}"),
        };
        let lease = match client
            .request(CoreIpcRequest::AcquireLease {
                holder: ClientIdentity::new("busy-writer", GrantOwner::Cli, None),
                domain: InputDomain::local_desktop(),
                ttl_ms: None,
            })
            .await
            .unwrap()
        {
            CoreIpcResponse::LeaseGranted(lease) => lease,
            other => panic!("unexpected lease reply: {other:?}"),
        };
        let envelope = Envelope {
            session_id: status.session_id,
            generation_id: status.generation_id,
            seq: 1,
            command_id: "slow-move".into(),
            observation_id: None,
            scene_revision: status.scene_revision,
        };
        let submit_client = client.clone();
        let submit = tokio::spawn(async move {
            submit_client
                .request(CoreIpcRequest::Submit {
                    lease,
                    envelope,
                    action: CoreAction::Move {
                        target: divekit_contract::Target::Point(divekit_contract::NormPoint { x: 0.5, y: 0.5 }),
                    },
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();

        // The request lane is occupied by the in-flight submit. Stop on a second
        // connection must still complete immediately on the control lane.
        let stop = tokio::time::timeout(Duration::from_secs(2), client.request(CoreIpcRequest::Stop))
            .await
            .expect("stop must not wait behind an in-flight submit")
            .unwrap();
        match stop {
            CoreIpcResponse::Stopped(report) => {
                assert!(report.cleanup_confirmed);
                assert_eq!(report.applied_prefix, 0);
                assert!(report.in_flight_unknown);
            }
            other => panic!("expected Stopped(StopReport), got {other:?}"),
        }

        let submit_reply = tokio::time::timeout(Duration::from_secs(2), submit)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            submit_reply,
            CoreIpcResponse::Error {
                code: IpcErrorCode::Blocked,
                ..
            }
        ));
        match client.request(CoreIpcRequest::Status).await.unwrap() {
            CoreIpcResponse::Status { session, .. } => {
                assert_eq!(session.state, SessionState::Terminated);
            }
            other => panic!("unexpected status reply: {other:?}"),
        }

        shutdown_core(&server, handle).await;
    }

    #[test]
    fn core_error_response_preserves_exact_contract_codes() {
        for (error, expected) in [
            (
                CoreControlError::LeaseRejected {
                    code: IpcErrorCode::LeaseInvalid,
                    message: "stale".into(),
                },
                IpcErrorCode::LeaseInvalid,
            ),
            (
                CoreControlError::LeaseRejected {
                    code: IpcErrorCode::LeaseExpired,
                    message: "expired".into(),
                },
                IpcErrorCode::LeaseExpired,
            ),
            (
                CoreControlError::LeaseRejected {
                    code: IpcErrorCode::HolderMismatch,
                    message: "holder".into(),
                },
                IpcErrorCode::HolderMismatch,
            ),
            (
                CoreControlError::LeaseRejected {
                    code: IpcErrorCode::DomainMismatch,
                    message: "domain".into(),
                },
                IpcErrorCode::DomainMismatch,
            ),
            (
                CoreControlError::LeaseRejected {
                    code: IpcErrorCode::InstanceMismatch,
                    message: "instance".into(),
                },
                IpcErrorCode::InstanceMismatch,
            ),
            (
                CoreControlError::InvalidRequest("bad".into()),
                IpcErrorCode::InvalidRequest,
            ),
            (
                CoreControlError::Blocked(SessionState::Paused),
                IpcErrorCode::Blocked,
            ),
            (
                CoreControlError::Unavailable,
                IpcErrorCode::ControlUnavailable,
            ),
        ] {
            assert!(matches!(
                core_error_response(error),
                CoreIpcResponse::Error { code, .. } if code == expected
            ));
        }
        assert!(matches!(
            core_error_response(CoreControlError::Busy(GrantOwner::Cli)),
            CoreIpcResponse::Busy {
                owner: GrantOwner::Cli
            }
        ));
    }

}
