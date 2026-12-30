//! WU-0.1 Milestone B real-process & IPC integration verification (`E1` + coexistence gate).
//!

use std::{
    env, fs,
    path::PathBuf,
    process::Command,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use divekit_contract::{
    CaptureRequest, ClientIdentity, CoexistencePolicy, CoreAction, CoreIpcRequest, CoreIpcResponse, Envelope,
    ExecutionEpoch, ExecutionMode, GrantOwner, InputDomain, IpcErrorCode, MouseButton, NormPoint, OperationMode,
    SessionResetReason, SessionState, Target,
};
use divekit_local_ipc::CoreLocalIpcClient;
use divekit_desktop::{
    control::{
        ClaimError, CoreControlConfig, CoreControlError, CoreControlHandle, DesktopClaim, PHYSICAL_KEY_ALT,
        PHYSICAL_KEY_T, coexistence::PHYSICAL_KEY_ESTOP,
    },
    e1::{CoreDaemonServer, spawn_core_ipc_server},
    desktop::{
        Capabilities, DesktopBackend, DesktopError, FakeDesktop, InputEvent, InputKind, InputSource,
        InterventionCapability, InterventionSource, MonitorInfo, Observation, Primitive, Receipt, Rect,
    },
};
use futures::{
    future::BoxFuture,
    stream::{self, BoxStream},
};
use image::RgbaImage;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn unique_pipe(tag: &str) -> PathBuf {
    let id = Uuid::new_v4();
    #[cfg(windows)]
    {
        PathBuf::from(format!(r"\\.\pipe\rustcua-wu01-{tag}-{id}"))
    }
    #[cfg(unix)]
    {
        // The server makes the socket's directory private, which macOS refuses
        // for the user's temporary directory itself. Socket paths are short.
        let _ = tag;
        env::temp_dir().join("rustcua-wu01").join(id.simple().to_string())
    }
}

fn test_envelope(session_id: &str, generation_id: u64, seq: u64, obs_id: Option<u64>) -> Envelope {
    Envelope {
        session_id: session_id.to_owned(),
        generation_id,
        seq,
        command_id: format!("cmd-{seq}"),
        observation_id: obs_id,
        scene_revision: 0,
    }
}

/// Controllable in-process desktop backend for real Named Pipe / UDS `E1` tests.
///
/// Tracks every applied primitive, every `release_all_inputs()` call, optional
/// blocking of `apply` (to simulate a hung syscall or long drag), and allows
/// injecting physical input events or simulating monitor disconnect/failure.
type SyncApplyGate = Arc<(Mutex<bool>, Condvar)>;

struct ProbeDesktop {
    seq: AtomicU64,
    applied: Mutex<Vec<Primitive>>,
    typed_chars: Mutex<String>,
    chunked_text_delay_ms: AtomicU64,
    trace: Mutex<Vec<&'static str>>,
    release_calls: AtomicUsize,
    fail_releases_remaining: AtomicUsize,
    block_next_observe: AtomicBool,
    block_observe_after_apply: AtomicBool,
    observe_started: Notify,
    release_observe: Notify,
    block_next_apply: AtomicBool,
    apply_started: Notify,
    release_apply: Notify,
    sync_block_apply: Mutex<Option<SyncApplyGate>>,
    contend_held_on_sync_apply: AtomicBool,
    inline_sync_apply: AtomicBool,
    sync_apply_saw_cancelled: AtomicBool,
    shared_held_lock: Arc<Mutex<()>>,
    sync_apply_entered: Notify,
    event_subscribers: Mutex<Vec<mpsc::UnboundedSender<Result<InputEvent, DesktopError>>>>,
}

impl ProbeDesktop {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(0),
            applied: Mutex::new(Vec::new()),
            typed_chars: Mutex::new(String::new()),
            chunked_text_delay_ms: AtomicU64::new(0),
            trace: Mutex::new(Vec::new()),
            release_calls: AtomicUsize::new(0),
            fail_releases_remaining: AtomicUsize::new(0),
            block_next_observe: AtomicBool::new(false),
            block_observe_after_apply: AtomicBool::new(false),
            observe_started: Notify::new(),
            release_observe: Notify::new(),
            block_next_apply: AtomicBool::new(false),
            apply_started: Notify::new(),
            release_apply: Notify::new(),
            sync_block_apply: Mutex::new(None),
            contend_held_on_sync_apply: AtomicBool::new(false),
            inline_sync_apply: AtomicBool::new(false),
            sync_apply_saw_cancelled: AtomicBool::new(false),
            shared_held_lock: Arc::new(Mutex::new(())),
            sync_apply_entered: Notify::new(),
            event_subscribers: Mutex::new(Vec::new()),
        })
    }

    fn typed_text(&self) -> String {
        self.typed_chars.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn record_trace(&self, label: &'static str) {
        self.trace.lock().unwrap_or_else(|e| e.into_inner()).push(label);
    }

    fn trace_log(&self) -> Vec<&'static str> {
        self.trace.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn send_physical(&self, kind: InputKind) {
        let event = InputEvent {
            source: InputSource::Physical,
            at: tokio::time::Instant::now(),
            server_time_ms: None,
            kind,
        };
        let mut subs = self.event_subscribers.lock().unwrap_or_else(|e| e.into_inner());
        subs.retain(|tx| tx.send(Ok(event.clone())).is_ok());
    }

    fn fail_monitor(&self, reason: &str) {
        let subs = std::mem::take(&mut *self.event_subscribers.lock().unwrap_or_else(|e| e.into_inner()));
        for tx in subs {
            let _ = tx.send(Err(DesktopError::Unavailable(reason.into())));
        }
    }

    fn applied_primitives(&self) -> Vec<Primitive> {
        self.applied.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn release_count(&self) -> usize {
        self.release_calls.load(Ordering::SeqCst)
    }
}

impl DesktopBackend for ProbeDesktop {
    fn observe(&self, _request: CaptureRequest) -> BoxFuture<'_, Result<Observation, DesktopError>> {
        Box::pin(async move {
            if self.block_next_observe.swap(false, Ordering::SeqCst) {
                self.observe_started.notify_waiters();
                self.release_observe.notified().await;
            }
            let id = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            let bounds = Rect {
                x: 0,
                y: 0,
                width: 64,
                height: 64,
            };
            let mut img = RgbaImage::new(64, 64);
            for p in img.pixels_mut() {
                *p = image::Rgba([24, 96, 180, 255]);
            }
            Ok(Observation {
                observation_id: id,
                captured_at: tokio::time::Instant::now(),
                bounds,
                frame: Arc::new(img),
                monitors: vec![MonitorInfo {
                    id: "primary".into(),
                    bounds,
                    scale_factor: 1.0,
                    primary: true,
                    work_area: Some(bounds),
                }],
                active_window: None,
                pointer: None,
            })
        })
    }

    fn observe_passive(&self, _request: CaptureRequest) -> BoxFuture<'_, Result<Observation, DesktopError>> {
        Box::pin(async move {
            let bounds = Rect {
                x: 0,
                y: 0,
                width: 64,
                height: 64,
            };
            let mut img = image::RgbaImage::new(64, 64);
            for p in img.pixels_mut() {
                *p = image::Rgba([36, 128, 96, 255]);
            }
            Ok(Observation {
                observation_id: 0,
                captured_at: tokio::time::Instant::now(),
                bounds,
                frame: Arc::new(img),
                monitors: vec![MonitorInfo {
                    id: "primary".into(),
                    bounds,
                    scale_factor: 1.0,
                    primary: true,
                    work_area: Some(bounds),
                }],
                active_window: None,
                pointer: None,
            })
        })
    }

    fn apply(
        &self,
        observation_id: u64,
        primitive: Primitive,
        cancellation_token: CancellationToken,
    ) -> BoxFuture<'_, Result<Receipt, DesktopError>> {
        Box::pin(async move {
            let started_at = tokio::time::Instant::now();
            // Simulate a synchronous OS-blocking call (e.g., hung Win32 SendInput) on a blocking thread.
            let sync_gate = self.sync_block_apply.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(gate) = sync_gate {
                if matches!(primitive, Primitive::Drag { .. }) {
                    self.record_trace("drag_press");
                } else {
                    self.record_trace("sync_apply_start");
                }
                let contend_held = self.contend_held_on_sync_apply.load(Ordering::SeqCst);
                let inline_sync = self.inline_sync_apply.load(Ordering::SeqCst);
                if inline_sync {
                    // Block synchronously IN PLACE on the polling thread (exactly like native Win32 SendInput
                    // holding DesktopCore::held inside Driver::apply_paced without spawn_blocking).
                    let held_guard =
                        contend_held.then(|| self.shared_held_lock.lock().unwrap_or_else(|e| e.into_inner()));
                    self.sync_apply_entered.notify_waiters();
                    let (lock, cvar) = &*gate;
                    let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
                    while !*released {
                        released = cvar.wait(released).unwrap_or_else(|e| e.into_inner());
                    }
                    drop(released);
                    drop(held_guard);
                    self.sync_apply_saw_cancelled
                        .store(cancellation_token.is_cancelled(), Ordering::SeqCst);
                } else {
                    let held_lock = self.shared_held_lock.clone();
                    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
                    let blocking = tokio::task::spawn_blocking(move || {
                        let held_guard = contend_held.then(|| held_lock.lock().unwrap_or_else(|e| e.into_inner()));
                        let _ = entered_tx.send(());
                        let (lock, cvar) = &*gate;
                        let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
                        while !*released {
                            released = cvar.wait(released).unwrap_or_else(|e| e.into_inner());
                        }
                        drop(released);
                        drop(held_guard);
                    });
                    let _ = entered_rx.await;
                    self.sync_apply_entered.notify_waiters();
                    let _ = blocking.await;
                    self.sync_apply_saw_cancelled
                        .store(cancellation_token.is_cancelled(), Ordering::SeqCst);
                }
                if cancellation_token.is_cancelled() {
                    self.record_trace("sync_apply_cancelled_after_unblock");
                    return Err(DesktopError::Cancelled);
                }
            }
            let char_delay_ms = self.chunked_text_delay_ms.load(Ordering::SeqCst);
            if char_delay_ms > 0
                && let Primitive::Text(ref text) = primitive
            {
                for ch in text.chars() {
                    if cancellation_token.is_cancelled() {
                        self.record_trace("text_cancelled_mid_flight");
                        return Err(DesktopError::Cancelled);
                    }
                    self.typed_chars.lock().unwrap_or_else(|e| e.into_inner()).push(ch);
                    tokio::select! {
                        biased;
                        _ = cancellation_token.cancelled() => {
                            self.record_trace("text_cancelled_mid_flight");
                            return Err(DesktopError::Cancelled);
                        }
                        _ = tokio::time::sleep(Duration::from_millis(char_delay_ms)) => {}
                    }
                }
            }
            if self.block_next_apply.swap(false, Ordering::SeqCst) {
                if matches!(primitive, Primitive::Drag { .. }) {
                    self.record_trace("drag_press");
                }
                self.apply_started.notify_waiters();
                tokio::select! {
                    biased;
                    _ = cancellation_token.cancelled() => {
                        self.record_trace("apply_cancelled_mid_flight");
                        return Err(DesktopError::Cancelled);
                    }
                    _ = self.release_apply.notified() => {}
                }
            }
            if cancellation_token.is_cancelled() {
                return Err(DesktopError::Cancelled);
            }
            self.applied.lock().unwrap_or_else(|e| e.into_inner()).push(primitive);
            self.record_trace("apply_completed");
            if self.block_observe_after_apply.swap(false, Ordering::SeqCst) {
                self.block_next_observe.store(true, Ordering::SeqCst);
            }
            Ok(Receipt {
                observation_id,
                started_at,
                completed_at: tokio::time::Instant::now(),
            })
        })
    }

    fn events(&self) -> BoxStream<'static, Result<InputEvent, DesktopError>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.event_subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(tx);
        Box::pin(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        }))
    }

    fn release_all_inputs(&self) -> BoxFuture<'_, Result<(), DesktopError>> {
        let held_lock = self.shared_held_lock.clone();
        Box::pin(async move {
            let _ = tokio::task::spawn_blocking(move || {
                let _guard = held_lock.lock().unwrap_or_else(|e| e.into_inner());
            })
            .await;
            self.release_calls.fetch_add(1, Ordering::SeqCst);
            let should_fail = loop {
                let current = self.fail_releases_remaining.load(Ordering::SeqCst);
                let Some(next) = current.checked_sub(1) else {
                    break false;
                };
                if self
                    .fail_releases_remaining
                    .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    break true;
                }
            };
            if should_fail {
                self.record_trace("release_failed");
                return Err(DesktopError::Backend("injected release failure".into()));
            }
            self.record_trace("release_ok");
            Ok(())
        })
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            capture: true,
            capture_exclusion: true,
            input_injection: true,
            physical_input_monitoring: true,
            keyboard_confirmation: true,
            intervention: Some(InterventionCapability {
                source: InterventionSource::Fake,
                relinquishment_bound: Duration::from_millis(50),
            }),
        }
    }
}

/// Child helper entrypoint invoked by `dual_process_cross_config_dir_domain_arbitration`.
///
/// Controlled strictly by env vars `RUSTCUA_CHILD_ROLE` (`holder` | `contender`),
/// `RUSTCUA_LOCK_DIR`, `RUSTCUA_CONFIG_DIR`, `RUSTCUA_DOMAIN`, `RUSTCUA_PIPE`, `RUSTCUA_READY_FILE`.
#[tokio::test]
async fn wu_0_1_child_process_entrypoint() {
    let Ok(role) = env::var("RUSTCUA_CHILD_ROLE") else {
        // Normal test run skips child entrypoint.
        return;
    };
    let domain_str = env::var("RUSTCUA_DOMAIN").expect("RUSTCUA_DOMAIN");
    let config_dir = PathBuf::from(env::var("RUSTCUA_CONFIG_DIR").expect("RUSTCUA_CONFIG_DIR"));
    let pipe = PathBuf::from(env::var("RUSTCUA_PIPE").expect("RUSTCUA_PIPE"));
    fs::create_dir_all(&config_dir).expect("create isolated child config dir");
    let domain = InputDomain::new(domain_str);

    match role.as_str() {
        "holder" => {
            let ready_file = PathBuf::from(env::var("RUSTCUA_READY_FILE").expect("RUSTCUA_READY_FILE"));
            let desktop = ProbeDesktop::new();
            // CoreControlHandle::start automatically acquires the shared InputDomain claim.
            let config = CoreControlConfig {
                domain: domain.clone(),
                ..CoreControlConfig::default()
            };
            let handle = CoreControlHandle::start(config, desktop)
                .await
                .expect("start core handle (must acquire domain lock)");
            let server = CoreDaemonServer::new(handle, None);
            let task = spawn_core_ipc_server(&pipe, server).expect("bind holder IPC server");
            fs::write(
                &ready_file,
                json!({
                    "pid": std::process::id(),
                    "config_dir": config_dir.display().to_string(),
                    "domain": domain.as_str(),
                })
                .to_string(),
            )
            .expect("write ready marker");
            let _ = tokio::time::timeout(Duration::from_secs(15), task).await;
        }
        "contender" => {
            let expect_busy = env::var("RUSTCUA_EXPECT_BUSY").as_deref() == Ok("1");
            let result = DesktopClaim::try_acquire_domain(&domain);
            if expect_busy {
                match result {
                    Err(ClaimError::Busy(lock_path)) => {
                        println!(
                            "{}",
                            json!({
                                "role": "contender",
                                "config_dir": config_dir.display().to_string(),
                                "domain": domain.as_str(),
                                "outcome": "busy",
                                "lock_file": lock_path.file_name().and_then(|s| s.to_str()).unwrap_or("runtime.lock"),
                            })
                        );
                    }
                    other => panic!("expected ClaimError::Busy while holder active, got: {other:?}"),
                }
            } else {
                let claim = result.expect("contender must acquire domain lock after holder exits");
                println!(
                    "{}",
                    json!({
                        "role": "contender",
                        "config_dir": config_dir.display().to_string(),
                        "domain": domain.as_str(),
                        "outcome": "acquired_after_handover",
                        "lock_file": claim.path().file_name().and_then(|s| s.to_str()).unwrap_or("runtime.lock"),
                    })
                );
            }
        }
        other => panic!("unknown RUSTCUA_CHILD_ROLE={other}"),
    }
}

#[tokio::test]
async fn dual_process_cross_config_dir_domain_arbitration() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let test_root = tempfile::tempdir().expect("temp root");
    let lock_root = test_root.path().join("shared-locks");
    let config_a = test_root.path().join("cfg-process-a");
    let config_b = test_root.path().join("cfg-process-b");
    let ready_file = test_root.path().join("holder.ready");
    let domain = format!("local:desktop:wu01-{}", Uuid::new_v4());
    let pipe = unique_pipe("dualproc");
    let exe = env::current_exe().expect("current test binary");

    let child = || {
        let mut cmd = Command::new(&exe);
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000);
        }
        cmd
    };

    // 1. Spawn Process A (holder) with CONFIG_A.
    let mut holder = child()
        .args(["--exact", "wu_0_1_child_process_entrypoint", "--nocapture"])
        .env("RUSTCUA_CHILD_ROLE", "holder")
        .env("RUSTCUA_LOCK_DIR", &lock_root)
        .env("RUSTCUA_CONFIG_DIR", &config_a)
        .env("RUSTCUA_DOMAIN", &domain)
        .env("RUSTCUA_PIPE", &pipe)
        .env("RUSTCUA_READY_FILE", &ready_file)
        .spawn()
        .expect("spawn holder process");

    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready_file.exists() {
        assert!(Instant::now() < deadline, "holder process did not become ready in time");
        if let Some(status) = holder.try_wait().expect("poll holder") {
            panic!("holder exited early with {status}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 2. Spawn Process B (contender) with DIFFERENT CONFIG_B racing the SAME input domain -> MUST be Busy!
    let contender_busy = child()
        .args(["--exact", "wu_0_1_child_process_entrypoint", "--nocapture"])
        .env("RUSTCUA_CHILD_ROLE", "contender")
        .env("RUSTCUA_LOCK_DIR", &lock_root)
        .env("RUSTCUA_CONFIG_DIR", &config_b)
        .env("RUSTCUA_DOMAIN", &domain)
        .env("RUSTCUA_PIPE", &pipe)
        .env("RUSTCUA_EXPECT_BUSY", "1")
        .output()
        .expect("run contender busy check");
    assert!(
        contender_busy.status.success(),
        "contender busy check failed: stdout={} stderr={}",
        String::from_utf8_lossy(&contender_busy.stdout),
        String::from_utf8_lossy(&contender_busy.stderr)
    );

    // 3. Connect across process boundary via CoreLocalIpcClient to Process A's Named Pipe.
    let client = CoreLocalIpcClient::new(&pipe);
    let status_resp = client.request(CoreIpcRequest::Status).await.expect("IPC status");
    match &status_resp {
        CoreIpcResponse::Status {
            session,
            coexistence,
            instance,
            capabilities,
            route,
        } => {
            assert_eq!(route, &None, "Form A status must omit resident route");
            assert_eq!(session.state, SessionState::Ready);
            assert_eq!(coexistence.operation_mode, OperationMode::Preferred);
            assert!(!coexistence.auto_yield);
            assert_eq!(instance.pid, holder.id());
            assert!(!capabilities.ego_v1);
        }
        other => panic!("unexpected cross-process Status response: {other:?}"),
    }

    // 4. Gracefully shut down Process A over IPC and verify Process B can now acquire the domain lock!
    let shutdown_resp = client.request(CoreIpcRequest::Shutdown).await.expect("IPC shutdown");
    assert_eq!(shutdown_resp, CoreIpcResponse::Accepted);
    let exit_status = holder.wait().expect("wait holder exit");
    assert!(exit_status.success(), "holder exit status: {exit_status}");

    let contender_acquired = child()
        .args(["--exact", "wu_0_1_child_process_entrypoint", "--nocapture"])
        .env("RUSTCUA_CHILD_ROLE", "contender")
        .env("RUSTCUA_LOCK_DIR", &lock_root)
        .env("RUSTCUA_CONFIG_DIR", &config_b)
        .env("RUSTCUA_DOMAIN", &domain)
        .env("RUSTCUA_PIPE", &pipe)
        .env("RUSTCUA_EXPECT_BUSY", "0")
        .output()
        .expect("run contender takeover check");
    assert!(
        contender_acquired.status.success(),
        "contender takeover check failed: stdout={} stderr={}",
        String::from_utf8_lossy(&contender_acquired.stdout),
        String::from_utf8_lossy(&contender_acquired.stderr)
    );

    if env::var("RUSTCUA_WRITE_EVIDENCE").as_deref() == Ok("1") {
        let evidence_dir = test_root.path();
        let report = json!({
            "package": "WU-0.1",
            "host_os": env::consts::OS,
            "host_arch": env::consts::ARCH,
            "scenario": "dual_process_cross_config_dir_domain_arbitration",
            "process_a_config_label": "cfg-process-a",
            "process_b_config_label": "cfg-process-b",
            "shared_domain_scheme": "local:desktop:wu01-<uuid>",
            "contender_while_holder_active": "busy",
            "cross_process_named_pipe_status": status_resp,
            "cross_process_shutdown": shutdown_resp,
            "contender_after_holder_exit": "acquired_after_handover"
        });
        fs::write(
            evidence_dir.join("dual_process_arbitration.json"),
            serde_json::to_string_pretty(&report).expect("serialize dual-process evidence"),
        )
        .expect("write dual_process_arbitration.json");
    }
}

#[tokio::test]
async fn e1_full_lifecycle_coexistence_high_prio_stop_and_evidence() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }

    let domain = InputDomain::local_desktop();
    let lock_dir = tempfile::tempdir().expect("isolated lock dir");
    let desktop = ProbeDesktop::new();
    let config = CoreControlConfig {
        domain: domain.clone(),
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(config, desktop.clone())
        .await
        .expect("start CoreControlHandle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("e1-full");
    let server_task = spawn_core_ipc_server(&pipe, server).expect("spawn_core_ipc_server");
    let client = CoreLocalIpcClient::new(&pipe);

    // 1. Default Status verifies operation_mode=preferred & auto_yield=false.
    let status = client.request(CoreIpcRequest::Status).await.expect("status");
    let (session_id, initial_gen, initial_epoch, service_instance_id) = match &status {
        CoreIpcResponse::Status {
            session,
            coexistence,
            instance,
            capabilities,
            route,
        } => {
            assert_eq!(route, &None, "Form A status must omit resident route");
            assert_eq!(session.state, SessionState::Ready);
            assert_eq!(coexistence.operation_mode, OperationMode::Preferred);
            assert!(!coexistence.auto_yield);
            assert_eq!(coexistence.effective_deadband_px(), 0);
            assert!(!capabilities.ego_v1);
            (
                session.session_id.clone(),
                session.generation_id,
                session.execution_epoch,
                instance.nonce,
            )
        }
        other => panic!("expected Status, got {other:?}"),
    };

    // 2. Observe over IPC returns a valid decodable JPEG.
    let obs_resp = client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("observe");
    let obs_id = match &obs_resp {
        CoreIpcResponse::Observation {
            observation_id,
            image,
            bounds,
            ..
        } => {
            let decoded = image::load_from_memory(image).expect("valid JPEG");
            assert_eq!(decoded.width(), bounds.width);
            assert_eq!(decoded.height(), bounds.height);
            *observation_id
        }
        other => panic!("expected Observation, got {other:?}"),
    };

    // 3. Acquire lease for Client A (GrantOwner::Cli, individual client_id="kiki-a").
    let holder_a = ClientIdentity::new("kiki-a", GrantOwner::Cli, Some(1001));
    let holder_b = ClientIdentity::new("kiki-b", GrantOwner::Cli, Some(1002));
    let lease_a = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_a.clone(),
            domain: domain.clone(),
            ttl_ms: None,
        })
        .await
        .expect("acquire lease A")
    {
        CoreIpcResponse::LeaseGranted(token) => {
            assert_eq!(token.service_instance_id, service_instance_id);
            assert_eq!(token.epoch, initial_epoch);
            token
        }
        other => panic!("expected LeaseGranted, got {other:?}"),
    };

    // 4. Same GrantOwner::Cli class with different client_id ("kiki-b") CANNOT acquire, release, or spoof submit!
    let busy_b = client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_b.clone(),
            domain: domain.clone(),
            ttl_ms: None,
        })
        .await
        .expect("acquire B while A holds");
    assert_eq!(busy_b, CoreIpcResponse::Busy { owner: GrantOwner::Cli });

    let release_spoof = client
        .request(CoreIpcRequest::ReleaseLease {
            lease_id: lease_a.lease_id,
            holder: holder_b.clone(),
        })
        .await
        .expect("release spoof");
    assert!(matches!(
        release_spoof,
        CoreIpcResponse::Error {
            code: IpcErrorCode::HolderMismatch,
            ..
        }
    ));

    let mut forged_lease = lease_a.clone();
    forged_lease.holder = holder_b.clone();
    let spoof_submit = client
        .request(CoreIpcRequest::Submit {
            lease: forged_lease,
            envelope: test_envelope(&session_id, initial_gen, 1, Some(obs_id)),
            action: CoreAction::Text("spoofed".into()),
        })
        .await
        .expect("spoof submit");
    assert!(matches!(
        spoof_submit,
        CoreIpcResponse::Error {
            code: IpcErrorCode::HolderMismatch,
            ..
        }
    ));
    assert!(desktop.applied_primitives().is_empty());

    // 5. Coexistence gate (auto_yield=false): continuous physical motion (1px, 48px, 160px, back-and-forth),
    //    scroll, click, ordinary keys, single Escape, AND monitor disconnect MUST NOT interrupt!
    for (dx, dy) in [(1.0, 0.0), (48.0, 0.0), (160.0, -90.0), (-160.0, 90.0)] {
        desktop.send_physical(InputKind::Motion { dx, dy });
    }
    desktop.send_physical(InputKind::Scroll { delta: -120 });
    desktop.send_physical(InputKind::Button {
        button: MouseButton::Left,
        pressed: true,
        on_overlay: false,
    });
    desktop.send_physical(InputKind::Key {
        key: "a".into(),
        pressed: true,
    });
    desktop.send_physical(InputKind::Key {
        key: "Escape".into(),
        pressed: true,
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Submit real action after human activity -> MUST SUCCEED!
    let submit_ok = client
        .request(CoreIpcRequest::Submit {
            lease: lease_a.clone(),
            envelope: test_envelope(&session_id, initial_gen, 2, Some(obs_id)),
            action: CoreAction::Click {
                target: Target::Point(NormPoint { x: 0.5, y: 0.5 }),
                button: MouseButton::Left,
                count: 1,
            },
        })
        .await
        .expect("submit after human activity");
    assert!(matches!(submit_ok, CoreIpcResponse::Submitted { .. }));
    assert_eq!(desktop.applied_primitives().len(), 1);

    // 6. Release lease -> reusing the released lease token MUST be rejected with LeaseInvalid!
    let rel_ok = client
        .request(CoreIpcRequest::ReleaseLease {
            lease_id: lease_a.lease_id,
            holder: holder_a.clone(),
        })
        .await
        .expect("release A");
    assert_eq!(rel_ok, CoreIpcResponse::LeaseReleased);

    let stale_after_release = client
        .request(CoreIpcRequest::Submit {
            lease: lease_a.clone(),
            envelope: test_envelope(&session_id, initial_gen, 3, Some(obs_id)),
            action: CoreAction::Text("after-release".into()),
        })
        .await
        .expect("submit with released lease");
    assert!(matches!(
        stale_after_release,
        CoreIpcResponse::Error {
            code: IpcErrorCode::LeaseInvalid,
            ..
        }
    ));

    // 7. Short-TTL lease expires -> MUST be rejected with LeaseExpired!
    let short_lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_a.clone(),
            domain: domain.clone(),
            ttl_ms: Some(35),
        })
        .await
        .expect("acquire short lease")
    {
        CoreIpcResponse::LeaseGranted(tok) => tok,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };
    tokio::time::sleep(Duration::from_millis(75)).await;
    let expired_submit = client
        .request(CoreIpcRequest::Submit {
            lease: short_lease,
            envelope: test_envelope(&session_id, initial_gen, 4, Some(obs_id)),
            action: CoreAction::Text("expired".into()),
        })
        .await
        .expect("submit expired lease");
    assert!(matches!(
        expired_submit,
        CoreIpcResponse::Error {
            code: IpcErrorCode::LeaseExpired,
            ..
        }
    ));

    // 8. High-priority Stop preempts blocked apply + full 32-slot business queue immediately!
    let active_lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_a.clone(),
            domain: domain.clone(),
            ttl_ms: None,
        })
        .await
        .expect("acquire active lease")
    {
        CoreIpcResponse::LeaseGranted(tok) => tok,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };

    desktop.block_next_apply.store(true, Ordering::SeqCst);
    let blocked_client = client.clone();
    let blocked_lease = active_lease.clone();
    let blocked_sid = session_id.clone();
    let blocked_fut = tokio::spawn(async move {
        blocked_client
            .request(CoreIpcRequest::Submit {
                lease: blocked_lease,
                envelope: test_envelope(&blocked_sid, initial_gen, 5, Some(obs_id)),
                action: CoreAction::Drag {
                    from: Target::Point(NormPoint { x: 0.2, y: 0.2 }),
                    to: Target::Point(NormPoint { x: 0.8, y: 0.8 }),
                },
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), desktop.apply_started.notified())
        .await
        .expect("blocked apply started");

    // Flood 32 queued normal business requests behind the blocked apply.
    let mut queued_handles = Vec::with_capacity(32);
    for idx in 0..32u64 {
        let qc = client.clone();
        let ql = active_lease.clone();
        let qsid = session_id.clone();
        queued_handles.push(tokio::spawn(async move {
            qc.request(CoreIpcRequest::Submit {
                lease: ql,
                envelope: test_envelope(&qsid, initial_gen, 10 + idx, Some(obs_id)),
                action: CoreAction::Text(format!("queued-{idx}")),
            })
            .await
        }));
    }
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Out-of-band Stop arrives on a fresh connection -> MUST finish immediately (< 500ms)!
    let stop_started = Instant::now();
    let stop_resp = client.request(CoreIpcRequest::Stop).await.expect("out-of-band Stop");
    let stop_latency_ms = stop_started.elapsed().as_millis() as u64;
    match &stop_resp {
        CoreIpcResponse::Stopped(report) => {
            assert!(report.latched_epoch > initial_epoch);
            assert!(report.cleanup_confirmed);
            assert_eq!(report.applied_prefix, 0);
            assert!(report.in_flight_unknown);
        }
        other => panic!("expected Stopped(StopReport), got {other:?}"),
    }
    assert!(
        stop_latency_ms < 500,
        "Stop latency {stop_latency_ms}ms exceeded high-priority budget"
    );
    let stop_release_calls = desktop.release_count();
    assert!(stop_release_calls >= 1, "Stop must call release_all_inputs()");

    let _ = tokio::time::timeout(Duration::from_secs(2), blocked_fut).await;
    for qh in queued_handles {
        let _ = tokio::time::timeout(Duration::from_secs(2), qh).await;
    }

    // Verify epoch bumped, observation cleared (W01-07), and Terminated blocks writes until Resume.
    let after_stop = client.request(CoreIpcRequest::Status).await.expect("status after stop");
    let (post_stop_gen, post_stop_epoch) = match &after_stop {
        CoreIpcResponse::Status { session, .. } => {
            assert_eq!(session.state, SessionState::Terminated);
            assert!(session.execution_epoch > initial_epoch);
            assert_eq!(session.grant_owner, None);
            assert_eq!(session.observation_id, None, "Stop must clear last observation_id");
            (session.generation_id, session.execution_epoch)
        }
        other => panic!("expected Status, got {other:?}"),
    };

    // Resume + verify old pre-Stop lease is STILL rejected, new lease works even after monitor failure!
    let resume_resp = client.request(CoreIpcRequest::Resume).await.expect("resume");
    assert_eq!(resume_resp, CoreIpcResponse::Accepted);

    let stale_after_stop = client
        .request(CoreIpcRequest::Submit {
            lease: active_lease.clone(),
            envelope: test_envelope(&session_id, post_stop_gen, 50, Some(obs_id)),
            action: CoreAction::Text("stale-epoch".into()),
        })
        .await
        .expect("submit stale pre-stop lease");
    assert!(matches!(
        stale_after_stop,
        CoreIpcResponse::Error {
            code: IpcErrorCode::LeaseInvalid,
            ..
        }
    ));

    // Simulate physical input monitor failure while auto_yield=false -> MUST NOT pause or block!
    desktop.fail_monitor("simulated hook disconnect");
    tokio::time::sleep(Duration::from_millis(30)).await;
    let recovered_lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_b.clone(),
            domain: domain.clone(),
            ttl_ms: None,
        })
        .await
        .expect("acquire lease B after monitor failure")
    {
        CoreIpcResponse::LeaseGranted(tok) => {
            assert_eq!(tok.epoch, post_stop_epoch);
            tok
        }
        other => panic!("expected LeaseGranted after monitor failure (auto_yield=false), got {other:?}"),
    };

    // W01-07: Pre-stop obs_id MUST be rejected after Resume until a fresh Observe is taken.
    let stale_obs_rejected = client
        .request(CoreIpcRequest::Submit {
            lease: recovered_lease.clone(),
            envelope: test_envelope(&session_id, post_stop_gen, 51, Some(obs_id)),
            action: CoreAction::Text("stale-obs".into()),
        })
        .await
        .expect("submit with stale pre-stop obs_id");
    assert!(matches!(
        stale_obs_rejected,
        CoreIpcResponse::Error {
            code: IpcErrorCode::InvalidRequest,
            ..
        }
    ));

    let fresh_obs_id = match client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("fresh observe after resume")
    {
        CoreIpcResponse::Observation { observation_id, .. } => observation_id,
        other => panic!("expected fresh Observation, got {other:?}"),
    };
    let submit_after_recovery = client
        .request(CoreIpcRequest::Submit {
            lease: recovered_lease,
            envelope: test_envelope(&session_id, post_stop_gen, 52, Some(fresh_obs_id)),
            action: CoreAction::Text("recovered-ok".into()),
        })
        .await
        .expect("submit after recovery");
    assert!(matches!(submit_after_recovery, CoreIpcResponse::Submitted { .. }));

    // 9. Incompatible protocol version rejection.
    let mismatch = client
        .request_with_version(99, CoreIpcRequest::Status)
        .await
        .expect("protocol mismatch reply");
    assert!(matches!(
        mismatch,
        CoreIpcResponse::Error {
            code: IpcErrorCode::ProtocolMismatch,
            ..
        }
    ));

    // 10. Clean shutdown.
    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;

    // Persist sanitized evidence when requested by verification runner.
    if env::var("RUSTCUA_WRITE_EVIDENCE").as_deref() == Ok("1") {
        let evidence_dir = lock_dir.path();
        let report: Value = json!({
            "package": "WU-0.1",
            "host_os": env::consts::OS,
            "host_arch": env::consts::ARCH,
            "default_coexistence": {
                "operation_mode": "preferred",
                "auto_yield": false,
                "effective_deadband_px": 0
            },
            "samples": {
                "observe_jpeg_ok": { "observation_id": obs_id, "decoded_dimensions": [64, 64] },
                "same_class_client_b_busy": busy_b,
                "same_class_client_b_release_spoof": release_spoof,
                "same_class_client_b_submit_spoof": spoof_submit,
                "submit_after_human_motion_scroll_click_key": submit_ok,
                "submit_after_ordinary_release_rejected": stale_after_release,
                "submit_after_ttl_expiry_rejected": expired_submit,
                "high_priority_stop_over_32_queued_and_blocked_apply": {
                    "response": stop_resp,
                    "latency_ms": stop_latency_ms,
                    "initial_epoch": initial_epoch,
                    "post_stop_epoch": post_stop_epoch,
                    "release_all_inputs_calls_at_stop": stop_release_calls
                },
                "stale_pre_stop_lease_after_resume_rejected": stale_after_stop,
                "stale_pre_stop_obs_after_resume_rejected": stale_obs_rejected,
                "recovery_after_monitor_disconnect_auto_yield_off": submit_after_recovery,
                "incompatible_protocol_v99_rejected": mismatch
            }
        });
        fs::write(
            evidence_dir.join("e1_samples.json"),
            serde_json::to_string_pretty(&report).expect("serialize evidence"),
        )
        .expect("write e1_samples.json");
    }
}

#[tokio::test]
async fn only_the_estop_chord_stops_the_live_core_owner_while_auto_yield_off() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("isolated lock dir");
    let desktop = ProbeDesktop::new();
    let config = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(config, desktop.clone())
        .await
        .expect("start core handle");

    let holder = ClientIdentity::new("kiki-estop", GrantOwner::Cli, Some(2001));
    let _lease = handle
        .acquire_lease(holder, InputDomain::local_desktop(), None)
        .await
        .expect("acquire")
        .expect("granted");
    let before = handle.status().await.expect("status before");
    assert_eq!(before.execution_epoch, ExecutionEpoch(1));

    let key = |key: &str, pressed: bool| {
        desktop.send_physical(InputKind::Key {
            key: key.into(),
            pressed,
        });
    };

    // Ordinary motion & keys do NOT stop, nor does Alt+T, which was the
    // emergency stop once.
    desktop.send_physical(InputKind::Motion { dx: 200.0, dy: 150.0 });
    key("x", true);
    key(PHYSICAL_KEY_ALT, true);
    key(PHYSICAL_KEY_T, true);
    key(PHYSICAL_KEY_ALT, false);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let still_ready = handle.status().await.expect("status after motion");
    assert_eq!(still_ready.state, SessionState::Ready);
    assert_eq!(still_ready.execution_epoch, ExecutionEpoch(1));

    // The default chord, key by key, stops immediately and bumps epoch.
    let chord: Vec<&str> = PHYSICAL_KEY_ESTOP.split('+').collect();
    assert_eq!(chord, ["Ctrl", "Alt", "Shift", "Backspace"]);
    for name in &chord {
        key(name, true);
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let st = handle.status().await.expect("status after the chord");
        if st.state == SessionState::Terminated {
            assert_eq!(st.execution_epoch, ExecutionEpoch(2));
            assert_eq!(st.grant_owner, None);
            assert!(desktop.release_count() >= 1);
            break;
        }
        assert!(Instant::now() < deadline, "the emergency stop did not terminate the session");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // A platform that reports the whole chord as one key stops as well.
    for name in chord.iter().rev() {
        key(name, false);
    }
    handle.resume().await.expect("resume after the chord");
    key(PHYSICAL_KEY_ESTOP, true);
    let deadline_chord = Instant::now() + Duration::from_secs(2);
    loop {
        let st = handle.status().await.expect("status after the composite chord");
        if st.state == SessionState::Terminated {
            assert_eq!(st.execution_epoch, ExecutionEpoch(3));
            break;
        }
        assert!(
            Instant::now() < deadline_chord,
            "the composite chord did not terminate the session"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Opt-in auto_yield=true pauses on physical motion (> deadband).
    handle.resume().await.expect("resume");
    let policy = handle
        .set_coexistence_policy(CoexistencePolicy {
            operation_mode: OperationMode::Preferred,
            auto_yield: true,
            deadband_px: 6,
        })
        .await
        .expect("enable auto_yield");
    assert!(policy.auto_yield);
    let _lease2 = handle
        .acquire_lease(
            ClientIdentity::new("kiki-opt-in", GrantOwner::Cli, Some(2002)),
            InputDomain::local_desktop(),
            None,
        )
        .await
        .expect("acquire2")
        .expect("granted2");
    desktop.send_physical(InputKind::Motion { dx: 50.0, dy: 0.0 });
    let deadline2 = Instant::now() + Duration::from_secs(2);
    loop {
        let st = handle.status().await.expect("status after opt-in motion");
        if st.state == SessionState::Paused {
            assert_eq!(st.execution_epoch, ExecutionEpoch(4));
            break;
        }
        assert!(Instant::now() < deadline2, "opt-in auto_yield did not pause on motion");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    handle.shutdown().await.expect("shutdown");
}

// ---------------------------------------------------------------------------
// R1 Must-Red Regressions (W01-01, W01-02, W01-03, W01-06, W01-07, W01-08)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn w01_01_core_start_enforces_domain_claim_without_bypass() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let domain = InputDomain::new("local:desktop:w01-01-claim");
    let cfg_a = CoreControlConfig {
        domain: domain.clone(),
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle_a = CoreControlHandle::start(cfg_a.clone(), ProbeDesktop::new())
        .await
        .expect("first writable CoreControlHandle must acquire domain lock");

    // Second writable owner on same domain MUST be rejected with ClaimError::Busy.
    let second = CoreControlHandle::start(cfg_a.clone(), ProbeDesktop::new()).await;
    assert!(
        matches!(second, Err(CoreControlError::Claim(ClaimError::Busy(_)))),
        "second writable CoreControlHandle must fail with ClaimError::Busy, got {second:?}"
    );

    // DryRun owner starts without claiming, then switching to Standard MUST fail Busy while A is active.
    let dry_cfg = CoreControlConfig {
        execution_mode: ExecutionMode::DryRun,
        ..cfg_a.clone()
    };
    let handle_dry = CoreControlHandle::start(dry_cfg, ProbeDesktop::new())
        .await
        .expect("DryRun CoreControlHandle starts without claiming");
    let escalate = handle_dry.set_execution_mode(ExecutionMode::Standard).await;
    assert!(
        matches!(escalate, Err(CoreControlError::Claim(ClaimError::Busy(_)))),
        "DryRun->Standard must contend on the same domain lock, got {escalate:?}"
    );

    // Shutting down A releases the domain lock so DryRun->Standard succeeds cleanly.
    handle_a.shutdown().await.expect("shutdown A");
    handle_dry
        .set_execution_mode(ExecutionMode::Standard)
        .await
        .expect("DryRun->Standard succeeds after A releases lock");
    handle_dry.shutdown().await.expect("shutdown dry");
}

#[tokio::test]
async fn w01_02_release_and_ttl_during_blocking_capture_prevent_apply() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let status = handle.status().await.expect("status");
    let holder = ClientIdentity::new("kiki-w01-02", GrantOwner::Cli, Some(3001));

    // Case 1: ReleaseLease while initial auto-capture is blocked -> apply MUST be 0!
    let lease1 = handle
        .acquire_lease(holder.clone(), InputDomain::local_desktop(), None)
        .await
        .expect("acquire1")
        .expect("granted1");
    desktop.block_next_observe.store(true, Ordering::SeqCst);
    let h1 = handle.clone();
    let l1 = lease1.clone();
    let sid = status.session_id.clone();
    let gen1 = status.generation_id;
    let submit1 = tokio::spawn(async move {
        h1.submit_with_lease(
            l1,
            test_envelope(&sid, gen1, 1, None),
            CoreAction::Text("must-not-land-release".into()),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), desktop.observe_started.notified())
        .await
        .expect("auto-capture started");
    assert!(
        handle
            .release_lease(lease1.lease_id, holder.clone())
            .await
            .expect("release1"),
        "release1 must succeed"
    );
    desktop.release_observe.notify_waiters();
    let res1 = tokio::time::timeout(Duration::from_secs(2), submit1)
        .await
        .expect("submit1 completed")
        .expect("join1");
    assert!(
        matches!(
            res1,
            Err(CoreControlError::LeaseRejected {
                code: IpcErrorCode::LeaseInvalid,
                ..
            })
        ),
        "expected LeaseInvalid on release during capture, got {res1:?}"
    );
    assert!(
        desktop.applied_primitives().is_empty(),
        "apply count MUST be 0 when lease released during initial capture"
    );

    // Case 2: TTL expiry while initial auto-capture is blocked -> apply MUST be 0!
    let lease2 = handle
        .acquire_lease(
            holder.clone(),
            InputDomain::local_desktop(),
            Some(Duration::from_millis(60)),
        )
        .await
        .expect("acquire2")
        .expect("granted2");
    desktop.block_next_observe.store(true, Ordering::SeqCst);
    let h2 = handle.clone();
    let l2 = lease2.clone();
    let sid2 = status.session_id.clone();
    let submit2 = tokio::spawn(async move {
        h2.submit_with_lease(
            l2,
            test_envelope(&sid2, gen1, 2, None),
            CoreAction::Text("must-not-land-ttl".into()),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), desktop.observe_started.notified())
        .await
        .expect("auto-capture 2 started");
    tokio::time::sleep(Duration::from_millis(110)).await;
    desktop.release_observe.notify_waiters();
    let res2 = tokio::time::timeout(Duration::from_secs(2), submit2)
        .await
        .expect("submit2 completed")
        .expect("join2");
    assert!(
        matches!(
            res2,
            Err(CoreControlError::LeaseRejected {
                code: IpcErrorCode::LeaseExpired,
                ..
            })
        ),
        "expected LeaseExpired on TTL expiry during capture, got {res2:?}"
    );
    assert!(
        desktop.applied_primitives().is_empty(),
        "apply count MUST be 0 when lease expires during initial capture"
    );

    // Case 3: Mid-flight drag release preserves prefix, cleans held inputs, and new lease succeeds.
    let lease3 = handle
        .acquire_lease(holder.clone(), InputDomain::local_desktop(), None)
        .await
        .expect("acquire3")
        .expect("granted3");
    let obs = handle.observe(CaptureRequest::default()).await.expect("observe");
    desktop.block_next_apply.store(true, Ordering::SeqCst);
    let h3 = handle.clone();
    let l3 = lease3.clone();
    let sid3 = status.session_id.clone();
    let drag_fut = tokio::spawn(async move {
        h3.submit_with_lease(
            l3,
            test_envelope(&sid3, gen1, 3, Some(obs.observation_id)),
            CoreAction::Drag {
                from: Target::Point(NormPoint { x: 0.1, y: 0.1 }),
                to: Target::Point(NormPoint { x: 0.9, y: 0.9 }),
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), desktop.apply_started.notified())
        .await
        .expect("drag started");
    let before_release_calls = desktop.release_count();
    assert!(
        handle
            .release_lease(lease3.lease_id, holder.clone())
            .await
            .expect("release3"),
        "mid-drag release must succeed"
    );
    let drag_res = tokio::time::timeout(Duration::from_secs(2), drag_fut)
        .await
        .expect("drag finished")
        .expect("join drag");
    assert!(matches!(
        drag_res,
        Err(CoreControlError::LeaseRejected {
            code: IpcErrorCode::LeaseInvalid,
            ..
        })
    ));
    assert!(desktop.release_count() > before_release_calls);
    assert!(desktop.trace_log().contains(&"drag_press"));
    assert!(desktop.applied_primitives().is_empty());

    // A fresh lease works immediately after mid-flight release.
    let lease4 = handle
        .acquire_lease(
            ClientIdentity::new("kiki-w01-02-next", GrantOwner::Cli, Some(3002)),
            InputDomain::local_desktop(),
            None,
        )
        .await
        .expect("acquire4")
        .expect("granted4");
    let ok = handle
        .submit_with_lease(
            lease4,
            test_envelope(&status.session_id, gen1, 4, Some(obs.observation_id)),
            CoreAction::Text("after-release-ok".into()),
        )
        .await
        .expect("submit4 ok");
    assert!(matches!(ok, divekit_desktop::control::CoreResultMsg::Executed { .. }));
    assert_eq!(desktop.applied_primitives().len(), 1);
    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn w01_03_background_strict_dry_run_and_step_confirm_gates() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle.clone(), None);
    let pipe = unique_pipe("w01-03");
    let task = spawn_core_ipc_server(&pipe, server).expect("bind pipe");
    let client = CoreLocalIpcClient::new(&pipe);

    let status = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("unexpected status: {other:?}"),
    };
    let obs_id = match client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("observe")
    {
        CoreIpcResponse::Observation { observation_id, .. } => observation_id,
        other => panic!("unexpected observe: {other:?}"),
    };
    let lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: ClientIdentity::new("kiki-w01-03", GrantOwner::Cli, Some(3100)),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("lease")
    {
        CoreIpcResponse::LeaseGranted(tok) => tok,
        other => panic!("unexpected lease: {other:?}"),
    };

    // 1. BackgroundStrict on shared-input-only backend MUST fail closed with BackgroundStrictDenied (apply == 0).
    assert_eq!(
        client
            .request(CoreIpcRequest::UpdateCoexistence(CoexistencePolicy {
                operation_mode: OperationMode::BackgroundStrict,
                auto_yield: false,
                deadband_px: 6,
            }))
            .await
            .expect("set background_strict"),
        CoreIpcResponse::Accepted
    );
    let strict_resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&status.session_id, status.generation_id, 1, Some(obs_id)),
            action: CoreAction::Text("blocked-in-strict".into()),
        })
        .await
        .expect("strict submit");
    assert!(
        matches!(
            strict_resp,
            CoreIpcResponse::Error {
                code: IpcErrorCode::BackgroundStrictDenied,
                ..
            }
        ),
        "expected BackgroundStrictDenied, got {strict_resp:?}"
    );
    assert!(desktop.applied_primitives().is_empty());

    // Restore Preferred mode for DryRun & StepConfirm checks.
    assert_eq!(
        client
            .request(CoreIpcRequest::UpdateCoexistence(CoexistencePolicy::default()))
            .await
            .expect("restore preferred"),
        CoreIpcResponse::Accepted
    );

    // 2. DryRun MUST return Planned with apply == 0.
    handle
        .set_execution_mode(ExecutionMode::DryRun)
        .await
        .expect("set DryRun");
    let dry_resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&status.session_id, status.generation_id, 2, Some(obs_id)),
            action: CoreAction::Text("dry-run-only".into()),
        })
        .await
        .expect("dry submit");
    assert!(
        matches!(dry_resp, CoreIpcResponse::Planned { .. }),
        "expected Planned in DryRun, got {dry_resp:?}"
    );
    assert!(desktop.applied_primitives().is_empty());

    // 3. StepConfirm without trusted confirmation MUST refuse with Blocked (apply == 0).
    handle
        .set_execution_mode(ExecutionMode::StepConfirm)
        .await
        .expect("set StepConfirm");
    let confirm_resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&status.session_id, status.generation_id, 3, Some(obs_id)),
            action: CoreAction::Text("needs-confirm".into()),
        })
        .await
        .expect("step_confirm submit");
    assert!(
        matches!(
            confirm_resp,
            CoreIpcResponse::Error {
                code: IpcErrorCode::Blocked,
                ..
            }
        ),
        "expected Blocked in StepConfirm, got {confirm_resp:?}"
    );
    assert!(desktop.applied_primitives().is_empty());

    // 4. Positive control: Preferred + Standard MUST succeed (apply == 1).
    handle
        .set_execution_mode(ExecutionMode::Standard)
        .await
        .expect("set Standard");
    let ok_resp = client
        .request(CoreIpcRequest::Submit {
            lease,
            envelope: test_envelope(&status.session_id, status.generation_id, 4, Some(obs_id)),
            action: CoreAction::Text("allowed-standard".into()),
        })
        .await
        .expect("standard submit");
    assert!(matches!(ok_resp, CoreIpcResponse::Submitted { .. }));
    assert_eq!(desktop.applied_primitives().len(), 1);

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn w01_06_sync_blocked_apply_stop_latch_and_cleanup_retry_gate() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let status = handle.status().await.expect("status");
    let obs = handle.observe(CaptureRequest::default()).await.expect("observe");
    let holder = ClientIdentity::new("kiki-w01-06", GrantOwner::Cli, Some(3200));
    let lease = handle
        .acquire_lease(holder.clone(), InputDomain::local_desktop(), None)
        .await
        .expect("lease")
        .expect("granted");

    // 1. Block apply synchronously on an OS Condvar (simulating a hung SendInput syscall)
    //    AND inject 2 consecutive release_all_inputs() failures (1st during Stop, 2nd on 1st Resume).
    let sync_gate = Arc::new((Mutex::new(false), Condvar::new()));
    *desktop.sync_block_apply.lock().unwrap_or_else(|e| e.into_inner()) = Some(sync_gate.clone());
    desktop.fail_releases_remaining.store(2, Ordering::SeqCst);

    let h_submit = handle.clone();
    let l_submit = lease.clone();
    let sid = status.session_id.clone();
    let gen1 = status.generation_id;
    let blocked_submit = tokio::spawn(async move {
        h_submit
            .submit_with_lease(
                l_submit,
                test_envelope(&sid, gen1, 1, Some(obs.observation_id)),
                CoreAction::Drag {
                    from: Target::Point(NormPoint { x: 0.2, y: 0.2 }),
                    to: Target::Point(NormPoint { x: 0.8, y: 0.8 }),
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), desktop.sync_apply_entered.notified())
        .await
        .expect("synchronous blocking drag entered");

    // 2. While the synchronous OS call is STILL BLOCKED, send Stop -> MUST latch immediately
    //    BEFORE unblocking the OS thread, report applied_prefix >= 1 and cleanup_confirmed == false!
    let report = tokio::time::timeout(Duration::from_secs(1), handle.stop_with_report())
        .await
        .expect("Stop must NOT starve behind a synchronously blocked apply")
        .expect("stop_with_report returns structured StopReport");
    assert_eq!(report.latched_epoch, ExecutionEpoch(2));
    assert_eq!(report.applied_prefix, 0, "blocked drag has not completed a step yet");
    assert!(report.in_flight_unknown, "must flag in-flight write as unknown");
    assert!(!report.cleanup_confirmed, "first injected release failure must surface");
    assert!(report.cleanup_error.is_some());

    // Interrupted caller MUST get structured Blocked(Terminated), NEVER ControlUnavailable!
    let submit_res = tokio::time::timeout(Duration::from_secs(1), blocked_submit)
        .await
        .expect("interrupted caller replied immediately")
        .expect("join submit");
    assert!(
        matches!(submit_res, Err(CoreControlError::Blocked(SessionState::Terminated))),
        "interrupted caller must receive Blocked(Terminated), got {submit_res:?}"
    );

    // New writes are IMMEDIATELY rejected while synchronous call is still blocked.
    let status_after = handle.status().await.expect("status after latch");
    assert_eq!(status_after.state, SessionState::Terminated);
    assert_eq!(status_after.execution_epoch, ExecutionEpoch(2));

    // Unblock the hung OS thread now.
    {
        let (lock, cvar) = &*sync_gate;
        let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
        *released = true;
        cvar.notify_all();
    }

    // 3. First Resume attempt retries release_all_inputs() -> still fails (2nd injected failure),
    //    so Resume MUST refuse and keep Terminated!
    let resume_fail = handle.resume().await;
    assert!(
        matches!(resume_fail, Err(CoreControlError::CleanupPending(_))),
        "Resume must be blocked while input cleanup fails, got {resume_fail:?}"
    );
    assert_eq!(handle.status().await.expect("status").state, SessionState::Terminated);

    // 4. Second Resume retries release_all_inputs() -> succeeds (3rd call) and resumes IN PLACE
    //    (zero rollback moves emitted)!
    handle
        .resume()
        .await
        .expect("Resume succeeds once cleanup retry succeeds");
    assert_eq!(handle.status().await.expect("status").state, SessionState::Ready);
    let trace = desktop.trace_log();
    assert!(trace.contains(&"drag_press"));
    assert!(trace.contains(&"release_failed"));
    assert!(trace.contains(&"release_ok"));
    assert!(
        desktop.applied_primitives().is_empty(),
        "stopped drag must not complete or emit rollback moves"
    );
    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn w01_07_observe_boundary_across_reset_and_post_stop_stale_observation() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let status = handle.status().await.expect("status");
    let holder = ClientIdentity::new("kiki-w01-07", GrantOwner::Cli, Some(3300));
    let lease = handle
        .acquire_lease(holder.clone(), InputDomain::local_desktop(), None)
        .await
        .expect("lease")
        .expect("granted");

    // 1. Start a long WaitMs(4000), queue Observe behind it, then call ResetSession.
    let h_wait = handle.clone();
    let l_wait = lease.clone();
    let sid = status.session_id.clone();
    let gen1 = status.generation_id;
    let wait_task = tokio::spawn(async move {
        h_wait
            .submit_with_lease(l_wait, test_envelope(&sid, gen1, 1, None), CoreAction::WaitMs(4000))
            .await
    });
    // Wait until Running.
    let deadline = Instant::now() + Duration::from_secs(2);
    while handle.status().await.expect("poll").state != SessionState::Running {
        assert!(Instant::now() < deadline, "WaitMs did not enter Running");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let h_obs = handle.clone();
    let queued_obs = tokio::spawn(async move { h_obs.observe(CaptureRequest::default()).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // ResetSession MUST cancel WaitMs AND reject the queued pre-reset Observe without refreshing new session!
    let reset = handle
        .reset_session(SessionResetReason::UserRequested)
        .await
        .expect("reset_session");
    let new_sid = match reset {
        divekit_contract::SessionResetOutcome::Reset { session_id, .. } => session_id,
        other => panic!("expected Reset outcome, got {other:?}"),
    };
    assert_ne!(new_sid, status.session_id);

    let wait_res = tokio::time::timeout(Duration::from_secs(2), wait_task)
        .await
        .expect("wait completed")
        .expect("join wait");
    assert!(wait_res.is_err());

    let obs_res = tokio::time::timeout(Duration::from_secs(2), queued_obs)
        .await
        .expect("queued observe settled")
        .expect("join obs");
    assert!(
        obs_res.is_err(),
        "pre-reset queued Observe MUST NOT succeed across ResetSession, got {obs_res:?}"
    );
    let post_reset_status = handle.status().await.expect("post-reset status");
    assert_eq!(post_reset_status.session_id, new_sid);
    assert_eq!(
        post_reset_status.observation_id, None,
        "new session observation_id MUST stay None after cancelled pre-reset Observe"
    );

    // 2. Capture frame in new session -> Stop -> Resume -> old obs_id MUST be rejected until fresh Observe!
    let obs_before_stop = handle
        .observe(CaptureRequest::default())
        .await
        .expect("observe before stop");
    handle.stop().await.expect("stop");
    assert_eq!(handle.status().await.expect("status").observation_id, None);
    handle.resume().await.expect("resume");
    let post_resume = handle.status().await.expect("post-resume status");
    assert_eq!(post_resume.observation_id, None);

    let new_lease = handle
        .acquire_lease(holder, InputDomain::local_desktop(), None)
        .await
        .expect("lease after resume")
        .expect("granted");
    let stale_click = handle
        .submit_with_lease(
            new_lease.clone(),
            test_envelope(
                &post_resume.session_id,
                post_resume.generation_id,
                1,
                Some(obs_before_stop.observation_id),
            ),
            CoreAction::Click {
                target: Target::Point(NormPoint { x: 0.5, y: 0.5 }),
                button: MouseButton::Left,
                count: 1,
            },
        )
        .await;
    assert!(
        matches!(
            stale_click,
            Err(CoreControlError::Desktop(DesktopError::StaleObservation(_)))
        ),
        "click using pre-stop observation_id MUST fail with StaleObservation, got {stale_click:?}"
    );
    assert!(desktop.applied_primitives().is_empty());

    let fresh_obs = handle.observe(CaptureRequest::default()).await.expect("fresh observe");
    let fresh_click = handle
        .submit_with_lease(
            new_lease,
            test_envelope(
                &post_resume.session_id,
                post_resume.generation_id,
                2,
                Some(fresh_obs.observation_id),
            ),
            CoreAction::Click {
                target: Target::Point(NormPoint { x: 0.5, y: 0.5 }),
                button: MouseButton::Left,
                count: 1,
            },
        )
        .await
        .expect("fresh click ok");
    assert!(matches!(fresh_click, divekit_desktop::control::CoreResultMsg::Executed { .. }));
    assert_eq!(desktop.applied_primitives().len(), 1);
    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn w01_08_command_id_idempotency_deduplicates_retries() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let status = handle.status().await.expect("status");
    let obs = handle.observe(CaptureRequest::default()).await.expect("observe");
    let lease = handle
        .acquire_lease(
            ClientIdentity::new("kiki-w01-08", GrantOwner::Cli, Some(3400)),
            InputDomain::local_desktop(),
            None,
        )
        .await
        .expect("lease")
        .expect("granted");

    let env1 = Envelope {
        session_id: status.session_id.clone(),
        generation_id: status.generation_id,
        seq: 1,
        command_id: "verify-1".into(),
        observation_id: Some(obs.observation_id),
        scene_revision: 0,
    };
    let first = handle
        .submit_with_lease(lease.clone(), env1.clone(), CoreAction::Text("once".into()))
        .await
        .expect("first submit");
    let second = handle
        .submit_with_lease(lease.clone(), env1, CoreAction::Text("once".into()))
        .await
        .expect("idempotent retry");
    assert_eq!(first, second, "idempotent retry must return the original receipt");
    assert_eq!(
        desktop.applied_primitives().len(),
        1,
        "duplicate command_id MUST NOT re-execute desktop apply"
    );
    assert_eq!(
        handle.status().await.expect("status").next_seq,
        2,
        "duplicate command_id MUST NOT advance next_seq twice"
    );

    // Distinct command_id executes normally.
    let env2 = Envelope {
        session_id: status.session_id,
        generation_id: status.generation_id,
        seq: 2,
        command_id: "verify-2".into(),
        observation_id: Some(obs.observation_id),
        scene_revision: 0,
    };
    let third = handle
        .submit_with_lease(lease, env2, CoreAction::Text("twice".into()))
        .await
        .expect("second distinct submit");
    assert!(matches!(third, divekit_desktop::control::CoreResultMsg::Executed { .. }));
    assert_eq!(desktop.applied_primitives().len(), 2);
    assert_eq!(handle.status().await.expect("status").next_seq, 3);
    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn w01_02_120ms_boundary_handover_and_chunked_text_expiry() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("w01-02-boundary");
    let task = spawn_core_ipc_server(&pipe, server.clone()).expect("spawn IPC");
    let client = CoreLocalIpcClient::new(&pipe);

    let obs_id = match client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("observe")
    {
        CoreIpcResponse::Observation { observation_id, .. } => observation_id,
        other => panic!("expected Observation, got {other:?}"),
    };
    let status = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };

    let holder_a = ClientIdentity::new("cli-boundary-a", GrantOwner::Cli, Some(5101));
    let holder_b = ClientIdentity::new("cli-boundary-b", GrantOwner::Cli, Some(5102));
    let mut seq = 1u64;

    // 1. Reproduce R2 120 ms lease boundary handover across 8 consecutive rounds:
    //    Client A holds a 120 ms lease running WaitMs(480); at exactly 120 ms Client B
    //    acquires the lease without waiting for A to finish. Old WaitMs MUST be cancelled
    //    synchronously so B's Text is NOT queued for ~330 ms.
    for round in 0..8u64 {
        let lease_a = match client
            .request(CoreIpcRequest::AcquireLease {
                holder: holder_a.clone(),
                domain: InputDomain::local_desktop(),
                ttl_ms: Some(120),
            })
            .await
            .expect("acquire A")
        {
            CoreIpcResponse::LeaseGranted(l) => l,
            other => panic!("round {round}: expected LeaseGranted for A, got {other:?}"),
        };
        let granted_at = Instant::now();
        let c_a = client.clone();
        let sid = status.session_id.clone();
        let gen1 = status.generation_id;
        let wait_seq = seq;
        seq += 1;
        let wait_task = tokio::spawn(async move {
            c_a.request(CoreIpcRequest::Submit {
                lease: lease_a,
                envelope: test_envelope(&sid, gen1, wait_seq, Some(obs_id)),
                action: CoreAction::WaitMs(480),
            })
            .await
        });

        // Wait until the 120 ms boundary and immediately hand over to Client B.
        tokio::time::sleep_until(tokio::time::Instant::from_std(granted_at + Duration::from_millis(121))).await;
        let lease_b = loop {
            match client
                .request(CoreIpcRequest::AcquireLease {
                    holder: holder_b.clone(),
                    domain: InputDomain::local_desktop(),
                    ttl_ms: Some(2_000),
                })
                .await
                .expect("acquire B")
            {
                CoreIpcResponse::LeaseGranted(l) => break l,
                CoreIpcResponse::Busy { .. } => {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                other => panic!("round {round}: unexpected B acquire reply: {other:?}"),
            }
        };

        // Immediately after B gets the lease, session MUST already be Ready (old Wait cancelled).
        match client.request(CoreIpcRequest::Status).await.expect("status") {
            CoreIpcResponse::Status { session, .. } => {
                assert_eq!(
                    session.state,
                    SessionState::Ready,
                    "round {round}: stale WaitMs must not stay Running after B took over"
                );
            }
            other => panic!("expected Status, got {other:?}"),
        }

        let b_seq = seq;
        seq += 1;
        let b_resp = client
            .request(CoreIpcRequest::Submit {
                lease: lease_b.clone(),
                envelope: test_envelope(&status.session_id, status.generation_id, b_seq, Some(obs_id)),
                action: CoreAction::Text(format!("handover-{round}")),
            })
            .await
            .expect("submit B");
        match b_resp {
            CoreIpcResponse::Submitted { receipt } => {
                assert!(
                    receipt.queued_ms < 100,
                    "round {round}: B must not inherit A's WaitMs queue (queued_ms={})",
                    receipt.queued_ms
                );
            }
            other => panic!("round {round}: expected Submitted for B, got {other:?}"),
        }

        let a_resp = tokio::time::timeout(Duration::from_secs(1), wait_task)
            .await
            .expect("A reply arrives immediately")
            .expect("join A")
            .expect("ipc A");
        assert!(
            matches!(
                a_resp,
                CoreIpcResponse::Error {
                    code: IpcErrorCode::LeaseExpired | IpcErrorCode::LeaseInvalid,
                    ..
                }
            ),
            "round {round}: A must receive LeaseExpired/LeaseInvalid, got {a_resp:?}"
        );
        assert_eq!(
            client
                .request(CoreIpcRequest::ReleaseLease {
                    lease_id: lease_b.lease_id,
                    holder: holder_b.clone(),
                })
                .await
                .expect("release B"),
            CoreIpcResponse::LeaseReleased
        );
    }

    // 2. Chunked long-text typing with 70 ms lease TTL: expiry mid-text cancels remaining
    //    characters so only the pre-expiry prefix is emitted.
    desktop.chunked_text_delay_ms.store(25, Ordering::SeqCst);
    let short_lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_a.clone(),
            domain: InputDomain::local_desktop(),
            ttl_ms: Some(70),
        })
        .await
        .expect("short lease")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };
    let text_resp = client
        .request(CoreIpcRequest::Submit {
            lease: short_lease,
            envelope: test_envelope(&status.session_id, status.generation_id, seq, Some(obs_id)),
            action: CoreAction::Text("0123456789ABCDEF".into()),
        })
        .await
        .expect("chunked text submit");
    assert!(
        matches!(
            text_resp,
            CoreIpcResponse::Error {
                code: IpcErrorCode::LeaseExpired,
                ..
            }
        ),
        "mid-text TTL expiry must return LeaseExpired, got {text_resp:?}"
    );
    let emitted = desktop.typed_text();
    assert!(
        !emitted.is_empty() && emitted.len() < 16 && "0123456789ABCDEF".starts_with(&emitted),
        "expected strict non-empty prefix emitted before TTL expiry, got {emitted:?}"
    );

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

#[tokio::test]
async fn w01_03_background_strict_switch_during_blocking_capture_denies_apply() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("w01-03-mid-capture");
    let task = spawn_core_ipc_server(&pipe, server.clone()).expect("spawn IPC");
    let client = CoreLocalIpcClient::new(&pipe);

    let status = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };
    let lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: ClientIdentity::new("kiki-w01-03-mid", GrantOwner::Cli, Some(5201)),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("acquire lease")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };

    // Block initial auto-capture (observation_id = None, no prior observation).
    desktop.block_next_observe.store(true, Ordering::SeqCst);
    let c_sub = client.clone();
    let l_sub = lease.clone();
    let sid = status.session_id.clone();
    let gen1 = status.generation_id;
    let submit_task = tokio::spawn(async move {
        c_sub
            .request(CoreIpcRequest::Submit {
                lease: l_sub,
                envelope: test_envelope(&sid, gen1, 1, None),
                action: CoreAction::Text("must-not-reach-shared-input".into()),
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), desktop.observe_started.notified())
        .await
        .expect("blocking auto-capture started");

    // While capture is blocked, tighten policy to BackgroundStrict and read it back via Status.
    assert_eq!(
        client
            .request(CoreIpcRequest::UpdateCoexistence(CoexistencePolicy {
                operation_mode: OperationMode::BackgroundStrict,
                auto_yield: false,
                deadband_px: 6,
            }))
            .await
            .expect("update strict"),
        CoreIpcResponse::Accepted
    );
    match client.request(CoreIpcRequest::Status).await.expect("read back status") {
        CoreIpcResponse::Status { coexistence, .. } => {
            assert_eq!(coexistence.operation_mode, OperationMode::BackgroundStrict);
        }
        other => panic!("expected Status, got {other:?}"),
    }

    // Release capture -> MUST deny before apply_paced so apply == 0!
    desktop.release_observe.notify_waiters();
    let denied = tokio::time::timeout(Duration::from_secs(2), submit_task)
        .await
        .expect("submit finishes")
        .expect("join submit")
        .expect("ipc submit");
    assert!(
        matches!(
            denied,
            CoreIpcResponse::Error {
                code: IpcErrorCode::BackgroundStrictDenied,
                ..
            }
        ),
        "tightening to BackgroundStrict during capture MUST deny apply, got {denied:?}"
    );
    assert!(
        desktop.applied_primitives().is_empty(),
        "apply count MUST remain 0 after mid-capture switch to BackgroundStrict"
    );

    // Switch back to Preferred -> new action succeeds cleanly.
    assert_eq!(
        client
            .request(CoreIpcRequest::UpdateCoexistence(CoexistencePolicy::default()))
            .await
            .expect("restore preferred"),
        CoreIpcResponse::Accepted
    );
    let ok_resp = client
        .request(CoreIpcRequest::Submit {
            lease,
            envelope: test_envelope(&status.session_id, status.generation_id, 2, None),
            action: CoreAction::Text("allowed-after-preferred".into()),
        })
        .await
        .expect("submit after restore");
    assert!(matches!(ok_resp, CoreIpcResponse::Submitted { .. }));
    assert_eq!(desktop.applied_primitives().len(), 1);

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn w01_06_ipc_stop_report_nonblocking_under_contended_held_lock() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    desktop.contend_held_on_sync_apply.store(true, Ordering::SeqCst);
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("w01-06-ipc-held");
    let task = spawn_core_ipc_server(&pipe, server.clone()).expect("spawn IPC");
    let client = CoreLocalIpcClient::new(&pipe);

    let obs_id = match client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("observe")
    {
        CoreIpcResponse::Observation { observation_id, .. } => observation_id,
        other => panic!("expected Observation, got {other:?}"),
    };
    let status = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };
    let lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: ClientIdentity::new("kiki-w01-06-ipc", GrantOwner::Cli, Some(5301)),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("lease")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };

    // Block apply synchronously WHILE holding the exact same `shared_held_lock` that
    // `release_all_inputs()` must acquire. Ensure `sync_gate` is always released on unwind.
    struct UnblockOnDrop(SyncApplyGate);
    impl Drop for UnblockOnDrop {
        fn drop(&mut self) {
            let (lock, cvar) = &*self.0;
            let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
            *released = true;
            cvar.notify_all();
        }
    }
    let sync_gate = Arc::new((Mutex::new(false), Condvar::new()));
    let _unblock_guard = UnblockOnDrop(sync_gate.clone());
    *desktop.sync_block_apply.lock().unwrap_or_else(|e| e.into_inner()) = Some(sync_gate.clone());
    let sync_waiter = desktop.sync_apply_entered.notified();
    tokio::pin!(sync_waiter);
    sync_waiter.as_mut().enable();
    let c_sub = client.clone();
    let l_sub = lease.clone();
    let sid = status.session_id.clone();
    let gen1 = status.generation_id;
    let blocked_submit = tokio::spawn(async move {
        c_sub
            .request(CoreIpcRequest::Submit {
                lease: l_sub,
                envelope: test_envelope(&sid, gen1, 1, Some(obs_id)),
                action: CoreAction::Drag {
                    from: Target::Point(NormPoint { x: 0.2, y: 0.2 }),
                    to: Target::Point(NormPoint { x: 0.8, y: 0.8 }),
                },
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), sync_waiter)
        .await
        .expect("sync drag entered holding shared_held_lock");

    // 1. Stop over real IPC MUST return Stopped(StopReport) immediately BEFORE unblocking
    //    the held lock, reporting latched epoch, applied_prefix=0, in_flight_unknown=true,
    //    cleanup_confirmed=false.
    let stop_resp = tokio::time::timeout(Duration::from_millis(500), client.request(CoreIpcRequest::Stop))
        .await
        .expect("Stop IPC must not block behind contended held lock")
        .expect("Stop IPC reply");
    match stop_resp {
        CoreIpcResponse::Stopped(report) => {
            assert_eq!(report.latched_epoch, ExecutionEpoch(2));
            assert_eq!(report.applied_prefix, 0);
            assert!(report.in_flight_unknown);
            assert!(!report.cleanup_confirmed);
            assert!(report.cleanup_error.is_some());
        }
        other => panic!("expected Stopped(StopReport), got {other:?}"),
    }

    // 2. While STILL blocked on the held lock, Status responds immediately as Terminated
    //    and Resume is gated until background cleanup confirms.
    let st_while_blocked = tokio::time::timeout(Duration::from_millis(500), client.request(CoreIpcRequest::Status))
        .await
        .expect("Status must not block behind contended held lock")
        .expect("Status reply");
    match st_while_blocked {
        CoreIpcResponse::Status { session, .. } => {
            assert_eq!(session.state, SessionState::Terminated);
            assert_eq!(session.execution_epoch, ExecutionEpoch(2));
        }
        other => panic!("expected Status, got {other:?}"),
    }
    let blocked_resume = client
        .request(CoreIpcRequest::Resume)
        .await
        .expect("resume while blocked");
    assert!(
        matches!(
            blocked_resume,
            CoreIpcResponse::Error {
                code: IpcErrorCode::ControlUnavailable,
                ..
            }
        ),
        "Resume must stay gated while cleanup is still pending, got {blocked_resume:?}"
    );
    let submit_reply = tokio::time::timeout(Duration::from_millis(500), blocked_submit)
        .await
        .expect("interrupted submit replied before unblock")
        .expect("join submit")
        .expect("ipc submit");
    assert!(matches!(
        submit_reply,
        CoreIpcResponse::Error {
            code: IpcErrorCode::Blocked,
            ..
        }
    ));

    // 3. Unblock the synchronous call -> background cleanup acquires shared_held_lock,
    //    releases inputs, and clears cleanup_pending so Resume succeeds in place!
    {
        let (lock, cvar) = &*sync_gate;
        let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
        *released = true;
        cvar.notify_all();
    }
    let mut resumed = false;
    for _ in 0..40 {
        if client.request(CoreIpcRequest::Resume).await.expect("resume retry") == CoreIpcResponse::Accepted {
            resumed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        resumed,
        "Resume must succeed once background cleanup finishes after unblock"
    );
    assert!(desktop.release_count() >= 1);
    assert!(desktop.applied_primitives().is_empty());

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

#[tokio::test]
async fn w01_08_evicted_command_never_reexecutes_and_cross_holder_reuse_rejected() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("w01-08-eviction");
    let task = spawn_core_ipc_server(&pipe, server.clone()).expect("spawn IPC");
    let client = CoreLocalIpcClient::new(&pipe);

    let obs1 = match client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("observe 1")
    {
        CoreIpcResponse::Observation { observation_id, .. } => observation_id,
        other => panic!("expected Observation, got {other:?}"),
    };
    let status = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };
    let holder_a = ClientIdentity::new("cli-w01-08-a", GrantOwner::Cli, Some(5401));
    let holder_b = ClientIdentity::new("cli-w01-08-b", GrantOwner::Cli, Some(5402));

    let lease_a = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_a.clone(),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("lease A")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };

    // Part B first (before eviction): A succeeds with command_id="verify-1" on obs1, releases.
    // B acquires new lease, observes obs2, and sends command_id="verify-1" with DIFFERENT text.
    // Must be REJECTED and NEVER return A's obs1 receipt!
    let a_env = Envelope {
        session_id: status.session_id.clone(),
        generation_id: status.generation_id,
        seq: 1,
        command_id: "verify-1".into(),
        observation_id: Some(obs1),
        scene_revision: 0,
    };
    let a_ok = client
        .request(CoreIpcRequest::Submit {
            lease: lease_a.clone(),
            envelope: a_env.clone(),
            action: CoreAction::Text("alpha-from-a".into()),
        })
        .await
        .expect("A submit");
    assert!(matches!(a_ok, CoreIpcResponse::Submitted { .. }));
    assert_eq!(
        client
            .request(CoreIpcRequest::ReleaseLease {
                lease_id: lease_a.lease_id,
                holder: holder_a.clone(),
            })
            .await
            .expect("release A"),
        CoreIpcResponse::LeaseReleased
    );

    let lease_b = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder_b.clone(),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("lease B")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };
    let obs2 = match client
        .request(CoreIpcRequest::Observe(CaptureRequest::default()))
        .await
        .expect("observe 2")
    {
        CoreIpcResponse::Observation { observation_id, .. } => observation_id,
        other => panic!("expected Observation, got {other:?}"),
    };
    assert_ne!(obs1, obs2);

    let cross_holder_reuse = client
        .request(CoreIpcRequest::Submit {
            lease: lease_b.clone(),
            envelope: Envelope {
                session_id: status.session_id.clone(),
                generation_id: status.generation_id,
                seq: 2,
                command_id: "verify-1".into(),
                observation_id: Some(obs2),
                scene_revision: 0,
            },
            action: CoreAction::Text("beta-from-b".into()),
        })
        .await
        .expect("cross-holder reuse");
    assert!(
        matches!(
            cross_holder_reuse,
            CoreIpcResponse::Error {
                code: IpcErrorCode::InvalidRequest,
                ..
            }
        ),
        "cross-holder/different-payload reuse of command_id MUST be rejected, got {cross_holder_reuse:?}"
    );
    assert_eq!(desktop.applied_primitives().len(), 1);

    // Distinct command_id succeeds on obs2.
    let b_ok = client
        .request(CoreIpcRequest::Submit {
            lease: lease_b.clone(),
            envelope: Envelope {
                session_id: status.session_id.clone(),
                generation_id: status.generation_id,
                seq: 2,
                command_id: "verify-2".into(),
                observation_id: Some(obs2),
                scene_revision: 0,
            },
            action: CoreAction::Text("beta-from-b".into()),
        })
        .await
        .expect("B submit verify-2");
    match b_ok {
        CoreIpcResponse::Submitted { receipt } => assert_eq!(receipt.observation_id, obs2),
        other => panic!("expected Submitted on obs2, got {other:?}"),
    }

    // Part A: Push 1,024 more unique commands so "verify-1" (seq=1) is evicted from the
    // 1,024-entry replay cache, then replay exact "verify-1" (seq=1) -> MUST NOT re-execute!
    for i in 0..1_024u64 {
        let seq = 3 + i;
        let resp = client
            .request(CoreIpcRequest::Submit {
                lease: lease_b.clone(),
                envelope: Envelope {
                    session_id: status.session_id.clone(),
                    generation_id: status.generation_id,
                    seq,
                    command_id: format!("evict-fill-{seq}"),
                    observation_id: Some(obs2),
                    scene_revision: 0,
                },
                action: CoreAction::Text(format!("fill-{seq}")),
            })
            .await
            .expect("fill submit");
        assert!(matches!(resp, CoreIpcResponse::Submitted { .. }));
    }
    let count_before_replay = desktop.applied_primitives().len();
    assert_eq!(count_before_replay, 1_026);
    let seq_before_replay = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session.next_seq,
        other => panic!("expected Status, got {other:?}"),
    };

    let evicted_replay = client
        .request(CoreIpcRequest::Submit {
            lease: lease_b,
            envelope: a_env,
            action: CoreAction::Text("alpha-from-a".into()),
        })
        .await
        .expect("evicted replay");
    assert!(
        matches!(
            evicted_replay,
            CoreIpcResponse::Error {
                code: IpcErrorCode::RevisionConflict,
                ..
            }
        ),
        "evicted command replay MUST be rejected (never re-executed), got {evicted_replay:?}"
    );
    assert_eq!(
        desktop.applied_primitives().len(),
        count_before_replay,
        "evicted command MUST NOT re-execute on backend"
    );
    let seq_after_replay = match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => session.next_seq,
        other => panic!("expected Status, got {other:?}"),
    };
    assert_eq!(seq_after_replay, seq_before_replay);

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

/// W01-08 (Form A / CoreDaemonServer): Same `ClientIdentity` releases `GrantId(1)`,
/// re-acquires `GrantId(2)`, and reuses an old `command_id` -> MUST be rejected with
/// `InvalidRequest` (never replayed as the new lease's result), without growing apply
/// count or `next_seq`.
#[tokio::test]
async fn w01_08_same_holder_new_lease_reuse_command_id_rejected() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("w01-08-same-holder-re-lease-a");
    let task = spawn_core_ipc_server(&pipe, server).expect("spawn IPC");
    let client = CoreLocalIpcClient::new(&pipe);

    let st0 = match client.request(CoreIpcRequest::Status).await.expect("status 0") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };
    let holder = ClientIdentity::new("cli-w01-08-re-lease", GrantOwner::Cli, Some(6401));
    let lease_1 = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder.clone(),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("acquire lease 1")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted 1, got {other:?}"),
    };

    let env1 = Envelope {
        session_id: st0.session_id.clone(),
        generation_id: st0.generation_id,
        scene_revision: st0.scene_revision,
        observation_id: None,
        seq: 1,
        command_id: "cmd-1".into(),
    };
    let first = client
        .request(CoreIpcRequest::Submit {
            lease: lease_1.clone(),
            envelope: env1.clone(),
            action: CoreAction::Text("alpha".into()),
        })
        .await
        .expect("first submit");
    assert!(matches!(first, CoreIpcResponse::Submitted { .. }), "got {first:?}");
    let same_lease_retry = client
        .request(CoreIpcRequest::Submit {
            lease: lease_1.clone(),
            envelope: env1.clone(),
            action: CoreAction::Text("alpha".into()),
        })
        .await
        .expect("same lease retry");
    assert_eq!(same_lease_retry, first);
    assert_eq!(desktop.applied_primitives().len(), 1);

    // Release GrantId(1) and re-acquire GrantId(2) with the exact same ClientIdentity.
    assert_eq!(
        client
            .request(CoreIpcRequest::ReleaseLease {
                lease_id: lease_1.lease_id,
                holder: holder.clone(),
            })
            .await
            .expect("release lease 1"),
        CoreIpcResponse::LeaseReleased
    );
    let lease_2 = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder.clone(),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("acquire lease 2")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted 2, got {other:?}"),
    };
    assert_ne!(lease_1.lease_id, lease_2.lease_id);

    // Reusing old command_id under GrantId(2) MUST return InvalidRequest.
    let reused_under_new_lease = client
        .request(CoreIpcRequest::Submit {
            lease: lease_2,
            envelope: env1,
            action: CoreAction::Text("alpha".into()),
        })
        .await
        .expect("reuse under new lease");
    assert!(
        matches!(
            reused_under_new_lease,
            CoreIpcResponse::Error {
                code: IpcErrorCode::InvalidRequest,
                ..
            }
        ),
        "Core: same-holder re-lease reusing old command_id MUST return InvalidRequest, got {reused_under_new_lease:?}"
    );
    assert_eq!(desktop.applied_primitives().len(), 1);
    let st_after = match client.request(CoreIpcRequest::Status).await.expect("status after") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };
    assert_eq!(st_after.next_seq, 2);

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

#[tokio::test]
async fn w12_06_observe_passive_works_when_terminated_without_mutating_status() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let lock_dir = tempfile::tempdir().expect("lock dir");
    let desktop = ProbeDesktop::new();
    let cfg = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let handle = CoreControlHandle::start(cfg, desktop.clone())
        .await
        .expect("start core handle");
    let server = CoreDaemonServer::new(handle, None);
    let pipe = unique_pipe("w12-06-passive");
    let task = spawn_core_ipc_server(&pipe, server.clone()).expect("spawn IPC");
    let client = CoreLocalIpcClient::new(&pipe);

    // Stop the session -> Terminated with observation_id = None.
    assert!(matches!(
        client.request(CoreIpcRequest::Stop).await.expect("stop"),
        CoreIpcResponse::Stopped(_)
    ));
    match client.request(CoreIpcRequest::Status).await.expect("status") {
        CoreIpcResponse::Status { session, .. } => {
            assert_eq!(session.state, SessionState::Terminated);
            assert_eq!(session.observation_id, None);
        }
        other => panic!("expected Status, got {other:?}"),
    }

    // Active Observe is blocked while Terminated, but ObservePassive MUST succeed for preview
    // without mutating execution state or observation_id!
    assert!(matches!(
        client
            .request(CoreIpcRequest::Observe(CaptureRequest::default()))
            .await
            .expect("active observe"),
        CoreIpcResponse::Error {
            code: IpcErrorCode::Blocked,
            ..
        }
    ));
    let passive = client
        .request(CoreIpcRequest::ObservePassive(CaptureRequest::default()))
        .await
        .expect("passive observe");
    match passive {
        CoreIpcResponse::Observation {
            observation_id,
            image,
            monitors,
            ..
        } => {
            assert_eq!(observation_id, 0);
            let decoded = image::load_from_memory(&image).expect("valid JPEG");
            assert_eq!((decoded.width(), decoded.height()), (64, 64));
            assert_eq!(monitors.len(), 1);
        }
        other => panic!("expected Observation from ObservePassive, got {other:?}"),
    }
    match client
        .request(CoreIpcRequest::Status)
        .await
        .expect("status after passive")
    {
        CoreIpcResponse::Status { session, .. } => {
            assert_eq!(session.state, SessionState::Terminated);
            assert_eq!(session.observation_id, None);
            assert_eq!(session.grant_owner, None);
        }
        other => panic!("expected Status, got {other:?}"),
    }

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}

mod w2a_browser_e1_ipc {
    use super::*;
    use divekit_contract::{BrowserCall, BrowserReceipt, BrowserRequest};
    use divekit_desktop::control::BrowserServiceAdapter;

    pub(super) struct ProbeBrowserAdapter {
        pub(super) entered: Arc<Notify>,
        pub(super) hold_cancelled: Arc<Notify>,
        run_calls: Arc<AtomicUsize>,
    }

    impl ProbeBrowserAdapter {
        pub(super) fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: Arc::new(Notify::new()),
                hold_cancelled: Arc::new(Notify::new()),
                run_calls: Arc::new(AtomicUsize::new(0)),
            })
        }

        pub(super) fn run_calls(&self) -> usize {
            self.run_calls.load(Ordering::SeqCst)
        }
    }

    impl BrowserServiceAdapter for ProbeBrowserAdapter {
        fn execute<'a>(
            &'a self,
            call: BrowserCall,
            cancel: CancellationToken,
        ) -> BoxFuture<'a, BrowserReceipt> {
            Box::pin(async move {
                match call.request {
                    BrowserRequest::Status => BrowserReceipt {
                        command_id: call.command_id,
                        epoch: call.epoch,
                        ok: true,
                        cli_version: Some("ego-browser test-stub".to_owned()),
                        ..Default::default()
                    },
                    BrowserRequest::Run { script, .. } => {
                        self.run_calls.fetch_add(1, Ordering::SeqCst);
                        if script.contains("hold") {
                            self.entered.notify_one();
                            let token = cancel.clone();
                            let cancelled = self.hold_cancelled.clone();
                            tokio::spawn(async move {
                                token.cancelled().await;
                                cancelled.notify_one();
                            });
                            cancel.cancelled().await;
                            BrowserReceipt {
                                command_id: call.command_id,
                                epoch: call.epoch,
                                ok: false,
                                cancelled: true,
                                error: Some("cancelled by stop hub".to_owned()),
                                ..Default::default()
                            }
                        } else {
                            BrowserReceipt {
                                command_id: call.command_id,
                                epoch: call.epoch,
                                ok: true,
                                exit_code: Some(0),
                                stdout: script,
                                ..Default::default()
                            }
                        }
                    }
                }
            })
        }
    }

    pub(super) fn browser_call(epoch: ExecutionEpoch, request: BrowserRequest) -> BrowserCall {
        BrowserCall {
            command_id: Uuid::new_v4(),
            caller: ClientIdentity::new("w2a-e1-test", GrantOwner::Cli, Some(std::process::id())),
            epoch,
            request,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e1_browser_capability_execution_and_stop_cancellation() {
        if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
            return;
        }
        let lock_dir = tempfile::tempdir().expect("lock dir");
        let config = CoreControlConfig {
            lock_root: Some(lock_dir.path().to_path_buf()),
            ..CoreControlConfig::default()
        };
        let control = CoreControlHandle::start(config, ProbeDesktop::new())
            .await
            .expect("start core handle");
        let pipe = unique_pipe("w2a-browser-e1");
        let task = spawn_core_ipc_server(&pipe, CoreDaemonServer::new(control, None)).expect("spawn IPC");
        let client = CoreLocalIpcClient::new(&pipe);

        // 1. Without a mounted browser adapter: ego_v1 is false and Browser calls fail closed.
        let epoch = match client.request(CoreIpcRequest::Status).await.expect("status") {
            CoreIpcResponse::Status {
                capabilities, session, ..
            } => {
                assert!(!capabilities.ego_v1, "ego.v1 must be false without adapter");
                session.execution_epoch
            }
            other => panic!("expected Status, got {other:?}"),
        };
        let unavailable = client
            .request(CoreIpcRequest::Browser(browser_call(
                epoch,
                BrowserRequest::Run {
                    script: "console.log('x')".to_owned(),
                    timeout_ms: None,
                },
            )))
            .await
            .expect("browser call");
        assert!(
            matches!(
                unavailable,
                CoreIpcResponse::Error {
                    code: IpcErrorCode::BrowserBackendUnavailable,
                    ..
                }
            ),
            "expected BrowserBackendUnavailable, got {unavailable:?}"
        );
        assert_eq!(
            client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
            CoreIpcResponse::Accepted
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;

        // 2. With mounted adapter: ego_v1 is true, Browser executes, Stop cancels in <100ms.
        let lock_dir = tempfile::tempdir().expect("lock dir");
        let config = CoreControlConfig {
            lock_root: Some(lock_dir.path().to_path_buf()),
            ..CoreControlConfig::default()
        };
        let control = CoreControlHandle::start(config, ProbeDesktop::new())
            .await
            .expect("start core handle");
        let adapter = ProbeBrowserAdapter::new();
        let pipe = unique_pipe("w2a-browser-e1-mounted");
        let server = CoreDaemonServer::new(control, None)
            .with_execution_mode(ExecutionMode::Standard)
            .with_browser(adapter.clone());
        let task = spawn_core_ipc_server(&pipe, server).expect("spawn IPC");
        let client = CoreLocalIpcClient::new(&pipe);

        let epoch = match client.request(CoreIpcRequest::Status).await.expect("status") {
            CoreIpcResponse::Status {
                capabilities, session, ..
            } => {
                assert!(capabilities.ego_v1, "ego.v1 must be true with adapter");
                session.execution_epoch
            }
            other => panic!("expected Status, got {other:?}"),
        };
        let status_call = browser_call(epoch, BrowserRequest::Status);
        match client
            .request(CoreIpcRequest::Browser(status_call.clone()))
            .await
            .expect("browser status")
        {
            CoreIpcResponse::Browser(receipt) => {
                assert!(receipt.ok, "status receipt: {receipt:?}");
                assert_eq!(receipt.command_id, status_call.command_id);
                assert_eq!(receipt.epoch, epoch);
                assert_eq!(receipt.cli_version.as_deref(), Some("ego-browser test-stub"));
            }
            other => panic!("expected BrowserReceipt, got {other:?}"),
        }

        let hold_call = browser_call(
            epoch,
            BrowserRequest::Run {
                script: "hold until stop".to_owned(),
                timeout_ms: None,
            },
        );
        let hold_id = hold_call.command_id;
        let hold_client = client.clone();
        let mut browser_task = tokio::spawn(async move {
            hold_client
                .request(CoreIpcRequest::Browser(hold_call))
                .await
                .expect("in-flight browser call")
        });
        tokio::time::timeout(Duration::from_secs(2), adapter.entered.notified())
            .await
            .expect("browser adapter never entered the in-flight script");

        let stop_started = Instant::now();
        assert!(matches!(
            client.request(CoreIpcRequest::Stop).await.expect("stop"),
            CoreIpcResponse::Stopped(_)
        ));
        let cancelled = tokio::time::timeout(Duration::from_secs(2), &mut browser_task)
            .await
            .expect("in-flight browser call did not settle after Stop")
            .expect("browser task join");
        let elapsed = stop_started.elapsed();
        match cancelled {
            CoreIpcResponse::Browser(receipt) => {
                assert_eq!(receipt.command_id, hold_id);
                assert!(receipt.cancelled, "in-flight browser call must be cancelled: {receipt:?}");
                assert!(!receipt.ok);
                assert!(receipt.epoch >= epoch);
            }
            other => panic!("expected cancelled BrowserReceipt, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_millis(100),
            "Stop must cancel in-flight browser command in <100ms, took {elapsed:?}"
        );

        let after_stop = client
            .request(CoreIpcRequest::Browser(browser_call(
                ExecutionEpoch(epoch.0 + 1),
                BrowserRequest::Status,
            )))
            .await
            .expect("browser after stop");
        match after_stop {
            CoreIpcResponse::Browser(receipt) => {
                assert!(receipt.cancelled, "stopped latch must reject browser calls: {receipt:?}");
                assert!(!receipt.ok);
            }
            other => panic!("expected cancelled BrowserReceipt after Stop, got {other:?}"),
        }
        assert_eq!(
            client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
            CoreIpcResponse::Accepted
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e1_browser_dry_run_refuses_run_without_adapter_calls_and_allows_status() {
        let lock_dir = tempfile::tempdir().expect("lock dir");
        let config = CoreControlConfig {
            execution_mode: ExecutionMode::DryRun,
            lock_root: Some(lock_dir.path().to_path_buf()),
            ..CoreControlConfig::default()
        };
        let control = CoreControlHandle::start(config, ProbeDesktop::new())
            .await
            .expect("start core handle");
        let adapter = ProbeBrowserAdapter::new();
        let pipe = unique_pipe("w2a-browser-dry-run");
        let server = CoreDaemonServer::new(control, None)
            .with_execution_mode(ExecutionMode::DryRun)
            .with_browser(adapter.clone());
        let task = spawn_core_ipc_server(&pipe, server.clone()).expect("spawn IPC");
        let client = CoreLocalIpcClient::new(&pipe);

        let epoch = match client.request(CoreIpcRequest::Status).await.expect("status") {
            CoreIpcResponse::Status {
                capabilities, session, ..
            } => {
                assert!(capabilities.ego_v1);
                session.execution_epoch
            }
            other => panic!("expected Status, got {other:?}"),
        };

        // DryRun MUST refuse BrowserRequest::Run before invoking the adapter.
        let dry = client
            .request(CoreIpcRequest::Browser(browser_call(
                epoch,
                BrowserRequest::Run {
                    script: "console.log('dry-run-must-not-spawn');".to_owned(),
                    timeout_ms: None,
                },
            )))
            .await
            .expect("dry-run browser call");
        match dry {
            CoreIpcResponse::Browser(receipt) => {
                assert!(!receipt.ok, "dry_run must not report ok: {receipt:?}");
                assert!(
                    receipt.error.as_deref().is_some_and(|e| e.contains("dry_run")),
                    "dry_run refusal reason missing: {receipt:?}"
                );
                assert!(receipt.cli_path.is_none() && receipt.stdout.is_empty() && receipt.screenshots.is_empty());
            }
            other => panic!("expected BrowserReceipt in dry_run, got {other:?}"),
        }
        assert_eq!(adapter.run_calls(), 0, "dry_run must not invoke the browser adapter for Run");

        // Read-only Status probe stays allowed in dry_run.
        match client
            .request(CoreIpcRequest::Browser(browser_call(epoch, BrowserRequest::Status)))
            .await
            .expect("browser status")
        {
            CoreIpcResponse::Browser(receipt) => {
                assert!(receipt.ok, "Status must succeed in dry_run: {receipt:?}");
                assert_eq!(receipt.cli_version.as_deref(), Some("ego-browser test-stub"));
            }
            other => panic!("expected BrowserReceipt for Status, got {other:?}"),
        }
        assert_eq!(adapter.run_calls(), 0, "Status must not execute browser scripts");

        // StepConfirm MUST also refuse Run without adapter invocation.
        server
            .control()
            .set_execution_mode(ExecutionMode::StepConfirm)
            .await
            .expect("set StepConfirm");
        let _ = server.clone().with_execution_mode(ExecutionMode::StepConfirm);
        match client
            .request(CoreIpcRequest::Browser(browser_call(
                epoch,
                BrowserRequest::Run {
                    script: "console.log('confirm-all-must-not-spawn');".to_owned(),
                    timeout_ms: None,
                },
            )))
            .await
            .expect("step-confirm browser call")
        {
            CoreIpcResponse::Browser(receipt) => {
                assert!(!receipt.ok, "StepConfirm must not report ok: {receipt:?}");
                assert!(
                    receipt.error.as_deref().is_some_and(|e| e.contains("step_confirm")),
                    "StepConfirm refusal reason missing: {receipt:?}"
                );
            }
            other => panic!("expected BrowserReceipt in step_confirm, got {other:?}"),
        }
        assert_eq!(adapter.run_calls(), 0, "StepConfirm must not invoke the browser adapter");

        // Positive control: Standard mode executes through the adapter.
        server
            .control()
            .set_execution_mode(ExecutionMode::Standard)
            .await
            .expect("set Standard");
        let _ = server.clone().with_execution_mode(ExecutionMode::Standard);
        match client
            .request(CoreIpcRequest::Browser(browser_call(
                epoch,
                BrowserRequest::Run {
                    script: "console.log('standard-runs');".to_owned(),
                    timeout_ms: None,
                },
            )))
            .await
            .expect("standard browser call")
        {
            CoreIpcResponse::Browser(receipt) => {
                assert!(receipt.ok, "Standard mode must execute Run: {receipt:?}");
                assert_eq!(receipt.exit_code, Some(0));
            }
            other => panic!("expected BrowserReceipt in Standard, got {other:?}"),
        }
        assert_eq!(adapter.run_calls(), 1, "Standard mode must invoke the adapter once");

        assert_eq!(
            client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
            CoreIpcResponse::Accepted
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e1_browser_ipc_disconnect_cancels_in_flight_command() {
        let lock_dir = tempfile::tempdir().expect("lock dir");
        let config = CoreControlConfig {
            lock_root: Some(lock_dir.path().to_path_buf()),
            ..CoreControlConfig::default()
        };
        let control = CoreControlHandle::start(config, ProbeDesktop::new())
            .await
            .expect("start core handle");
        let adapter = ProbeBrowserAdapter::new();
        let pipe = unique_pipe("w2a-browser-drop-ipc");
        let server = CoreDaemonServer::new(control, None)
            .with_execution_mode(ExecutionMode::Standard)
            .with_browser(adapter.clone());
        let task = spawn_core_ipc_server(&pipe, server).expect("spawn IPC");
        let client = CoreLocalIpcClient::new(&pipe);

        let epoch = match client.request(CoreIpcRequest::Status).await.expect("status") {
            CoreIpcResponse::Status { session, .. } => session.execution_epoch,
            other => panic!("expected Status, got {other:?}"),
        };
        let hold_call = browser_call(
            epoch,
            BrowserRequest::Run {
                script: "hold until client disconnect".to_owned(),
                timeout_ms: None,
            },
        );
        let hold_client = client.clone();
        let client_task = tokio::spawn(async move {
            hold_client.request(CoreIpcRequest::Browser(hold_call)).await
        });
        tokio::time::timeout(Duration::from_secs(2), adapter.entered.notified())
            .await
            .expect("browser adapter never entered the in-flight script");

        // Simulate a client timeout/disconnect: drop the in-flight IPC client task.
        client_task.abort();
        let _ = client_task.await;
        tokio::time::timeout(Duration::from_millis(500), adapter.hold_cancelled.notified())
            .await
            .expect("server must cancel the in-flight browser command when the IPC client disconnects");

        assert_eq!(
            client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
            CoreIpcResponse::Accepted
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    #[tokio::test]
    async fn dropping_in_flight_browser_execute_future_cancels_its_token() {
        use divekit_desktop::control::{BrowserRuntime, BrowserStopHub};

        struct DropProbeAdapter {
            entered: Arc<Notify>,
            observed_token: Mutex<Option<CancellationToken>>,
            cancelled: Arc<Notify>,
        }

        impl BrowserServiceAdapter for DropProbeAdapter {
            fn execute<'a>(
                &'a self,
                call: BrowserCall,
                cancel: CancellationToken,
            ) -> BoxFuture<'a, BrowserReceipt> {
                Box::pin(async move {
                    *self.observed_token.lock().unwrap_or_else(|e| e.into_inner()) = Some(cancel.clone());
                    let token = cancel.clone();
                    let cancelled = self.cancelled.clone();
                    tokio::spawn(async move {
                        token.cancelled().await;
                        cancelled.notify_one();
                    });
                    self.entered.notify_one();
                    cancel.cancelled().await;
                    BrowserReceipt {
                        command_id: call.command_id,
                        epoch: call.epoch,
                        ok: false,
                        cancelled: true,
                        error: Some("cancelled".into()),
                        ..Default::default()
                    }
                })
            }
        }

        let adapter = Arc::new(DropProbeAdapter {
            entered: Arc::new(Notify::new()),
            observed_token: Mutex::new(None),
            cancelled: Arc::new(Notify::new()),
        });
        let trait_adapter: Arc<dyn BrowserServiceAdapter> = adapter.clone();
        let stop_hub = BrowserStopHub::new(CoexistencePolicy::default());
        let runtime = BrowserRuntime::new(stop_hub, trait_adapter);
        let call = BrowserCall {
            command_id: Uuid::new_v4(),
            caller: ClientIdentity::new("w2a-drop-test", GrantOwner::Cli, Some(std::process::id())),
            epoch: ExecutionEpoch(1),
            request: BrowserRequest::Run {
                script: "hold until future drop".to_owned(),
                timeout_ms: None,
            },
        };
        let mut fut = Box::pin(runtime.execute(call));
        tokio::select! {
            biased;
            _ = &mut fut => panic!("browser execute completed before drop"),
            _ = adapter.entered.notified() => {}
        }
        let token = adapter
            .observed_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("adapter received cancellation token");
        assert!(!token.is_cancelled(), "token must be live while execute is pending");

        drop(fut);
        assert!(
            token.is_cancelled(),
            "dropping BrowserRuntime::execute must cancel its CancellationToken immediately"
        );
        tokio::time::timeout(Duration::from_millis(250), adapter.cancelled.notified())
            .await
            .expect("detached watcher must observe token cancellation promptly");
    }

    #[tokio::test]
    async fn browser_stop_hub_epoch_matches_status_across_reset_session() {
        let lock_dir = tempfile::tempdir().expect("lock dir");
        let config = CoreControlConfig {
            lock_root: Some(lock_dir.path().to_path_buf()),
            ..CoreControlConfig::default()
        };
        let handle = CoreControlHandle::start(config, ProbeDesktop::new())
            .await
            .expect("start core handle");
        let hub = handle.browser_stop_hub();
        let before = handle.status().await.expect("status before reset");
        assert_eq!(hub.snapshot().epoch, before.execution_epoch);

        handle
            .reset_session(SessionResetReason::UserRequested)
            .await
            .expect("reset session");
        let after = handle.status().await.expect("status after reset");
        assert!(after.generation_id > before.generation_id);
        assert_eq!(
            hub.snapshot().epoch,
            after.execution_epoch,
            "BrowserStopHub epoch must match ControlStatus.execution_epoch after ResetSession"
        );

        let stopped = handle.stop_with_report().await.expect("stop");
        let after_stop = handle.status().await.expect("status after stop");
        assert_eq!(hub.snapshot().epoch, after_stop.execution_epoch);
        assert_eq!(hub.snapshot().epoch, stopped.latched_epoch);

        handle.resume().await.expect("resume");
        let after_resume = handle.status().await.expect("status after resume");
        assert_eq!(hub.snapshot().epoch, after_resume.execution_epoch);
        handle.shutdown().await.expect("shutdown");
    }
}

/// Real Form A E1 IPC regression on `FakeDesktop` (`DesktopCore` + `Action::run` + `JpegEncoder`):
/// 1. `Status` omits `route` (`None`) in Form A.
/// 2. `MouseDown(Some)` -> `KeyDown` -> periodic `Observe` & `ObservePassive` (valid decodable JPEG,
///    monotonic `observation_id`, zero held-input loss) -> `Move` -> `MouseUp(None)` & `KeyUp`.
/// 3. Re-hold -> `Move` -> explicit `CoreAction::ReleaseAll` releases all held inputs in place.
/// 4. Re-hold -> `Move` -> emergency `CoreIpcRequest::Stop` releases all held inputs in place
///    without pulling cursor back to start, and `ObservePassive` remains usable while `Terminated`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn form_a_e1_hold_release_stop_and_periodic_observe_jpeg() {
    if env::var("RUSTCUA_CHILD_ROLE").is_ok() {
        return;
    }
    let desktop = Arc::new(FakeDesktop::new());
    let mut frame = RgbaImage::new(1280, 720);
    for (x, y, px) in frame.enumerate_pixels_mut() {
        *px = image::Rgba([(x % 251) as u8, (y % 251) as u8, 160, 255]);
    }
    desktop.set_frame(frame).expect("set test frame");

    let lock_dir = tempfile::tempdir().expect("isolated lock dir");
    let config = CoreControlConfig {
        lock_root: Some(lock_dir.path().to_path_buf()),
        ..CoreControlConfig::default()
    };
    let control = CoreControlHandle::start(config, desktop.clone())
        .await
        .expect("start Form A control");
    let pipe = unique_pipe("form-a-hold-release-observe");
    let server = CoreDaemonServer::new(control, None);
    let task = spawn_core_ipc_server(&pipe, server).expect("spawn Form A IPC server");
    let client = CoreLocalIpcClient::new(&pipe);

    let st0 = match client.request(CoreIpcRequest::Status).await.expect("status 0") {
        CoreIpcResponse::Status { session, route, .. } => {
            assert_eq!(route, None, "Form A Status must not advertise a resident model route");
            session
        }
        other => panic!("expected Status, got {other:?}"),
    };

    let obs1 = match client
        .request(CoreIpcRequest::Observe(CaptureRequest {
            monitor_id: None,
            max_size: Some((320, 180)),
        }))
        .await
        .expect("observe 1")
    {
        CoreIpcResponse::Observation {
            observation_id,
            image,
            ..
        } => {
            let decoded = image::load_from_memory_with_format(&image, image::ImageFormat::Jpeg)
                .expect("Observe must return valid JPEG bytes");
            assert_eq!(decoded.width(), 320);
            assert_eq!(decoded.height(), 180);
            observation_id
        }
        other => panic!("expected Observation 1, got {other:?}"),
    };
    assert_eq!(obs1, 1);

    let holder = ClientIdentity::new("skydive-form-a", GrantOwner::Cli, Some(7101));
    let lease = match client
        .request(CoreIpcRequest::AcquireLease {
            holder: holder.clone(),
            domain: InputDomain::local_desktop(),
            ttl_ms: None,
        })
        .await
        .expect("acquire lease")
    {
        CoreIpcResponse::LeaseGranted(l) => l,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };

    let p_start = NormPoint { x: 0.1, y: 0.2 };
    let p_end = NormPoint { x: 0.8, y: 0.7 };

    // Hold left button at p_start and Shift key.
    let resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&st0.session_id, st0.generation_id, 1, Some(obs1)),
            action: CoreAction::MouseDown {
                target: Some(Target::Point(p_start)),
                button: MouseButton::Left,
            },
        })
        .await
        .expect("mouse_down");
    assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "got {resp:?}");
    assert_eq!(desktop.held_buttons(), vec![MouseButton::Left]);

    let resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&st0.session_id, st0.generation_id, 2, Some(obs1)),
            action: CoreAction::KeyDown { key: "Shift".into() },
        })
        .await
        .expect("key_down");
    assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "got {resp:?}");
    assert_eq!(desktop.held_keys(), vec!["Shift".to_owned()]);

    // Periodic Observe + ObservePassive while held: valid JPEG, monotonic observation_id, zero drop of held state.
    let mut last_obs = obs1;
    for _ in 0..2 {
        match client
            .request(CoreIpcRequest::Observe(CaptureRequest {
                monitor_id: None,
                max_size: Some((320, 180)),
            }))
            .await
            .expect("periodic observe")
        {
            CoreIpcResponse::Observation {
                observation_id, image, ..
            } => {
                assert!(observation_id > last_obs, "observation_id must strictly increase");
                last_obs = observation_id;
                let decoded = image::load_from_memory_with_format(&image, image::ImageFormat::Jpeg)
                    .expect("periodic Observe JPEG");
                assert_eq!(decoded.width(), 320);
            }
            other => panic!("expected periodic Observation, got {other:?}"),
        }
        match client
            .request(CoreIpcRequest::ObservePassive(CaptureRequest {
                monitor_id: None,
                max_size: Some((160, 90)),
            }))
            .await
            .expect("periodic passive observe")
        {
            CoreIpcResponse::Observation {
                observation_id, image, ..
            } => {
                assert_eq!(observation_id, 0, "ObservePassive must not advance observation_id");
                let decoded = image::load_from_memory_with_format(&image, image::ImageFormat::Jpeg)
                    .expect("periodic ObservePassive JPEG");
                assert_eq!(decoded.width(), 160);
            }
            other => panic!("expected passive Observation, got {other:?}"),
        }
        assert_eq!(desktop.held_buttons(), vec![MouseButton::Left]);
        assert_eq!(desktop.held_keys(), vec!["Shift".to_owned()]);
    }
    let st_obs = match client.request(CoreIpcRequest::Status).await.expect("status obs") {
        CoreIpcResponse::Status { session, .. } => session,
        other => panic!("expected Status, got {other:?}"),
    };
    assert_eq!(st_obs.observation_id, Some(last_obs));

    // Move while holding Left + Shift, then release both in place.
    let resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&st0.session_id, st0.generation_id, 3, Some(last_obs)),
            action: CoreAction::Move {
                target: Target::Point(p_end),
            },
        })
        .await
        .expect("move while held");
    assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "got {resp:?}");
    assert_eq!(desktop.held_buttons(), vec![MouseButton::Left]);
    assert_eq!(desktop.held_keys(), vec!["Shift".to_owned()]);

    let resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&st0.session_id, st0.generation_id, 4, Some(last_obs)),
            action: CoreAction::MouseUp {
                target: None,
                button: MouseButton::Left,
            },
        })
        .await
        .expect("mouse_up");
    assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "got {resp:?}");
    let resp = client
        .request(CoreIpcRequest::Submit {
            lease: lease.clone(),
            envelope: test_envelope(&st0.session_id, st0.generation_id, 5, Some(last_obs)),
            action: CoreAction::KeyUp { key: "Shift".into() },
        })
        .await
        .expect("key_up");
    assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "got {resp:?}");
    assert!(desktop.held_buttons().is_empty());
    assert!(desktop.held_keys().is_empty());

    // Re-hold Right + Control, move, then verify explicit ReleaseAll clears both in place.
    for (seq, action) in [
        (
            6,
            CoreAction::MouseDown {
                target: Some(Target::Point(p_start)),
                button: MouseButton::Right,
            },
        ),
        (7, CoreAction::KeyDown { key: "Control".into() }),
        (
            8,
            CoreAction::Move {
                target: Target::Point(p_end),
            },
        ),
        (9, CoreAction::ReleaseAll),
    ] {
        let resp = client
            .request(CoreIpcRequest::Submit {
                lease: lease.clone(),
                envelope: test_envelope(&st0.session_id, st0.generation_id, seq, Some(last_obs)),
                action,
            })
            .await
            .expect("release_all sequence");
        assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "seq {seq}: {resp:?}");
    }
    assert!(desktop.held_buttons().is_empty());
    assert!(desktop.held_keys().is_empty());

    // Re-hold Left + Alt, drag to p_end, then trigger emergency Stop:
    // Stop MUST release all held inputs and MUST NOT pull cursor back to p_start.
    for (seq, action) in [
        (
            10,
            CoreAction::MouseDown {
                target: Some(Target::Point(p_start)),
                button: MouseButton::Left,
            },
        ),
        (11, CoreAction::KeyDown { key: "Alt".into() }),
        (
            12,
            CoreAction::Move {
                target: Target::Point(p_end),
            },
        ),
    ] {
        let resp = client
            .request(CoreIpcRequest::Submit {
                lease: lease.clone(),
                envelope: test_envelope(&st0.session_id, st0.generation_id, seq, Some(last_obs)),
                action,
            })
            .await
            .expect("pre-stop hold sequence");
        assert!(matches!(resp, CoreIpcResponse::Submitted { .. }), "seq {seq}: {resp:?}");
    }
    assert_eq!(desktop.held_buttons(), vec![MouseButton::Left]);
    assert_eq!(desktop.held_keys(), vec!["Alt".to_owned()]);

    let stop_resp = client.request(CoreIpcRequest::Stop).await.expect("stop");
    assert!(
        matches!(stop_resp, CoreIpcResponse::Stopped(ref r) if r.cleanup_confirmed),
        "expected Stopped(cleanup_confirmed=true), got {stop_resp:?}"
    );
    assert!(desktop.held_buttons().is_empty(), "Stop must release held mouse buttons");
    assert!(desktop.held_keys().is_empty(), "Stop must release held keys");

    // ObservePassive while Terminated confirms cursor stayed at p_end (no pullback) and JPEG is valid.
    match client
        .request(CoreIpcRequest::ObservePassive(CaptureRequest {
            monitor_id: None,
            max_size: Some((320, 180)),
        }))
        .await
        .expect("passive observe after stop")
    {
        CoreIpcResponse::Observation {
            image,
            pointer: Some(ptr),
            ..
        } => {
            image::load_from_memory_with_format(&image, image::ImageFormat::Jpeg)
                .expect("passive JPEG after Stop");
            assert!(
                (ptr.point.x - p_end.x).abs() < 0.02 && (ptr.point.y - p_end.y).abs() < 0.02,
                "Stop must not pull cursor back to start; expected near {p_end:?}, got {:?}",
                ptr.point
            );
            assert!(!ptr.left && !ptr.right);
        }
        other => panic!("expected Observation with pointer after Stop, got {other:?}"),
    }

    assert_eq!(
        client.request(CoreIpcRequest::Shutdown).await.expect("shutdown"),
        CoreIpcResponse::Accepted
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
}
