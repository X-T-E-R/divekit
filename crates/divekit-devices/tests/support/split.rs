use super::*;
use divekit_devices::{FrameRef, ObservedFrame};
use parking_lot::Mutex;
use tokio::sync::oneshot;

const LOCAL: &str = "local:primary";

// Delay a real capture after encoding, independently of subsequent capture starts.
struct Gate {
    started: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

struct DelayedDesktop {
    local: LocalDesktopAdapter,
    gate: Mutex<Option<Gate>>,
    geometry: Mutex<TargetGeometry>,
    source_seq: AtomicU64,
    ax: Mutex<Option<divekit_contract::AxSummary>>,
    fail: AtomicBool,
    rotate_on_action: AtomicBool,
}

impl DelayedDesktop {
    async fn setup() -> (Arc<DeviceRuntime>, Arc<Self>, Arc<FakeDesktop>) {
        let rt = DeviceRuntime::new_in_memory();
        let fake = Arc::new(
            FakeDesktop::with_monitors(vec![MonitorInfo {
                id: "A".into(),
                bounds: Rect {
                    x: -64,
                    y: -20,
                    width: 64,
                    height: 32,
                },
                scale_factor: 1.0,
                primary: true,
                work_area: None,
            }])
            .unwrap(),
        );
        let local = LocalDesktopAdapter::new(fake.clone());
        let geometry = local.discover_targets(CancellationToken::new()).await.unwrap()[0]
            .geometry
            .clone()
            .unwrap();
        let adapter = Arc::new(Self {
            local,
            gate: Mutex::new(None),
            geometry: Mutex::new(geometry),
            source_seq: AtomicU64::new(0),
            ax: Mutex::new(None),
            fail: AtomicBool::new(false),
            rotate_on_action: AtomicBool::new(false),
        });
        rt.register_adapter(adapter.clone());
        rt.refresh_all(CancellationToken::new()).await;
        (rt, adapter, fake)
    }

    fn delay(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (started, entered) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        *self.gate.lock() = Some(Gate { started, resume });
        (entered, release)
    }
}

impl DeviceAdapter for DelayedDesktop {
    fn adapter_id(&self) -> &'static str {
        "delayed-desktop"
    }
    fn owns_target(&self, key: &str) -> bool {
        self.local.owns_target(key)
    }
    fn discover_targets(&self, c: CancellationToken) -> BoxFuture<'_, Result<Vec<TargetRecord>, DeviceError>> {
        self.local.discover_targets(c)
    }
    fn connect(&self, key: &str, c: CancellationToken) -> BoxFuture<'_, Result<AdapterConnectOutput, DeviceError>> {
        let connected = self.local.connect(key, c);
        Box::pin(async move {
            let mut out = connected.await?;
            out.geometry = None;
            Ok(out)
        })
    }
    fn disconnect(&self, key: &str, c: CancellationToken) -> BoxFuture<'_, Result<(), DeviceError>> {
        self.local.disconnect(key, c)
    }
    fn observe(
        &self,
        key: &str,
        opts: &ObserveOptions,
        c: CancellationToken,
    ) -> BoxFuture<'_, Result<AdapterObserveOutput, DeviceError>> {
        let capture = self.local.observe(key, opts, c);
        let include_ax = opts.include_accessibility;
        let gate = self.gate.lock().take();
        let geometry = self.geometry.lock().clone();
        Box::pin(async move {
            if self.fail.load(Ordering::Acquire) {
                return Err(DeviceError::AdapterFailure {
                    message: "capture failed".into(),
                });
            }
            let mut frame = capture.await?;
            if include_ax && let Some(ax) = self.ax.lock().clone() {
                frame.accessibility = ax;
            }
            frame.geometry = geometry;
            let seq = self.source_seq.load(Ordering::Acquire);
            if seq > 0 {
                frame.source_seq = seq;
            }
            if let Some(gate) = gate {
                gate.started.send(()).unwrap();
                let _ = gate.resume.await;
            }
            Ok(frame)
        })
    }
    fn execute_steps(
        &self,
        key: &str,
        g: &TargetGeometry,
        obs: u64,
        tf: Option<&FrameTransform>,
        fence: Option<&WriteFence>,
        mode: CoordinateMode,
        steps: &[ActionStep],
        c: CancellationToken,
    ) -> BoxFuture<'_, AdapterStepOutcome> {
        let action = self.local.execute_steps(key, g, obs, tf, fence, mode, steps, c);
        Box::pin(async move {
            let outcome = action.await;
            if matches!(outcome, AdapterStepOutcome::Executed { .. }) && self.rotate_on_action.load(Ordering::Acquire) {
                self.geometry.lock().rotation = 90;
            }
            outcome
        })
    }
    fn release_all_inputs(&self) -> BoxFuture<'_, Result<(), DeviceError>> {
        self.local.release_all_inputs()
    }
    fn list_windows(
        &self,
        key: &str,
        query: Option<&str>,
    ) -> BoxFuture<'_, Result<Vec<divekit_devices::LocalWindowEntry>, DeviceError>> {
        let title = match (key, query) {
            (LOCAL, Some("editor")) => "notes.txt",
            ("local:monitor-1", Some("editor")) => "draft.txt",
            _ => return Box::pin(async { Ok(vec![]) }),
        };
        Box::pin(async move {
            Ok(vec![divekit_devices::LocalWindowEntry {
                hwnd: "23".into(),
                title: title.into(),
                process_name: Some("editor".into()),
                bounds: Rect {
                    x: 0,
                    y: 0,
                    width: 20,
                    height: 10,
                },
                dpi: None,
                elevated_uipi: false,
                visible: true,
            }])
        })
    }
}

async fn capture(rt: &DeviceRuntime) -> ObservedFrame {
    rt.observe(LOCAL, ObserveOptions::default(), CancellationToken::new())
        .await
        .unwrap()
}

async fn delayed(
    rt: &Arc<DeviceRuntime>,
    adapter: &DelayedDesktop,
) -> (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<ObservedFrame, DeviceError>>,
) {
    let (entered, release) = adapter.delay();
    let runtime = rt.clone();
    let task = tokio::spawn(async move {
        runtime
            .observe(LOCAL, ObserveOptions::default(), CancellationToken::new())
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    (release, task)
}

fn movement(rt: &DeviceRuntime, id: &str, frame: Option<FrameRef>, x: f64, y: f64) -> ActionEnvelope {
    let mut env = local_input(rt, "split", id, ActionStep::Move { x, y });
    env.coordinate_mode = CoordinateMode::ImagePixels;
    if let Some(frame) = frame {
        env.binding = frame.binding.clone();
        env.frame_ref = Some(frame);
    }
    env
}

#[tokio::test]
async fn split_g1_late_same_and_different_geometry_aba() {
    let (rt, adapter, fake) = DelayedDesktop::setup().await;
    let a = capture(&rt).await.frame_ref;
    let (release_a, slow_a) = delayed(&rt, &adapter).await;
    adapter.geometry.lock().origin_px.0 += 1;
    let (release_b, slow_b) = delayed(&rt, &adapter).await;
    let b = capture(&rt).await.frame_ref;
    assert_eq!(b.binding.geometry_rev, a.binding.geometry_rev + 1);
    let mut rebound = a.clone();
    rebound.binding = b.binding.clone();
    let attempt = movement(&rt, "old-with-current-binding", Some(rebound), 1., 2.);
    assert_eq!(
        rt.act(attempt, CancellationToken::new()).await.unwrap().completed_steps,
        0
    );
    release_b.send(()).unwrap();
    if let Ok(late) = slow_b.await.unwrap() {
        assert_eq!(late.frame_ref.binding, b.binding);
    }
    assert_eq!(rt.latest_writer_observation_id(LOCAL), b.observation_id);
    release_a.send(()).unwrap();
    assert!(matches!(
        slow_a.await.unwrap(),
        Err(DeviceError::StaleObservation { .. })
    ));
    assert_eq!(rt.current_binding(LOCAL).unwrap(), b.binding);
    let old = rt
        .act(movement(&rt, "old", Some(a.clone()), 1., 2.), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(old.delivery_status, DeliveryStatus::NotDispatched);
    assert!(fake.recorded().is_empty());
    let fresh = rt
        .act(movement(&rt, "new", Some(b.clone()), 1., 2.), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(fresh.delivery_status, DeliveryStatus::Accepted, "{fresh:?}");
    assert_eq!(fake.recorded().len(), 1);
    adapter.geometry.lock().origin_px.0 -= 1;
    assert_eq!(
        capture(&rt).await.frame_ref.binding.geometry_rev,
        a.binding.geometry_rev + 2
    );
    assert_eq!(
        rt.act(movement(&rt, "aba", Some(a), 1., 2.), CancellationToken::new())
            .await
            .unwrap()
            .completed_steps,
        0
    );
}

#[tokio::test]
async fn split_g1_mapping_identity_and_reconnect_without_geometry() {
    let (rt, adapter, _) = DelayedDesktop::setup().await;
    let mut rev = capture(&rt).await.frame_ref.binding.geometry_rev;
    for change in 0..4 {
        match change {
            0 => adapter.geometry.lock().display_id = Some("B".into()),
            1 => adapter.geometry.lock().dpi = 1.5,
            2 => adapter.geometry.lock().logical_px.1 -= 2,
            _ => {
                adapter.geometry.lock().crop = Some(Rect {
                    x: 2,
                    y: 1,
                    width: 20,
                    height: 10,
                })
            }
        }
        rev += 1;
        assert_eq!(capture(&rt).await.frame_ref.binding.geometry_rev, rev);
    }
    let (release, late) = delayed(&rt, &adapter).await;
    let req = LifecycleRequest {
        target: LOCAL.into(),
        op: LifecycleOp::Reconnect,
        owner: "split".into(),
        call_id: "reconnect".into(),
        scope: "default".into(),
        address: None,
        ssh_host: None,
        credential_ref: None,
        session_id: None,
        wait_ms: Some(2000),
    };
    let receipt = rt.lifecycle(req, CancellationToken::new()).await.unwrap();
    assert_eq!(receipt.status, LifecycleStatus::Ready, "{receipt:?}");
    assert!(receipt.record.unwrap().geometry.is_none());
    release.send(()).unwrap();
    assert!(matches!(late.await.unwrap(), Err(DeviceError::StaleObservation { .. })));
    assert_eq!(rt.latest_writer_observation_id(LOCAL), 0);
    assert!(capture(&rt).await.frame_ref.binding.geometry_rev > 0);
}

#[cfg(feature = "pixel-pipeline")]
#[tokio::test]
async fn split_g1_stream_committed_geometry_and_spec_isolation() {
    let (rt, adapter, _) = DelayedDesktop::setup().await;
    let a = capture(&rt).await.frame_ref;
    adapter.geometry.lock().rev = 90;
    let (entered, release) = adapter.delay();
    let subscribe = |kind, edge| {
        rt.subscribe(
            a.binding.clone(),
            &ScreenOffer {
                offers: vec![kind],
                max_edge: Some(edge),
                ..ScreenOffer::default()
            },
        )
        .unwrap()
    };
    let png = subscribe(MediaKind::Png, 32);
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    let jpg = subscribe(MediaKind::Jpeg, 16);
    adapter.geometry.lock().display_id = Some("different".into());
    let b = rt
        .observe(
            LOCAL,
            ObserveOptions {
                roi: Some(Rect {
                    x: 0,
                    y: 0,
                    width: 5,
                    height: 5,
                }),
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .frame_ref;
    release.send(()).unwrap();
    for (sub, edge) in [(png, 32), (jpg, 16)] {
        let frame = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match sub.recv().await.unwrap() {
                    ScreenEvent::Meta(meta) => assert_eq!(meta.geometry_rev, b.binding.geometry_rev),
                    ScreenEvent::Frame(frame) => break frame,
                    other => panic!("unexpected event {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert!(frame.header.seq > b.source_seq as u32);
        assert_eq!(frame.header.geometry_rev, a.binding.geometry_rev + 1);
        assert_eq!(image::load_from_memory(&frame.payload).unwrap().width(), edge);
    }
}

#[tokio::test]
async fn split_g1_local_writer_not_published_before_commit() {
    let (rt, adapter, _) = DelayedDesktop::setup().await;
    let (release, slow) = delayed(&rt, &adapter).await;
    assert_eq!(adapter.local.last_writer_observation_id_for(LOCAL), 0);
    release.send(()).unwrap();
    slow.await.unwrap().unwrap();
    let rt = DeviceRuntime::new_in_memory();
    let local = Arc::new(LocalDesktopAdapter::new(Arc::new(FakeDesktop::new())));
    rt.register_adapter(local.clone());
    rt.refresh_all(CancellationToken::new()).await;
    let writer = capture(&rt).await.frame_ref;
    assert_eq!(local.last_writer_observation_id_for(LOCAL), writer.observation_id);
    local
        .observe(LOCAL, &ObserveOptions::default(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(local.last_writer_observation_id_for(LOCAL), writer.observation_id);
}

#[tokio::test]
async fn split_g2_ipc_issued_transform_and_endpoint_mapping() {
    let (rt, _, fake) = DelayedDesktop::setup().await;
    let pipe = test_pipe("split-g2");
    let cancel = CancellationToken::new();
    let server = DeviceIpcServer::new(pipe.clone(), rt.clone(), cancel.clone())
        .spawn()
        .unwrap();
    let client = DeviceIpcClient::new(pipe);
    let roi = Rect {
        x: 9,
        y: 6,
        width: 41,
        height: 21,
    };
    let opts = ObserveOptions {
        roi: Some(roi),
        max_size: Some((13, 9)),
        ..Default::default()
    };
    let frame = client.observe(LOCAL, opts.clone()).await.unwrap();
    let (x, y) = (f64::from(frame.width - 1), f64::from(frame.height - 1));
    let passive = client
        .observe(
            LOCAL,
            ObserveOptions {
                passive: true,
                roi: None,
                ..opts
            },
        )
        .await
        .unwrap();
    let mut forged = frame.frame_ref.clone();
    forged.transform.crop_bounds.as_mut().unwrap().x += 1;
    let mut wrong_id = frame.frame_ref.clone();
    wrong_id.observation_id += 12;
    for (i, reference) in [None, Some(passive.frame_ref), Some(forged), Some(wrong_id)]
        .into_iter()
        .enumerate()
    {
        let receipt = client
            .act(movement(&rt, &format!("reject-{i}"), reference, x, y))
            .await
            .unwrap();
        assert_eq!(receipt.delivery_status, DeliveryStatus::NotDispatched, "{receipt:?}");
        assert!(fake.recorded().is_empty());
    }
    let mut bad = movement(&rt, "width", Some(frame.frame_ref.clone()), x + 1., y);
    assert_eq!(client.act(bad.clone()).await.unwrap().completed_steps, 0);
    bad.coordinate_mode = CoordinateMode::Normalized1000;
    bad.steps = vec![ActionStep::Move { x: 1000., y: 1000. }];
    bad.call_id = "normalized-roi".into();
    assert_eq!(client.act(bad).await.unwrap().completed_steps, 1);
    capture(&rt).await;
    for (id, px, py) in [("first", 0., 0.), ("last", x, y)] {
        assert_eq!(
            client
                .act(movement(&rt, id, Some(frame.frame_ref.clone()), px, py))
                .await
                .unwrap()
                .completed_steps,
            1
        );
    }
    let mut full = movement(&rt, "full", None, 1000., 1000.);
    full.coordinate_mode = CoordinateMode::Normalized1000;
    assert_eq!(client.act(full).await.unwrap().completed_steps, 1);
    let mut target = movement(&rt, "target", None, 63., 31.);
    target.coordinate_mode = CoordinateMode::TargetPixels;
    assert_eq!(client.act(target).await.unwrap().completed_steps, 1);
    let points: Vec<_> = fake
        .recorded()
        .into_iter()
        .map(|p| match p {
            Primitive::Move { point } => ((point.x * 63.).round() as i32, (point.y * 31.).round() as i32),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(points, [(49, 26), (9, 6), (49, 26), (63, 31), (63, 31)]);
    cancel.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn split_r_window_unsupported_not_empty_success() {
    let (rt, _, _) = DelayedDesktop::setup().await;
    let mut second = rt.snapshot(&CatalogScope::default()).records.remove(0);
    second.key = "local:monitor-1".into();
    second.aliases = vec!["second-screen".into()];
    rt.upsert_record(second);
    rt.register_adapter(Arc::new(PostDispatchBreakAdapter {
        dispatch_count: Default::default(),
        fail_after_dispatch: Default::default(),
    }));
    assert!(matches!(
        rt.list_windows(Some("vnc:10.0.0.9:5900"), None).await,
        Err(DeviceError::UnsupportedCapability { .. })
    ));
    let pipe = test_pipe("windows");
    let cancel = CancellationToken::new();
    let server = DeviceIpcServer::new(pipe.clone(), rt, cancel.clone()).spawn().unwrap();
    let client = DeviceIpcClient::new(pipe);
    for (alias, expected) in [("local:desktop", "notes.txt"), ("second-screen", "draft.txt")] {
        let entries = client
            .list_windows(Some(alias.into()), Some("editor".into()))
            .await
            .unwrap();
        assert_eq!(entries[0].title, expected);
    }
    cancel.cancel();
    server.await.unwrap().unwrap();
    let rt = DeviceRuntime::new_in_memory();
    let receiver = Arc::new(FakeDesktop::new());
    rt.register_adapter(Arc::new(LocalDesktopAdapter::new(receiver.clone())));
    assert!(matches!(
        rt.list_windows(None, None).await,
        Err(DeviceError::UnsupportedCapability { .. })
    ));
    receiver.set_windows(Some(Vec::new()));
    assert!(rt.list_windows(None, None).await.unwrap().is_empty());
}

#[cfg(feature = "android")]
use divekit_devices_android::{
    adb::{AdbCommandOutput, AdbExecutor, AndroidAdbClient},
    error::AndroidError,
};

#[cfg(feature = "android")]
#[derive(Default)]
struct ColorScreen {
    commands: Mutex<Vec<String>>,
}

#[cfg(feature = "android")]
impl AdbExecutor for ColorScreen {
    fn adb_path(&self) -> Option<&std::path::Path> {
        None
    }
    fn run_adb<'a>(
        &'a self,
        args: &'a [String],
        _: Option<&'a [u8]>,
        _: Duration,
        _: CancellationToken,
    ) -> BoxFuture<'a, Result<AdbCommandOutput, AndroidError>> {
        Box::pin(async move {
            let command = args.join(" ");
            self.commands.lock().push(command.clone());
            let stdout = if command.contains("shell input ") {
                Vec::new()
            } else if args.iter().any(|a| a == "screencap") {
                let img = image::RgbaImage::from_fn(128, 64, |x, y| image::Rgba([x as u8, y as u8, 222, 255]));
                let mut png = std::io::Cursor::new(Vec::new());
                img.write_to(&mut png, image::ImageFormat::Png).unwrap();
                png.into_inner()
            } else if args.iter().any(|a| a == "devices") {
                b"List of devices attached\nSPLIT123\tdevice product:x model:Test device:p transport_id:1\n".to_vec()
            } else if args.iter().any(|a| a == "ro.serialno") {
                b"SPLIT123\n".to_vec()
            } else {
                b"Physical size: 128x64\n".to_vec()
            };
            Ok(AdbCommandOutput {
                status_code: Some(0),
                stdout,
                stderr: String::new(),
                stdout_exceeded_limit: false,
            })
        })
    }
}

#[cfg(feature = "android")]
#[tokio::test]
async fn split_b_android_key_edges_reject_before_input_and_invalid_keys_before_connect() {
    let calls = Arc::new(ColorScreen::default());
    let tmp = tempfile::tempdir().unwrap();
    let adapter = Arc::new(divekit_devices::AndroidDeviceAdapter::with_adb_client_and_config(
        AndroidAdbClient::with_executor(calls.clone()),
        divekit_devices::AndroidAdapterConfig {
            force_adb_fallback: true,
            raw_touch_mode: true,
            lock_dir_override: Some(tmp.path().to_owned()),
            ..Default::default()
        },
    ));
    let key = "phone:SPLIT123";
    let click = ActionStep::Click {
        x: 250.,
        y: 750.,
        button: MouseButton::Left,
        count: 1,
        modifiers: vec![],
    };
    let unknown = ActionStep::KeyDown {
        key: "UnknownKey".into(),
    };
    let geometry = adapter
        .observe(
            key,
            &ObserveOptions {
                passive: true,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .geometry;
    calls.commands.lock().clear();
    let cold = adapter
        .execute_steps(
            key,
            &geometry,
            0,
            None,
            None,
            CoordinateMode::Normalized1000,
            &[click.clone(), unknown.clone()],
            CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(cold, AdapterStepOutcome::FailedBeforeDispatch { completed_steps: 0, ref error_code, .. } if error_code == "unsupported_step"),
        "{cold:?}"
    );
    assert!(calls.commands.lock().is_empty(), "invalid key opened an ADB session");

    let rt = DeviceRuntime::new_in_memory();
    rt.register_adapter(adapter);
    let connected = rt
        .lifecycle(
            LifecycleRequest {
                target: key.into(),
                op: LifecycleOp::Connect,
                owner: "split".into(),
                call_id: "connect".into(),
                scope: "default".into(),
                address: None,
                ssh_host: None,
                credential_ref: None,
                session_id: None,
                wait_ms: Some(2_000),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(connected.status, LifecycleStatus::Ready, "{connected:?}");
    let domain = &connected.record.as_ref().unwrap().input_domains[0];
    let batch = |id: &str, steps| ActionEnvelope {
        binding: rt.current_binding(key).unwrap(),
        lease_epoch: rt.arbiter().domain_epoch(domain),
        lease_id: None,
        owner_id: "split".into(),
        frame_ref: None,
        call_id: id.into(),
        coordinate_mode: CoordinateMode::Normalized1000,
        steps,
        observe_after: false,
        override_human_takeover: None,
    };
    calls.commands.lock().clear();
    for (id, edge) in [
        ("unknown", unknown),
        (
            "no-numeric-code",
            ActionStep::KeyUp {
                key: "KEYCODE_UNKNOWN_KEY".into(),
            },
        ),
        ("no-control-down", ActionStep::KeyDown { key: "Enter".into() }),
        ("no-control-up", ActionStep::KeyUp { key: "Enter".into() }),
    ] {
        let bad = rt
            .act(batch(id, vec![click.clone(), edge]), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            (bad.delivery_status, bad.completed_steps, bad.error_code.as_deref()),
            (DeliveryStatus::NotDispatched, 0, Some("unsupported_step")),
            "{bad:?}"
        );
        assert!(calls.commands.lock().is_empty(), "{id} wrote to ADB");
    }
    let good = rt
        .act(batch("click", vec![click]), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        (good.delivery_status, good.completed_steps),
        (DeliveryStatus::Accepted, 1),
        "{good:?}"
    );
    let commands = calls.commands.lock();
    assert_eq!(commands.len(), 1, "{commands:?}");
    assert!(commands[0].ends_with("shell input tap 32 47"), "{commands:?}");
}

#[cfg(feature = "android")]
#[tokio::test]
async fn split_g3_android_signed_crop_pixels_and_no_empty_fallback() {
    let adapter = divekit_devices::AndroidDeviceAdapter::with_adb_client(AndroidAdbClient::with_executor(Arc::new(
        ColorScreen::default(),
    )));
    let crop = |x, width| {
        adapter.observe(
            "phone:SPLIT123",
            &ObserveOptions {
                passive: true,
                roi: Some(Rect {
                    x,
                    y: 8,
                    width,
                    height: 60,
                }),
                ..Default::default()
            },
            CancellationToken::new(),
        )
    };
    let frame = crop(-50, 100).await.unwrap();
    assert_eq!(
        frame.crop_applied,
        Some(Rect {
            x: 0,
            y: 8,
            width: 50,
            height: 56
        })
    );
    let image = image::load_from_memory(&frame.bytes).unwrap().into_rgba8();
    assert_eq!(image.dimensions(), (50, 56));
    assert_eq!(image.get_pixel(0, 0).0, [0, 8, 222, 255]);
    assert_eq!(image.get_pixel(49, 55).0, [49, 63, 222, 255]);
    for (x, width) in [(-100, 100), (128, 1), (0, 0), (i32::MAX, u32::MAX)] {
        assert!(matches!(crop(x, width).await, Err(DeviceError::InvalidRequest { .. })));
    }
}

#[cfg(feature = "v42-cli")]
#[tokio::test]
async fn split_b_v42_stdio_preflight_no_prefix_and_runtime_unknown() {
    use divekit_devices_remote::v42::V42ControlSession;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let (client, peer) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(client);
    let (peer_read, mut peer_write) = tokio::io::split(peer);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let receiver = writes.clone();
    let peer = tokio::spawn(async move {
        peer_write
            .write_all(b"{\"event\":\"status\",\"control\":true,\"display\":{\"id\":1,\"width\":64,\"height\":32}}\n")
            .await
            .unwrap();
        let mut lines = BufReader::new(peer_read).lines();
        while let Some(line) = lines.next_line().await.unwrap() {
            let req: serde_json::Value = serde_json::from_str(&line).unwrap();
            let id = req["id"].as_u64().unwrap();
            receiver.lock().push(req);
            if receiver.lock().len() == 3 {
                break;
            }
            peer_write
                .write_all(format!("{{\"id\":{id},\"ok\":true}}\n").as_bytes())
                .await
                .unwrap();
        }
    });
    let key = "v42:split:desktop";
    let session = V42ControlSession::from_stdio("split", key, read, write).await.unwrap();
    let adapter = divekit_devices::V42DeviceAdapter::new();
    adapter.attach_session_for_test(key, "split", Arc::new(session));
    let (rt, _, _) = DelayedDesktop::setup().await;
    rt.register_adapter(Arc::new(adapter));
    let mut record = rt.snapshot(&CatalogScope::default()).records.remove(0);
    record.key = key.into();
    record.kind = DeviceKind::V42Desktop;
    record.geometry.as_mut().unwrap().display_id = Some("1".into());
    record.aliases.clear();
    record.input_domains.clear();
    record.caps.supported = vec!["act".into()];
    record.caps.usable = vec!["act".into()];
    rt.upsert_record(record);
    let mut env = movement(&rt, "bad", None, 7., 3.);
    env.binding = rt.current_binding(key).unwrap();
    env.coordinate_mode = CoordinateMode::TargetPixels;
    let valid = env.steps[0].clone();
    for last in [
        ActionStep::MouseDown {
            x: None,
            y: None,
            button: MouseButton::Left,
        },
        ActionStep::Move { x: 64., y: 0. },
        ActionStep::Key {
            keys: vec![String::new()],
        },
        ActionStep::Click {
            x: 1.,
            y: 1.,
            button: MouseButton::Left,
            count: 1,
            modifiers: vec!["Ctrl".into()],
        },
    ] {
        env.steps = vec![valid.clone(), last];
        let receipt = rt.act(env.clone(), CancellationToken::new()).await.unwrap();
        assert_eq!(
            (receipt.delivery_status, receipt.completed_steps, writes.lock().len()),
            (DeliveryStatus::NotDispatched, 0, 0),
            "{receipt:?}"
        );
    }
    env.steps = vec![valid.clone()];
    let receipt = rt.act(env.clone(), CancellationToken::new()).await.unwrap();
    assert_eq!(receipt.delivery_status, DeliveryStatus::Accepted, "{receipt:?}");
    assert_eq!(writes.lock()[0]["op"], "move");
    assert_eq!(writes.lock()[0]["x"].as_f64(), Some(7.));
    env.steps.push(valid);
    env.call_id = "drop".into();
    let partial = rt.act(env.clone(), CancellationToken::new()).await.unwrap();
    assert_eq!(
        (partial.delivery_status, partial.completed_steps),
        (DeliveryStatus::Unknown, 1)
    );
    assert!(rt.act(env, CancellationToken::new()).await.unwrap().deduplicated);
    peer.await.unwrap();
    assert_eq!(writes.lock().len(), 3);
}

#[tokio::test]
async fn split_x_unavailable_ax() {
    let (rt, adapter, _) = DelayedDesktop::setup().await;
    let pipe = test_pipe("split-ex");
    let cancel = CancellationToken::new();
    let server = DeviceIpcServer::new(pipe.clone(), rt, cancel.clone()).spawn().unwrap();
    let client = DeviceIpcClient::new(pipe);

    let frame = client
        .observe_wire(
            LOCAL,
            ObserveOptions {
                include_accessibility: true,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    use divekit_contract::{AxNodeSummary, AxStatus, AxSummary};
    assert_eq!(frame.accessibility.status, AxStatus::Unavailable);
    let bounds = Rect {
        x: -60,
        y: -20,
        width: 7,
        height: 5,
    };
    let node = AxNodeSummary {
        role: "button".into(),
        node_ref: "save".into(),
        label: Some("Save".into()),
        value: None,
        states: vec![],
        bounds: Some(bounds),
        is_password: false,
    };
    for status in [
        AxStatus::Ok,
        AxStatus::Denied,
        AxStatus::TimedOut,
        AxStatus::WindowChanged,
    ] {
        *adapter.ax.lock() = Some(AxSummary {
            status,
            nodes: if status == AxStatus::Ok {
                vec![node.clone()]
            } else {
                vec![]
            },
            ..Default::default()
        });
        let frame = client
            .observe(
                LOCAL,
                ObserveOptions {
                    include_accessibility: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(frame.accessibility.status, status);
        if status == AxStatus::Ok {
            assert_eq!(frame.accessibility.nodes, [node.clone()]);
        } else {
            assert!(frame.accessibility.nodes.is_empty());
        }
    }
    assert_eq!(
        client
            .observe(LOCAL, ObserveOptions::default())
            .await
            .unwrap()
            .accessibility
            .status,
        AxStatus::NotRequested
    );
    cancel.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn tuning_ipc_numbered_reports_only_visible_painted_nodes() {
    use divekit_contract::{AxNodeSummary, AxStatus, AxSummary};
    use divekit_devices::model::ObserveOverlay;

    let (rt, adapter, _) = DelayedDesktop::setup().await;
    let cancel = CancellationToken::new();
    let pipe = test_pipe("numbered");
    let server = DeviceIpcServer::new(pipe.clone(), rt, cancel.clone()).spawn().unwrap();
    let client = DeviceIpcClient::new(pipe);
    // Desktop origin (-64, -20), local ROI (8, 0) => visible origin (-56, -20).
    let roi = Rect { x: 8, y: 0, width: 48, height: 32 };
    for (bounds, painted) in [
        (None, false),
        (Some(Rect { x: -64, y: -16, width: 8, height: 1 }), false),
        (Some(Rect { x: -50, y: -16, width: 1, height: 1 }), true),
    ] {
        // DelayedDesktop supplies nodes after its underlying adapter has encoded the frame.
        *adapter.ax.lock() = Some(AxSummary {
            status: AxStatus::Ok,
            nodes: vec![AxNodeSummary {
                node_ref: "save".into(),
                role: "button".into(),
                label: None,
                value: None,
                states: vec![],
                bounds,
                is_password: false,
            }],
            ..Default::default()
        });
        let frame = client
            .observe_wire(
                LOCAL,
                ObserveOptions {
                    roi: Some(roi),
                    ..Default::default()
                },
                Some(ObserveOverlay::Numbered),
            )
            .await
            .unwrap();
        assert_eq!(frame.accessibility.nodes.len(), 1);
        assert_eq!(frame.applied_overlay, painted.then_some(ObserveOverlay::Numbered));
        let image = divekit_frame::decode_rgba_image(&frame.bytes).unwrap();
        assert_eq!(image.dimensions(), (48, 32));
        assert_eq!(image.get_pixel(11, 6).0 == [246, 244, 239, 255], painted);
    }
    cancel.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn split_e_after_frame_tracks_action_rotation_without_reviving_old_ticket() {
    let (rt, adapter, fake) = DelayedDesktop::setup().await;
    let writer = capture(&rt).await.frame_ref;
    let mut env = movement(&rt, "rotate", Some(writer.clone()), 1., 2.);
    env.observe_after = true;
    adapter.rotate_on_action.store(true, Ordering::Release);
    let (receipt, after) = rt
        .act_with_frame(env, CancellationToken::new(), ActorOrigin::Agent)
        .await
        .unwrap();
    assert_eq!(fake.recorded().len(), 1);
    assert_eq!(
        receipt.delivery_status,
        DeliveryStatus::ExecutedWithEvidence,
        "{receipt:?}"
    );
    let after = after.unwrap();
    let mut expected = writer.binding.clone();
    expected.geometry_rev += 1;
    assert_eq!(rt.current_binding(LOCAL).unwrap(), expected);
    assert_eq!(after.frame_ref.binding, expected);
    assert_eq!(after.frame_ref.transform.rotation, 90);
    assert_eq!(receipt.evidence_ref.as_ref(), Some(&after.frame_ref));
    assert_eq!(png_pixel_dims(&after.bytes), Some((64, 32)));
    #[cfg(feature = "pixel-pipeline")]
    image::load_from_memory(&after.bytes).unwrap();
    let old = rt
        .act(
            movement(&rt, "pre-rotation", Some(writer), 1., 2.),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(old.delivery_status, DeliveryStatus::NotDispatched);
    assert_eq!(fake.recorded().len(), 1);
}

#[tokio::test]
async fn split_e_after_frame_negotiates_once_per_runtime_across_client_clones() {
    use divekit_devices::{DeviceIpcRequest, DeviceIpcResponse, DeviceIpcWireRequest, dispatch_oneshot};
    use divekit_local_ipc::{
        LocalListener, MAX_REQUEST, MAX_RESPONSE, receive_msgpack, send_msgpack,
    };
    let (old, _, old_fake) = DelayedDesktop::setup().await;
    let (new, _, new_fake) = DelayedDesktop::setup().await;
    let pipe = test_pipe("split-negotiate");
    let meta = divekit_contract::InstanceMetadata {
        pid: std::process::id(),
        nonce: old.runtime_instance(),
        protocol_version: divekit_devices::DEVICE_IPC_PROTOCOL_VERSION,
    };
    let mut listener = LocalListener::bind(pipe.clone(), &meta).unwrap();
    let runtimes = [old.clone(), new.clone()];
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        let mut actions = 0;
        while actions < 4 {
            let mut stream = listener.accept().await.unwrap();
            let wire: DeviceIpcWireRequest = receive_msgpack(&mut stream, MAX_REQUEST).await.unwrap();
            let generation = actions / 2;
            let label = match &wire.request {
                DeviceIpcRequest::Handshake { .. } => "hello",
                DeviceIpcRequest::Act { .. } => "act",
                DeviceIpcRequest::ActWithFrame { .. } => "frame",
                _ => panic!("unexpected request"),
            };
            requests.push(label);
            let mut response = dispatch_oneshot(
                wire.request,
                &runtimes[generation],
                &[],
                false,
                CancellationToken::new(),
            )
            .await;
            if let DeviceIpcResponse::HandshakeAck(ack) = &mut response {
                if generation == 0 {
                    ack.capabilities.retain(|s| s != "act.after_frame.v1");
                }
            } else {
                actions += 1;
            }
            send_msgpack(&mut stream, &response, MAX_RESPONSE).await.unwrap();
        }
        requests
    });
    let client = DeviceIpcClient::new(pipe);
    let other = client.clone();
    client.handshake("initial", vec![]).await.unwrap();
    for (runtime, pixels) in [(&old, false), (&new, true)] {
        let writer = capture(runtime).await.frame_ref;
        for (id, caller) in [("first", &other), ("second", &client)] {
            let mut env = movement(runtime, id, Some(writer.clone()), 1., 2.);
            env.observe_after = true;
            let (receipt, after) = caller.act_with_frame(env, ActorOrigin::Agent).await.unwrap();
            assert_eq!(receipt.delivery_status, DeliveryStatus::ExecutedWithEvidence);
            assert_eq!(after.is_some(), pixels);
        }
    }
    assert_eq!(
        server.await.unwrap(),
        ["hello", "act", "act", "hello", "frame", "frame"]
    );
    assert_eq!((old_fake.recorded().len(), new_fake.recorded().len()), (2, 2));
}

#[tokio::test]
async fn split_e_after_frame_leader_only_old_ipc_and_stale_failure() {
    let (rt, adapter, fake) = DelayedDesktop::setup().await;
    let pipe = test_pipe("split-e");
    let cancel = CancellationToken::new();
    let server = DeviceIpcServer::new(pipe.clone(), rt.clone(), cancel.clone())
        .spawn()
        .unwrap();
    let client = DeviceIpcClient::new(pipe);
    let ack = client
        .handshake("after", vec!["act.after_frame.v1".into()])
        .await
        .unwrap();
    assert!(ack.capabilities.iter().any(|s| s == "act.after_frame.v1"));
    let writer = capture(&rt).await.frame_ref;
    let mut env = movement(&rt, "off", Some(writer.clone()), 1., 2.);
    let (receipt, after) = client.act_with_frame(env.clone(), ActorOrigin::Agent).await.unwrap();
    assert_eq!(receipt.delivery_status, DeliveryStatus::Accepted);
    assert!(after.is_none());
    assert_eq!(rt.latest_writer_observation_id(LOCAL), writer.observation_id);
    env.call_id = "on".into();
    env.observe_after = true;
    let (receipt, after) = client.act_with_frame(env.clone(), ActorOrigin::Agent).await.unwrap();
    let after = after.unwrap();
    assert_eq!(receipt.delivery_status, DeliveryStatus::ExecutedWithEvidence);
    assert_eq!(receipt.evidence_ref.as_ref(), Some(&after.frame_ref));
    assert_eq!(png_pixel_dims(&after.bytes), Some((64, 32)));
    assert_eq!(after.frame_ref.observation_id, writer.observation_id + 1);
    let (again, pixels) = client.act_with_frame(env.clone(), ActorOrigin::Agent).await.unwrap();
    assert!(again.deduplicated && pixels.is_none());
    assert_eq!(again.evidence_ref, receipt.evidence_ref);
    assert_eq!(fake.recorded().len(), 2);
    env.call_id = "old-ipc".into();
    let legacy = client.act(env.clone()).await.unwrap();
    assert_eq!(legacy.evidence_ref.unwrap().observation_id, writer.observation_id + 2);
    env.call_id = "direct".into();
    let (_, direct) = rt
        .act_with_frame(env.clone(), CancellationToken::new(), ActorOrigin::Agent)
        .await
        .unwrap();
    let direct = direct.unwrap();
    let weak = Arc::downgrade(&direct.bytes);
    adapter.source_seq.store(direct.frame_ref.source_seq, Ordering::Release);
    drop(direct);
    assert!(weak.upgrade().is_none(), "ledger must not retain encoded pixels");
    let committed = rt.latest_writer_observation_id(LOCAL);
    for (id, reason) in [("stale", "stale_post_action_frame"), ("fail", "capture failed")] {
        adapter.fail.store(id == "fail", Ordering::Release);
        env.call_id = id.into();
        let (receipt, after) = client.act_with_frame(env.clone(), ActorOrigin::Agent).await.unwrap();
        assert_eq!(receipt.delivery_status, DeliveryStatus::Accepted);
        assert!(receipt.observe_after_error.unwrap().contains(reason));
        assert!(after.is_none() && receipt.evidence_ref.is_none());
        assert!(client.act(env.clone()).await.unwrap().deduplicated);
    }
    assert_eq!(rt.latest_writer_observation_id(LOCAL), committed);
    assert_eq!(fake.recorded().len(), 6);
    cancel.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn split_b_batch_capability_modifier_pair_and_cold_preview() {
    let rt = DeviceRuntime::new_in_memory();
    let fake = Arc::new(FakeDesktop::new());
    rt.register_adapter(Arc::new(LocalDesktopAdapter::new(fake.clone())));
    rt.refresh_all(CancellationToken::new()).await;
    let valid = ActionStep::Move { x: 210., y: 420. };
    let panel = local_input(&rt, "panel", "cold", valid.clone());
    let panel_receipt = rt
        .act_with_origin(panel, CancellationToken::new(), ActorOrigin::Human)
        .await
        .unwrap();
    assert_eq!(panel_receipt.delivery_status, DeliveryStatus::Accepted);
    assert!(matches!(fake.recorded().as_slice(), [Primitive::Move { point }] if point.x == 0.21 && point.y == 0.42));
    assert_eq!(rt.latest_writer_observation_id(LOCAL), 0);
    let frame = capture(&rt).await.frame_ref;
    for last in [
        ActionStep::Click {
            x: 1.,
            y: 1.,
            modifiers: vec!["bogus-modifier".into()],
            count: 1,
            button: MouseButton::Left,
        },
        ActionStep::MouseUp {
            x: Some(1.),
            y: None,
            button: MouseButton::Left,
        },
        ActionStep::Scroll {
            x: Some(5.),
            y: Some(4.),
            delta_x: f64::NAN,
            delta_y: 1.,
        },
        ActionStep::Drag {
            start_x: 10.,
            start_y: 20.,
            end_x: 1280.,
            end_y: 0.,
            button: MouseButton::Left,
            duration_ms: None,
            steps: None,
        },
        ActionStep::Wake,
    ] {
        let mut request = movement(&rt, "invalid", Some(frame.clone()), 7., 4.);
        request.steps.push(last);
        let rejected = rt.act(request, CancellationToken::new()).await.unwrap();
        assert_eq!(
            (rejected.delivery_status, rejected.completed_steps),
            (DeliveryStatus::NotDispatched, 0),
            "{rejected:?}"
        );
        assert_eq!(fake.recorded().len(), 1);
    }
    let mut rec = rt.snapshot(&CatalogScope::default()).records.remove(0);
    rec.caps.usable.retain(|c| c != "input");
    rt.upsert_record(rec.clone());
    let mut request = movement(&rt, "invalid", Some(frame), 7., 4.);
    request.steps.push(ActionStep::Key { keys: vec!["a".into()] });
    let rejected = rt.act(request.clone(), CancellationToken::new()).await.unwrap();
    assert_eq!(rejected.delivery_status, DeliveryStatus::NotDispatched);
    assert_eq!(fake.recorded().len(), 1);
    rec.caps.usable.push("input".into());
    rt.upsert_record(rec);
    assert_eq!(
        rt.act(request, CancellationToken::new()).await.unwrap().completed_steps,
        2
    );
    assert_eq!(fake.recorded().len(), 3);
    let mut keys = movement(&rt, "key-without-frame", None, 0., 0.);
    keys.steps = vec![ActionStep::Key { keys: vec!["b".into()] }];
    assert_eq!(rt.act(keys, CancellationToken::new()).await.unwrap().completed_steps, 1);
    assert_eq!(fake.recorded().len(), 4);
}

#[tokio::test]
async fn split_r_unwrapped_runtime_refuses_before_reservation_or_dispatch() {
    let (rt, _, fake) = DelayedDesktop::setup().await;
    let frame = capture(&rt).await.frame_ref;
    let lease = rt.claim(&[LOCAL.into()], "split", false).unwrap();
    let mut request = movement(&rt, "unwrapped", Some(frame), 0., 0.);
    request.lease_id = Some(lease.lease_id);
    request.lease_epoch = lease.epoch;
    let Ok(unwrapped) = Arc::try_unwrap(rt) else {
        panic!("unexpected runtime owner");
    };
    assert!(matches!(
        unwrapped.act(request, CancellationToken::new()).await,
        Err(DeviceError::Cancelled { .. })
    ));
    assert!(matches!(
        unwrapped.release_lease(lease.lease_id).await,
        Err(DeviceError::Cancelled { .. })
    ));
    assert!(fake.recorded().is_empty());
}
