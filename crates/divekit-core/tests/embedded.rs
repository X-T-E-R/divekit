use divekit_core::*;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};

struct Receiver {
    geometry: Mutex<TargetGeometry>,
    pixels: Mutex<Vec<Arc<[u8]>>>,
    next: AtomicU64,
    delay: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    writes: Mutex<Vec<ActionStep>>,
    held: Mutex<BTreeMap<String, String>>,
    released: Mutex<Vec<String>>,
    pressed: Notify,
    fail_release: AtomicBool,
    stale: AtomicBool,
}

fn geometry() -> TargetGeometry {
    TargetGeometry {
        rev: 1,
        source_px: (16, 8),
        logical_px: (16, 8),
        origin_px: (-16, 0),
        crop: None,
        content_rect: Rect {
            x: 0,
            y: 0,
            width: 16,
            height: 8,
        },
        rotation: 0,
        dpi: 96.,
        display_id: Some("panel".into()),
    }
}

impl Receiver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            geometry: Mutex::new(geometry()),
            pixels: Mutex::default(),
            next: AtomicU64::new(0),
            delay: Mutex::default(),
            writes: Mutex::default(),
            held: Mutex::default(),
            released: Mutex::default(),
            pressed: Notify::new(),
            fail_release: AtomicBool::new(false),
            stale: AtomicBool::new(false),
        })
    }
    fn attach(
        self: &Arc<Self>,
        owner: &str,
        arbiter: Arc<UnifiedDomainArbiter>,
    ) -> Arc<Session<Self>> {
        Arc::new(Session::attach(
            self.clone(),
            arbiter,
            PhysicalDomainKey::Opaque("station".into()),
            "panel",
            owner,
            Some(self.geometry.lock().clone()),
            0,
        ))
    }
}

impl Host for Receiver {
    fn capabilities(&self) -> CapabilityState {
        CapabilityState {
            usable: vec!["input".into(), "observe".into()],
            ..Default::default()
        }
    }
    async fn capture(
        &self,
        opts: &ObserveOptions,
        _: CancellationToken,
    ) -> Result<AdapterObserveOutput, DeviceError> {
        let id = self.next.fetch_add(1, Ordering::SeqCst) + 1;
        let geometry = self.geometry.lock().clone();
        let gate = self.delay.lock().take();
        if let Some((tx, rx)) = gate {
            tx.send(()).unwrap();
            rx.await.unwrap();
        }
        let (width, height) = opts.max_size.unwrap_or(geometry.source_px);
        let bytes: Arc<[u8]> = vec![id as u8; (width * height * 4) as usize].into();
        self.pixels.lock().push(bytes.clone());
        Ok(AdapterObserveOutput {
            remote: None,
            observation_id: if opts.passive { 0 } else { id },
            source_seq: if self.stale.load(Ordering::SeqCst) {
                1
            } else {
                id
            },
            captured_at_ms: now_unix_ms(),
            encoding: FrameEncoding::RgbaRaw,
            width,
            height,
            bytes,
            geometry,
            pointer: None,
            active_window_title: None,
            crop_applied: opts.roi,
            accessibility: AxSummary::default(),
        })
    }
    fn preflight(&self, steps: &[ActionStep]) -> Result<(), DeviceError> {
        if steps
            .iter()
            .any(|s| !matches!(s, ActionStep::Move { .. } | ActionStep::KeyDown { .. } | ActionStep::Drag { .. } | ActionStep::Scroll { .. }) && s.ref_id().is_none())
        {
            return Err(DeviceError::UnsupportedCapability {
                capability: "unsupported native step".into(),
            });
        }
        Ok(())
    }
    async fn execute_with_refs(
        &self,
        geometry: &TargetGeometry,
        steps: &[ActionStep],
        fence: &WriteFence,
        cancel: CancellationToken,
    ) -> AdapterStepOutcome {
        assert!(fence.verify_live().is_ok());
        let mut resolved = steps.to_vec();
        for step in &mut resolved {
            if let Some(id) = step.ref_id() {
                let Ok(x) = id.parse::<u32>() else {
                    return AdapterStepOutcome::rejected("stale_ref", id);
                };
                *step = movement(x as f64, 0.);
            }
        }
        self.execute(geometry, &resolved, fence, cancel).await
    }
    async fn execute(
        &self,
        _: &TargetGeometry,
        steps: &[ActionStep],
        fence: &WriteFence,
        cancel: CancellationToken,
    ) -> AdapterStepOutcome {
        for (index, step) in steps.iter().enumerate() {
            if cancel.is_cancelled() || fence.verify_live().is_err() {
                return AdapterStepOutcome::FailedBeforeDispatch {
                    completed_steps: index,
                    error_code: "cancelled".into(),
                    error_message: "revoked".into(),
                };
            }
            self.writes.lock().push(step.clone());
            if let ActionStep::KeyDown { key } = step {
                self.held.lock().insert(key.clone(), fence.owner_id.clone());
                self.pressed.notify_one();
                cancel.cancelled().await;
            }
        }
        AdapterStepOutcome::Executed {
            completed_steps: steps.len(),
        }
    }
    async fn release_inputs_for_owner(&self, owner: &str) -> Result<(), DeviceError> {
        self.released.lock().push(owner.into());
        if self.fail_release.load(Ordering::SeqCst) {
            return Err(DeviceError::AdapterFailure {
                message: "busy".into(),
            });
        }
        self.held.lock().retain(|_, held_by| held_by != owner);
        Ok(())
    }
}

fn movement(x: f64, y: f64) -> ActionStep {
    ActionStep::Move { x, y }
}
fn action(call: &str, steps: Vec<ActionStep>) -> Action {
    Action::new(call, CoordinateMode::ImagePixels, steps)
}
fn target(call: &str) -> Action {
    Action::new(call, CoordinateMode::TargetPixels, vec![movement(1., 2.)])
}
fn cancel() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test]
async fn split_issued_crop_native_receipt_dedup_and_post_frame() {
    let host = Receiver::new();
    let s = host.attach("a", Arc::default());
    let shot = s
        .observe(
            ObserveOptions {
                roi: Some(Rect {
                    x: 4,
                    y: 2,
                    width: 8,
                    height: 4,
                }),
                max_size: Some((4, 2)),
                ..Default::default()
            },
            cancel(),
        )
        .await
        .unwrap();
    let a = action("click", vec![movement(0., 0.), movement(3., 1.)]);
    let (receipt, after) = s.act(&shot, a.clone(), cancel()).await.unwrap();
    assert_eq!(
        receipt.delivery_status,
        DeliveryStatus::ExecutedWithEvidence
    );
    assert_eq!(receipt.completed_steps, 2);
    let after = after.unwrap();
    assert_eq!(receipt.evidence_ref.as_ref(), Some(&after.frame_ref));
    assert!(Arc::ptr_eq(&after.bytes, &host.pixels.lock()[1]));
    assert_eq!(after.bytes[0], 2);
    let (replay, pixels) = s.act(&shot, a, cancel()).await.unwrap();
    assert!(replay.deduplicated && pixels.is_none());
    assert_eq!(replay.evidence_ref, receipt.evidence_ref);
    assert!(matches!(
        s.act(&shot, action("click", vec![movement(1., 1.)]), cancel())
            .await,
        Err(DeviceError::CallIdPayloadMismatch { .. })
    ));
    assert_eq!(host.next.load(Ordering::SeqCst), 2);
    assert_eq!(*host.writes.lock(), [movement(4., 2.), movement(11., 5.)]);
}

#[tokio::test]
async fn split_wrong_binding_passive_outside_roi_and_whole_batch_rejected() {
    let host = Receiver::new();
    let arbiter = Arc::default();
    let s = host.attach("a", Arc::clone(&arbiter));
    let other = host.attach("b", arbiter);
    let shot = s.observe(Default::default(), cancel()).await.unwrap();
    let preview = s.preview(Default::default(), cancel()).await.unwrap();
    let request = action("refused", vec![movement(1., 1.)]);
    let mut forged = shot.frame_ref.clone();
    forged.transform.crop_bounds = Some(Rect {
        x: 1,
        y: 0,
        width: 15,
        height: 8,
    });
    for (receipt, _) in [
        other.act(&shot, request.clone(), cancel()).await.unwrap(),
        s.act_ref(&preview.frame_ref, request.clone(), cancel())
            .await
            .unwrap(),
        s.act_ref(&forged, request.clone(), cancel()).await.unwrap(),
        s.act_target(request.clone(), cancel()).await.unwrap(),
        s.act(
            &shot,
            action("bad", vec![movement(1., 1.), movement(16., 7.)]),
            cancel(),
        )
        .await
        .unwrap(),
        s.act(
            &shot,
            action("unsupported", vec![movement(1., 1.), ActionStep::Wake]),
            cancel(),
        )
        .await
        .unwrap(),
    ] {
        assert_eq!(receipt.delivery_status, DeliveryStatus::NotDispatched);
        assert_eq!(receipt.completed_steps, 0);
    }
    assert!(
        s.observe(
            ObserveOptions {
                roi: Some(Rect {
                    x: 15,
                    y: 1,
                    width: 2,
                    height: 2
                }),
                ..Default::default()
            },
            cancel()
        )
        .await
        .is_err()
    );
    assert!(host.writes.lock().is_empty());
    assert_eq!(
        s.act(&shot, request, cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert_eq!(*host.writes.lock(), [movement(1., 1.)]);
}

#[tokio::test]
async fn split_late_frame_cannot_revert_geometry_or_issue_writer() {
    let host = Receiver::new();
    let s = host.attach("a", Arc::default());
    let old = s.observe(Default::default(), cancel()).await.unwrap();
    let (tx, started) = oneshot::channel();
    let (release, rx) = oneshot::channel();
    *host.delay.lock() = Some((tx, rx));
    let slow = Arc::clone(&s);
    let delayed = tokio::spawn(async move { slow.observe(Default::default(), cancel()).await });
    started.await.unwrap();
    host.geometry.lock().display_id = Some("replacement".into());
    let new = s.observe(Default::default(), cancel()).await.unwrap();
    assert_eq!(
        new.frame_ref.binding.geometry_rev,
        old.frame_ref.binding.geometry_rev + 1
    );
    release.send(()).unwrap();
    assert!(matches!(
        delayed.await.unwrap(),
        Err(DeviceError::StaleObservation { .. })
    ));
    assert_eq!(
        s.act(&old, target("old"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        0
    );
    assert_eq!(
        s.act(&new, target("new"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert_eq!(*host.writes.lock(), [movement(1., 2.)]);
}

#[tokio::test]
async fn split_no_device_cap_or_screenshot_requirement_and_stale_after() {
    let host = Receiver::new();
    let s = host.attach("a", Arc::default());
    let mut many = target("many");
    many.steps = vec![movement(15., 7.); 129];
    many.observe_after = false;
    assert_eq!(
        s.act_target(many, cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        129
    );
    assert_eq!(host.next.load(Ordering::SeqCst), 0);
    assert_eq!(*host.writes.lock(), vec![movement(15., 7.); 129]);
    s.observe(Default::default(), cancel()).await.unwrap();
    host.stale.store(true, Ordering::SeqCst);
    let (receipt, after) = s.act_target(target("stale"), cancel()).await.unwrap();
    assert_eq!(receipt.delivery_status, DeliveryStatus::Accepted);
    assert!(
        receipt
            .observe_after_error
            .unwrap()
            .contains("stale_post_action_frame")
    );
    assert!(after.is_none());
}

#[tokio::test]
async fn split_owner_stop_revokes_inflight_suffix_and_preserves_foreign_keys() {
    let host = Receiver::new();
    host.held.lock().insert("Alt".into(), "panel".into());
    let s = host.attach("writer", Arc::default());
    let writer = Arc::clone(&s);
    let mut req = target("hold");
    req.steps
        .insert(0, ActionStep::KeyDown { key: "Ctrl".into() });
    let replay = req.clone();
    let task = tokio::spawn(async move { writer.act_target(req, cancel()).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(2), host.pressed.notified())
        .await
        .unwrap();
    assert_eq!(host.held.lock().get("Ctrl").unwrap(), "writer");
    s.emergency_stop("hotkey").await.unwrap();
    let (receipt, _) = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.completed_steps, 1);
    assert_eq!(receipt.delivery_status, DeliveryStatus::Unknown);
    assert!(s.act_target(replay, cancel()).await.unwrap().0.deduplicated);
    assert_eq!(
        s.act_target(target("stopped"), cancel())
            .await
            .unwrap()
            .0
            .delivery_status,
        DeliveryStatus::NotDispatched
    );
    assert_eq!(host.writes.lock().len(), 1);
    assert_eq!(
        *host.held.lock(),
        BTreeMap::from([("Alt".into(), "panel".into())])
    );
    assert_eq!(*host.released.lock(), ["writer"]);
}

#[tokio::test]
async fn split_failed_release_quarantines_until_host_confirms() {
    let host = Receiver::new();
    let s = host.attach("a", Arc::default());
    host.fail_release.store(true, Ordering::SeqCst);
    assert!(
        s.act_target(target("a"), cancel())
            .await
            .unwrap()
            .0
            .cleanup_unconfirmed
            .is_some()
    );
    assert_eq!(
        s.act_target(target("b"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        0
    );
    assert_eq!(host.writes.lock().len(), 1);
    host.fail_release.store(false, Ordering::SeqCst);
    s.release_inputs().await.unwrap();
    assert_eq!(
        s.act_target(target("b"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert_eq!(host.writes.lock().len(), 2);
}

#[tokio::test]
async fn fusion_scroll_and_drag_keep_wire_intent_through_dispatch_and_dedup() {
    use serde_json::{from_value, json, to_value};
    let host = Receiver::new();
    let session = host.attach("a", Arc::default());
    let run = |id, mode, value| {
        session.act_target(
            Action::new_direct(id, mode, vec![from_value(value).unwrap()]),
            cancel(),
        )
    };
    let scroll = json!({"kind":"scroll", "delta_x":0., "delta_y":-7.});
    let current: ActionStep = from_value(scroll.clone()).unwrap();
    assert_eq!(to_value(&current).unwrap(), scroll);
    assert_eq!(
        run("here", CoordinateMode::ImagePixels, scroll.clone())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert_eq!(
        run("delta", CoordinateMode::TargetPixels, scroll)
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    let point = json!({"kind":"scroll", "deltaY":-7., "x":0., "y":0.});
    assert!(matches!(
        run("delta", CoordinateMode::TargetPixels, point.clone()).await,
        Err(DeviceError::CallIdPayloadMismatch { .. })
    ));
    assert_eq!(
        run("there", CoordinateMode::TargetPixels, point)
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    let half = json!({"kind":"scroll", "deltaY":3., "y":0.});
    assert_eq!(
        run("half", CoordinateMode::TargetPixels, half)
            .await
            .unwrap()
            .0
            .error_code
            .as_deref(),
        Some("invalid_input")
    );
    let mut drag = json!({"kind":"drag", "start_x":1., "start_y":2., "end_x":8., "end_y":7., "button":"left", "duration_ms":null});
    assert_eq!(
        to_value(from_value::<ActionStep>(drag.clone()).unwrap()).unwrap(),
        drag
    );
    drag["steps"] = json!(37);
    assert_eq!(
        run("drag", CoordinateMode::TargetPixels, drag.clone())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert!(
        run("drag", CoordinateMode::TargetPixels, drag.clone())
            .await
            .unwrap()
            .0
            .deduplicated
    );
    drag["steps"] = json!(36);
    assert!(matches!(
        run("drag", CoordinateMode::TargetPixels, drag).await,
        Err(DeviceError::CallIdPayloadMismatch { .. })
    ));
    let writes = host.writes.lock();
    assert_eq!(writes.len(), 4);
    assert_eq!(writes[0], current);
    assert_eq!(to_value(&writes[2]).unwrap()["x"], 0.);
    assert_eq!(to_value(&writes[3]).unwrap()["steps"], 37);
    assert!(host.pixels.lock().is_empty());
}

#[test]
fn tuning_defaults_and_no_runtime() {
    assert!(divekit_screen_wire::ScreenControlPolicy::default().last_actor_wins);
    assert!(divekit_contract::ControlPolicy::default().last_actor_wins);
    let host = Receiver::new();
    let session = host.attach("a", Arc::default());
    let req = Action::new_direct(
        "runtime",
        CoordinateMode::TargetPixels,
        vec![movement(1., 1.)],
    );
    let err = std::pin::pin!(session.act_target(req.clone(), cancel()))
        .as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
    assert!(
        matches!(err, std::task::Poll::Ready(Err(e)) if e.to_string().contains("Tokio runtime"))
    );
    assert!(host.writes.lock().is_empty());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert_eq!(
        rt.block_on(session.act_target(req, cancel()))
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert!(host.pixels.lock().is_empty());
}

#[tokio::test]
async fn tuning_geometry_aba_inflight_and_direct() {
    let host = Receiver::new();
    let s = host.attach("a", Arc::default());
    let shot = s.observe(Default::default(), cancel()).await.unwrap();
    let mut next = geometry();
    next.rev = 99;
    assert_eq!(s.update_geometry(next.clone()), shot.frame_ref.binding);
    let req = |id| Action::new_direct(id, CoordinateMode::TargetPixels, vec![movement(2., 3.)]);
    assert_eq!(
        s.act(&shot, req("still-live"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    next.origin_px.0 += 1;
    let new = s.update_geometry(next.clone());
    assert!(new.connection_generation > shot.frame_ref.binding.connection_generation);
    assert_eq!(
        s.act(&shot, req("old"), cancel())
            .await
            .unwrap()
            .0
            .error_code
            .as_deref(),
        Some("stale_observation")
    );
    *host.geometry.lock() = next;
    let fresh = s.observe(Default::default(), cancel()).await.unwrap();
    let (tx, started) = oneshot::channel();
    let (release, rx) = oneshot::channel();
    *host.delay.lock() = Some((tx, rx));
    let slow = Arc::clone(&s);
    let delayed = tokio::spawn(async move { slow.observe(Default::default(), cancel()).await });
    started.await.unwrap();
    s.invalidate_target();
    release.send(()).unwrap();
    assert!(matches!(
        delayed.await.unwrap(),
        Err(DeviceError::StaleObservation { .. })
    ));
    assert_eq!(
        s.act(&fresh, req("rebuilt"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        0
    );
    assert_eq!(
        s.act_target(req("direct"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert_eq!(host.writes.lock().len(), 2);
    assert_eq!(host.next.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn tuning_raw_refs_and_split_history() {
    let host = Receiver::new();
    let attach = |refs, receipts| {
        Session::attach_with_capacity(
            host.clone(),
            Arc::default(),
            PhysicalDomainKey::Local,
            "panel",
            "a",
            Some(geometry()),
            SessionCapacity {
                capacity: 1,
                frame_refs: refs,
                receipts,
            },
        )
    };
    let s = attach(None, Some(2));
    let first = s.observe(Default::default(), cancel()).await.unwrap();
    let step = |id: &str, text: &str| ActionStep::TypeRef {
        ref_id: id.into(),
        text: text.into(),
        submit: false,
    };
    let action = |steps| Action::new_direct("r", CoordinateMode::TargetPixels, steps);
    let a = action(vec![step("2", "xyz")]);
    assert_eq!(
        s.act(&first, a.clone(), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    s.observe(Default::default(), cancel()).await.unwrap();
    assert_eq!(
        s.act(&first, target("old"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        0
    );
    assert_eq!(
        s.act_target(target("other"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        1
    );
    assert!(s.act(&first, a, cancel()).await.unwrap().0.deduplicated);
    for changed in [
        step("02", "xyz"),
        step("2", "abc"),
        ActionStep::ClickRef {
            ref_id: "2".into(),
            button: divekit_contract::MouseButton::Left,
            count: 1,
            modifiers: vec![],
        },
    ] {
        assert!(matches!(
            s.act(&first, action(vec![changed]), cancel()).await,
            Err(DeviceError::CallIdPayloadMismatch { .. })
        ));
    }
    assert_eq!(*host.writes.lock(), [movement(2., 0.), movement(1., 2.)]);
    let s = attach(Some(0), Some(0));
    let shot = s.observe(Default::default(), cancel()).await.unwrap();
    assert_eq!(
        s.act(&shot, target("x"), cancel())
            .await
            .unwrap()
            .0
            .completed_steps,
        0
    );
    for _ in 0..2 {
        assert_eq!(
            s.act_target(action(vec![step("3", "")]), cancel())
                .await
                .unwrap()
                .0
                .completed_steps,
            1
        );
    }
    assert_eq!(host.writes.lock().len(), 4);
}
