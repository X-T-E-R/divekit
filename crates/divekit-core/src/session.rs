use crate::{
    ActionEnvelope, ActionReceipt, ActionStep, ActorOrigin, AdapterObserveOutput,
    AdapterStepOutcome, Binding, CancellationToken, CapabilityState, CoordinateMode, DeviceError,
    DomainArbiter, FrameRef, ObserveOptions, ObservedFrame, PhysicalDomainKey, Rect,
    TargetGeometry, UnifiedDomainArbiter, WriteFence,
    capture::{CaptureHistory, EvidenceBaseline, GeometrySignature},
    execution::{ActionKernel, ActionTarget, Dispatch, TargetView},
};
use parking_lot::Mutex;
use std::{marker::PhantomData, ops::Deref, sync::Arc};
use uuid::Uuid;

/// A host already attached to one native surface. No discovery or connection lifecycle.
pub trait Host: Send + Sync + 'static {
    /// Capture the delivered raster and its actual source geometry and crop. Active
    /// captures must carry a nonzero writer ID. Passive captures never change focus.
    fn capture(
        &self,
        options: &ObserveOptions,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<AdapterObserveOutput, DeviceError>> + Send;
    fn capabilities(&self) -> CapabilityState;
    /// Validate all native actions, including unsupported combinations, without I/O.
    fn preflight(&self, steps: &[ActionStep]) -> Result<(), DeviceError>;
    /// Steps are in content-local native pixels. Under the input lock, verify the
    /// geometry, cancellation and fence before every write. Report actual delivery
    /// and the completed prefix, never just admission to an asynchronous queue.
    fn execute(
        &self,
        geometry: &TargetGeometry,
        steps: &[ActionStep],
        fence: &WriteFence,
        cancel: CancellationToken,
    ) -> impl Future<Output = AdapterStepOutcome> + Send;
    /// Called instead of `execute` for a batch containing refs, after dedup and
    /// lease acquisition. Check all refs before writing, then resolve each live
    /// object at its write point. Non-ref steps already use content-local pixels.
    fn execute_with_refs(
        &self,
        _geometry: &TargetGeometry,
        _steps: &[ActionStep],
        _fence: &WriteFence,
        _cancel: CancellationToken,
    ) -> impl Future<Output = AdapterStepOutcome> + Send {
        std::future::ready(AdapterStepOutcome::rejected(
            "unsupported_capability",
            "host does not resolve semantic references",
        ))
    }
    /// Release only inputs held by this owner, in place, under the same input lock.
    fn release_inputs_for_owner(
        &self,
        owner: &str,
    ) -> impl Future<Output = Result<(), DeviceError>> + Send;
}

#[derive(Debug, Clone)]
pub enum Active {}
#[derive(Debug, Clone)]
pub enum Passive {}

#[derive(Debug, Clone)]
pub struct Shot<Mode>(ObservedFrame, PhantomData<Mode>);

impl<Mode> Deref for Shot<Mode> {
    type Target = ObservedFrame;
    fn deref(&self) -> &ObservedFrame {
        &self.0
    }
}

/// A call ID identifies one payload per owner. Replaying it never retains or retransmits pixels.
#[derive(Clone, Debug)]
pub struct Action {
    pub call_id: String,
    pub coordinate_mode: CoordinateMode,
    pub steps: Vec<ActionStep>,
    pub observe_after: bool,
    pub override_human_takeover: Option<bool>,
}

impl Action {
    /// Direct target input, without pre- or post-capture.
    pub fn new_direct(
        call_id: impl Into<String>,
        coordinate_mode: CoordinateMode,
        steps: Vec<ActionStep>,
    ) -> Self {
        Self {
            observe_after: false,
            ..Self::new(call_id, coordinate_mode, steps)
        }
    }

    pub fn new(
        call_id: impl Into<String>,
        coordinate_mode: CoordinateMode,
        steps: Vec<ActionStep>,
    ) -> Self {
        Self {
            call_id: call_id.into(),
            coordinate_mode,
            steps,
            observe_after: true,
            override_human_takeover: None,
        }
    }
}

/// Each override inherits `capacity` when absent (legacy 0 = unlimited).
/// Some(0) disables retention; positive values bound the respective history.
#[derive(Clone, Copy, Default, Debug)]
pub struct SessionCapacity {
    pub capacity: usize,
    pub frame_refs: Option<usize>,
    pub receipts: Option<usize>,
}

struct State {
    generation: u64,
    invalidated: CancellationToken,
    geometry: Option<TargetGeometry>,
    captures: CaptureHistory,
    next_capture: u64,
    pending_release: Option<u64>,
}

struct Attached<H> {
    host: Arc<H>,
    key: String,
    owner: String,
    domain: PhysicalDomainKey,
    capacity: Option<usize>,
    kernel: ActionKernel,
    state: Mutex<State>,
}

/// One attachment is one generation. Reattaching creates a new runtime identity;
/// use the same arbiter across sessions addressing the same physical domain.
pub struct Session<H>(Arc<Attached<H>>);

pub type ActResult = Result<(ActionReceipt, Option<Shot<Active>>), DeviceError>;

impl<H: Host> Session<H> {
    /// Provide the live geometry to permit explicit full-target writes before the
    /// first capture. `capacity` bounds issued references and receipts (0 = unlimited).
    pub fn attach(
        host: Arc<H>,
        arbiter: Arc<UnifiedDomainArbiter>,
        domain: PhysicalDomainKey,
        key: impl Into<String>,
        owner: impl Into<String>,
        geometry: Option<TargetGeometry>,
        capacity: usize,
    ) -> Self {
        Self::attach_with_capacity(
            host,
            arbiter,
            domain,
            key,
            owner,
            geometry,
            SessionCapacity {
                capacity,
                ..Default::default()
            },
        )
    }

    pub fn attach_with_capacity(
        host: Arc<H>,
        arbiter: Arc<UnifiedDomainArbiter>,
        domain: PhysicalDomainKey,
        key: impl Into<String>,
        owner: impl Into<String>,
        mut geometry: Option<TargetGeometry>,
        limits: SessionCapacity,
    ) -> Self {
        let inherited = (limits.capacity != 0).then_some(limits.capacity);
        if let Some(g) = &mut geometry {
            g.rev = g.rev.max(1);
        }
        Self(Arc::new(Attached {
            host,
            domain,
            key: key.into(),
            owner: owner.into(),
            capacity: limits.frame_refs.or(inherited),
            kernel: ActionKernel::with_receipt_limit(
                Uuid::new_v4(),
                arbiter,
                limits.receipts.or(inherited),
            ),
            state: Mutex::new(State {
                generation: 1,
                invalidated: CancellationToken::new(),
                geometry,
                captures: CaptureHistory::default(),
                next_capture: 0,
                pending_release: None,
            }),
        }))
    }

    /// Ignore encoder-only changes (including a caller's revision counter).
    pub fn update_geometry(&self, geometry: TargetGeometry) -> Binding {
        self.advance_target(Some(geometry))
    }

    /// Recreated surface, graphics session switch or migration, even at identical
    /// dimensions. Retain live geometry for direct input; revoke old frame tickets.
    pub fn invalidate_target(&self) -> Binding {
        self.advance_target(None)
    }

    fn advance_target(&self, geometry: Option<TargetGeometry>) -> Binding {
        let mut state = self.0.state.lock();
        if let Some(mut next) = geometry {
            if state
                .geometry
                .as_ref()
                .is_some_and(|g| GeometrySignature::matches(g, &next))
            {
                return self.0.binding(&state);
            }
            next.rev = state
                .geometry
                .as_ref()
                .map_or(1, |g| g.rev.saturating_add(1));
            state.geometry = Some(next);
        }
        state.generation += 1;
        state.captures = CaptureHistory::default();
        state.invalidated.cancel();
        state.invalidated = CancellationToken::new();
        self.0.binding(&state)
    }

    pub async fn observe(
        &self,
        options: ObserveOptions,
        cancel: CancellationToken,
    ) -> Result<Shot<Active>, DeviceError> {
        if options.passive {
            return Err(DeviceError::InvalidRequest {
                message: "use preview for passive captures".into(),
            });
        }
        self.0
            .capture(options, cancel, None)
            .await
            .map(|f| Shot(f, PhantomData))
    }

    pub async fn preview(
        &self,
        mut options: ObserveOptions,
        cancel: CancellationToken,
    ) -> Result<Shot<Passive>, DeviceError> {
        options.passive = true;
        self.0
            .capture(options, cancel, None)
            .await
            .map(|f| Shot(f, PhantomData))
    }

    pub async fn act(
        &self,
        shot: &Shot<Active>,
        action: Action,
        cancel: CancellationToken,
    ) -> ActResult {
        self.act_ref(&shot.frame_ref, action, cancel).await
    }

    /// For serialized references: only active writer references issued by this session qualify.
    pub async fn act_ref(
        &self,
        frame: &FrameRef,
        action: Action,
        cancel: CancellationToken,
    ) -> ActResult {
        self.submit(frame.binding.clone(), Some(frame.clone()), action, cancel)
            .await
    }

    /// Explicit target coordinates and non-pointer actions need no screenshot.
    pub async fn act_target(&self, action: Action, cancel: CancellationToken) -> ActResult {
        let binding = self.0.binding(&self.0.state.lock());
        self.submit(binding, None, action, cancel).await
    }

    async fn submit(
        &self,
        binding: Binding,
        frame_ref: Option<FrameRef>,
        action: Action,
        cancel: CancellationToken,
    ) -> ActResult {
        let envelope = ActionEnvelope {
            binding,
            frame_ref,
            owner_id: self.0.owner.clone(),
            lease_epoch: self.0.kernel.arbiter.domain_epoch(&self.0.domain),
            lease_id: None,
            call_id: action.call_id,
            coordinate_mode: action.coordinate_mode,
            steps: action.steps,
            observe_after: action.observe_after,
            override_human_takeover: action.override_human_takeover,
        };
        ActionKernel::act(Arc::clone(&self.0), envelope, cancel, ActorOrigin::Agent)
            .await
            .map(|(receipt, frame)| (receipt, frame.map(|f| Shot(f, PhantomData))))
    }

    /// Revoke all grants on the shared arbiter, and flush this attachment's inputs immediately.
    pub async fn emergency_stop(&self, reason: impl Into<String>) -> Result<(), DeviceError> {
        self.0.kernel.arbiter.engage_emergency_stop(reason.into());
        self.release_inputs().await
    }

    /// Also retries a previously unconfirmed release before unblocking the domain.
    pub async fn release_inputs(&self) -> Result<(), DeviceError> {
        let pending = self.0.state.lock().pending_release;
        self.0.host.release_inputs_for_owner(&self.0.owner).await?;
        if let Some(id) = pending {
            let mut state = self.0.state.lock();
            if state.pending_release == Some(id) {
                state.pending_release = None;
                self.0.kernel.arbiter.release_quarantine(id);
            }
        }
        Ok(())
    }
}

impl<H: Host> Attached<H> {
    fn binding(&self, state: &State) -> Binding {
        Binding {
            runtime_instance: self.kernel.runtime_instance,
            key: self.key.clone(),
            connection_generation: state.generation,
            geometry_rev: state.geometry.as_ref().map_or(0, |g| g.rev),
        }
    }

    async fn capture(
        &self,
        options: ObserveOptions,
        cancel: CancellationToken,
        evidence: Option<EvidenceBaseline<'_>>,
    ) -> Result<ObservedFrame, DeviceError> {
        let (ticket, seq) = {
            let mut state = self.state.lock();
            state.next_capture += 1;
            (self.binding(&state), state.next_capture)
        };
        if cancel.is_cancelled() {
            return Err(DeviceError::Cancelled {
                reason: "capture cancelled".into(),
            });
        }
        let mut options = options;
        options.include_accessibility |= options.overlay == Some(crate::ObserveOverlay::Numbered);
        let mut output = self.host.capture(&options, cancel).await?;
        if let Some(evidence) = evidence {
            output.verify_evidence(evidence)?;
        }
        let (width, height) = output.geometry.source_px;
        let source = Rect {
            x: 0,
            y: 0,
            width,
            height,
        };
        if !source.contains_rect(output.geometry.content_rect)
            || output.width == 0
            || output.height == 0
            || output.bytes.is_empty()
            || (output.encoding == crate::FrameEncoding::RgbaRaw
                && (output.width as usize)
                    .checked_mul(output.height as usize)
                    .and_then(|area| area.checked_mul(4))
                    != Some(output.bytes.len()))
            || (!options.passive && output.observation_id == 0)
            || options.roi.is_some_and(|roi| !source.contains_rect(roi))
            || output.crop_applied.unwrap_or(source) != options.roi.unwrap_or(source)
        {
            return Err(DeviceError::InvalidRequest {
                message: "invalid host frame, writer ID or ROI".into(),
            });
        }
        let mut state = self.state.lock();
        if state.generation != ticket.connection_generation {
            return Err(DeviceError::StaleObservation {
                reason: "target changed during capture".into(),
            });
        }
        let State {
            geometry, captures, ..
        } = &mut *state;
        let committed =
            captures.commit_with_limit(geometry, ticket, seq, &mut output, &options, self.capacity)?;
        if committed.changed {
            state.invalidated.cancel();
            state.invalidated = CancellationToken::new();
        }
        Ok(output.into_frame(committed.frame_ref, &options))
    }
}

impl<H: Host> ActionTarget for Arc<Attached<H>> {
    type Receiver = ();
    fn kernel(&self) -> &ActionKernel {
        &self.kernel
    }
    fn target_view(&self, env: &ActionEnvelope) -> Result<TargetView, DeviceError> {
        let caps = self.host.capabilities();
        let state = self.state.lock();
        Ok(TargetView {
            generation: state.generation,
            geometry: state.geometry.clone(),
            caps,
            kind: None,
            writer: TargetView::writer_for(Some(&state.captures), env),
            unavailable: None,
        })
    }
    fn domains(&self, _: &str) -> Vec<PhysicalDomainKey> {
        vec![self.domain.clone()]
    }
    fn prepare(&self, _: &str, native: &[ActionStep]) -> Result<(), DeviceError> {
        self.host.preflight(native)
    }
    fn baseline(&self, binding: &Binding) -> Option<u64> {
        let state = self.state.lock();
        (self.binding(&state) == *binding).then(|| state.captures.source_seq())
    }
    async fn dispatch(&self, _: &(), batch: Dispatch<'_>) -> crate::execution::DispatchOutcome {
        use crate::execution::DispatchOutcome::Steps;
        if batch.cancel.is_cancelled() {
            return Steps(AdapterStepOutcome::rejected(
                "cancelled",
                "action cancelled before dispatch",
            ));
        }
        if let Err(err) = batch.fence.verify_live() {
            return Steps(AdapterStepOutcome::rejected(err.code(), err.to_string()));
        }
        let invalidated = {
            let state = self.state.lock();
            if self.binding(&state) != batch.envelope.binding {
                return Steps(AdapterStepOutcome::rejected(
                    "stale_observation",
                    "target changed before dispatch",
                ));
            }
            state.invalidated.clone()
        };
        let execute = async {
            if batch.native.iter().any(|step| step.ref_id().is_some()) {
                self.host
                    .execute_with_refs(
                        batch.geometry,
                        batch.native,
                        batch.fence,
                        batch.cancel.clone(),
                    )
                    .await
            } else {
                self.host
                    .execute(
                        batch.geometry,
                        batch.native,
                        batch.fence,
                        batch.cancel.clone(),
                    )
                    .await
            }
        };
        tokio::pin!(execute);
        let outcome = tokio::select! {
            biased;
            _ = invalidated.cancelled() => {
                batch.cancel.cancel();
                execute.await
            }
            outcome = &mut execute => outcome,
        };
        if let AdapterStepOutcome::Executed { completed_steps } = outcome
            && completed_steps != batch.native.len()
        {
            return Steps(AdapterStepOutcome::UncertainAfterDispatch {
                completed_steps: completed_steps.min(batch.native.len()),
                first_unknown_step: if completed_steps < batch.native.len() {
                    completed_steps
                } else {
                    0
                },
                error_code: "invalid_delivery_count".into(),
                error_message: format!(
                    "host confirmed {completed_steps} of {} steps",
                    batch.native.len()
                ),
            });
        }
        Steps(outcome)
    }
    async fn capture_after(
        &self,
        evidence: EvidenceBaseline<'_>,
        cancel: CancellationToken,
    ) -> Result<ObservedFrame, DeviceError> {
        self.capture(ObserveOptions::default(), cancel, Some(evidence))
            .await
    }
    async fn release_owner(
        &self,
        _: Binding,
        owner: String,
        quarantine: Option<u64>,
    ) -> Option<String> {
        let failure = self.host.release_inputs_for_owner(&owner).await.err();
        if let Some(qid) = quarantine {
            if failure.is_some() {
                self.state.lock().pending_release = Some(qid);
            } else {
                self.kernel.arbiter.release_quarantine(qid);
            }
        }
        failure.map(|e| e.to_string())
    }
}
