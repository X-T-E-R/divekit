//! Shared action transaction. The caller owns the catalog lock, physical receiver,
//! and cleanup retry policy. This module owns admission, arbitration and settlement.
use crate::capture::{CaptureHistory, EvidenceBaseline};
use crate::ledger::{DedupAcquire, DedupLedger};
use crate::{
    ActionEnvelope, ActionReceipt, ActionStep, ActorOrigin, AdapterStepOutcome, Binding,
    CancellationToken, CapabilityState, ControlKind, DeliveryStatus, DeviceError, DeviceKind,
    ObservedFrame, PasteReference, PhysicalDomainKey, TargetGeometry, UnifiedDomainArbiter,
    WriteFence, now_unix_ms,
};
use divekit_contract::{DomainArbiter, DomainReservation};
use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;
use tokio_util::task::TaskTracker;
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_64;

pub struct TargetView {
    pub generation: u64,
    pub geometry: Option<TargetGeometry>,
    pub unavailable: Option<String>,
    pub caps: CapabilityState,
    pub kind: Option<DeviceKind>,
    pub writer: Result<u64, DeviceError>,
}

impl TargetView {
    pub fn writer_for(
        history: Option<&CaptureHistory>,
        env: &ActionEnvelope,
    ) -> Result<u64, DeviceError> {
        if let Some(frame) = &env.frame_ref
            && !history.is_some_and(|h| h.issued(frame))
        {
            return Err(DeviceError::StaleObservation {
                reason: "frame_ref is not an issued writer frame for this target".into(),
            });
        }
        Ok(history.map_or(0, CaptureHistory::latest_writer))
    }
}

pub enum DispatchOutcome {
    Steps(AdapterStepOutcome),
    /// Already settled by the authoritative target, including any requested after-shot.
    Remote(Box<(ActionReceipt, Option<ObservedFrame>)>),
}

pub struct Dispatch<'a> {
    pub remote_batch: bool,
    pub envelope: &'a ActionEnvelope,
    pub geometry: &'a TargetGeometry,
    pub observation_id: u64,
    pub fence: &'a WriteFence,
    /// Content-local target pixels for thin hosts. Device adapters consume the
    /// original envelope because they also admit direct, non-runtime calls.
    pub native: &'a [ActionStep],
    pub cancel: CancellationToken,
}

/// Integration seam for a device directory or an already attached target.
pub trait ActionTarget: Clone + Send + Sync + 'static {
    type Receiver: Send + Sync;
    fn kernel(&self) -> &ActionKernel;
    fn target_view(&self, envelope: &ActionEnvelope) -> Result<TargetView, DeviceError>;
    fn domains(&self, key: &str) -> Vec<PhysicalDomainKey>;
    fn prepare(&self, key: &str, native: &[ActionStep]) -> Result<Self::Receiver, DeviceError>;
    /// Recheck liveness and binding under the same lock as the capture baseline.
    fn baseline(&self, binding: &Binding) -> Option<u64>;
    fn dispatch(
        &self,
        receiver: &Self::Receiver,
        batch: Dispatch<'_>,
    ) -> impl Future<Output = DispatchOutcome> + Send;
    /// Once per leader, after cleanup. Never invoked for a cached replay.
    fn settled(
        &self,
        _env: &ActionEnvelope,
        _geometry: &TargetGeometry,
        _actor: ActorOrigin,
        _receipt: &ActionReceipt,
    ) {
    }
    fn pending_paste(
        &self,
        _receiver: &Self::Receiver,
        _key: &str,
    ) -> impl Future<Output = Option<PasteReference>> + Send {
        std::future::ready(None)
    }
    fn capture_after(
        &self,
        evidence: EvidenceBaseline<'_>,
        cancel: CancellationToken,
    ) -> impl Future<Output = Result<ObservedFrame, DeviceError>> + Send;
    fn release_owner(
        &self,
        binding: Binding,
        owner: String,
        quarantine: Option<u64>,
    ) -> impl Future<Output = Option<String>> + Send;
}

pub struct ActionKernel {
    pub runtime_instance: Uuid,
    pub arbiter: Arc<UnifiedDomainArbiter>,
    pub tasks: TaskTracker,
    pub stopping: CancellationToken,
    pub on_reclaim_stale_holders:
        RwLock<Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>>,
    pub estop_cancel: Mutex<CancellationToken>,
    pub human_lock_cancels: Mutex<HashMap<(PhysicalDomainKey, String), CancellationToken>>,
    action_dedup: Mutex<DedupLedger<ActionReceipt>>,
}

impl ActionKernel {
    pub fn new(
        runtime_instance: Uuid,
        arbiter: Arc<UnifiedDomainArbiter>,
        capacity: usize,
    ) -> Self {
        Self::with_receipt_limit(
            runtime_instance,
            arbiter,
            (capacity != 0).then_some(capacity),
        )
    }

    pub fn with_receipt_limit(
        runtime_instance: Uuid,
        arbiter: Arc<UnifiedDomainArbiter>,
        capacity: Option<usize>,
    ) -> Self {
        Self {
            runtime_instance,
            arbiter,
            tasks: TaskTracker::new(),
            stopping: CancellationToken::new(),
            on_reclaim_stale_holders: RwLock::new(None),
            estop_cancel: Mutex::new(CancellationToken::new()),
            human_lock_cancels: Mutex::new(HashMap::new()),
            action_dedup: Mutex::new(DedupLedger::with_limit(capacity)),
        }
    }

    async fn finish_action_cleanup<T: ActionTarget>(
        target: T,
        binding: Binding,
        owner: String,
        call: String,
        quarantine: Option<u64>,
    ) -> Option<String> {
        let reason = target
            .release_owner(binding, owner.clone(), quarantine)
            .await;
        if let Some(receipt) = target
            .kernel()
            .action_dedup
            .lock()
            .completed_mut(&(owner, call))
            && receipt.outcome == "caller_future_dropped"
        {
            receipt.cleanup_unconfirmed.clone_from(&reason);
        }
        reason
    }
    fn fingerprint_action(env: &ActionEnvelope, origin: ActorOrigin) -> u64 {
        let canonical = serde_json::json!({
            "binding": env.binding,
            "owner_id": env.owner_id,
            "frame_ref": env.frame_ref,
            "coordinate_mode": env.coordinate_mode,
            "steps": env.steps,
            "observe_after": env.observe_after,
            "override_human_takeover": env.override_human_takeover,
            "actor_origin": origin,
        });
        xxh3_64(canonical.to_string().as_bytes())
    }

    pub async fn acquire_ephemeral_lease_with_reclaim(
        &self,
        owner_id: &str,
        reservations: &[DomainReservation],
        soft_override: Option<bool>,
        epochs: &BTreeMap<PhysicalDomainKey, u64>,
    ) -> Result<crate::arbiter::AcquiredLease, Vec<divekit_contract::DomainConflict>> {
        let core = self.arbiter.as_contract();
        let acquire = || {
            core.acquire_ephemeral_lease_at_epochs(owner_id, reservations, soft_override, epochs)
        };
        let acquired = match acquire() {
            Err(conflicts)
                if conflicts
                    .iter()
                    .any(|c| c.holder_id.starts_with("core:") && c.reason == "resource_busy") =>
            {
                let hook = self.on_reclaim_stale_holders.read().clone();
                let Some(reclaim) = hook else {
                    return Err(conflicts);
                };
                reclaim().await;
                acquire()?
            }
            result => result?,
        };
        let cancel = crate::arbiter::bridge_cancel(&acquired.cancel);
        Ok(crate::arbiter::AcquiredLease {
            receipt: acquired.receipt,
            emergency_epoch: acquired.emergency_epoch,
            cancel,
        })
    }

    pub async fn act<T: ActionTarget>(
        runtime: T,
        envelope: ActionEnvelope,
        caller_cancel: CancellationToken,
        actor_origin: ActorOrigin,
    ) -> Result<(ActionReceipt, Option<ObservedFrame>), DeviceError> {
        let kernel = runtime.kernel();
        if envelope.call_id.trim().is_empty() || envelope.owner_id.trim().is_empty() {
            return Err(DeviceError::InvalidRequest {
                message: "act requires non-empty owner_id and call_id".to_owned(),
            });
        }
        if envelope.steps.is_empty() {
            return Err(DeviceError::InvalidRequest {
                message: "act requires at least one step".into(),
            });
        }

        let handle =
            tokio::runtime::Handle::try_current().map_err(|err| DeviceError::AdapterFailure {
                message: format!("act requires a Tokio runtime: {err}"),
            })?;
        // 1. `(owner, call_id)` in-flight + bounded LRU dedup check (F05).
        let fp = Self::fingerprint_action(&envelope, actor_origin);
        let dedup_key = (envelope.owner_id.clone(), envelope.call_id.clone());
        let acquired_slot = {
            kernel
                .action_dedup
                .lock()
                .try_reserve(dedup_key.clone(), fp, &envelope.call_id)?
        };
        let (done_tx, op_cancel) = match acquired_slot {
            DedupAcquire::Cached(mut rec) => {
                rec.deduplicated = true;
                return Ok((rec, None));
            }
            DedupAcquire::WaitInFlight { mut done_rx } => loop {
                if let Some(res) = done_rx.borrow().clone() {
                    return res.map(|mut r| {
                        r.deduplicated = true;
                        (r, None)
                    });
                }
                if done_rx.changed().await.is_err() {
                    return Err(DeviceError::Cancelled {
                        reason: "in-flight action leader dropped".to_owned(),
                    });
                }
            },
            DedupAcquire::Leader { done_tx, op_cancel } => (done_tx, op_cancel),
        };

        // F05: RAII drop guard guarantees that even if a direct Rust caller drops
        // the `act()` Future via `tokio::time::timeout` mid-batch, we immediately:
        // 1. cancel the underlying step execution,
        // 2. settle the `(owner, call_id)` dedup slot to a definitive terminal state
        //    (`Unknown` if dispatch started, or aborted before dispatch) and wake waiters,
        // 3. spawn async input release + ephemeral lease cleanup so held keys never leak.
        let dispatched = Arc::new(AtomicBool::new(false));
        let ephemeral_lease_slot: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
        let guard_cancel = op_cancel.clone();
        struct ActInFlightGuard<T: ActionTarget> {
            runtime: T,
            handle: tokio::runtime::Handle,
            dedup_key: (String, String),
            fingerprint: u64,
            call_id: String,
            binding: Binding,
            dispatched: Arc<AtomicBool>,
            ephemeral_lease_slot: Arc<Mutex<Option<u64>>>,
            cancel: CancellationToken,
            done_tx: watch::Sender<Option<Result<ActionReceipt, DeviceError>>>,
            completed: bool,
        }
        impl<T: ActionTarget> Drop for ActInFlightGuard<T> {
            fn drop(&mut self) {
                if self.completed {
                    return;
                }
                self.cancel.cancel();
                let was_dispatched = self.dispatched.load(Ordering::Acquire);
                let terminal = if was_dispatched {
                    let receipt = ActionReceipt {
                        call_id: self.call_id.clone(),
                        paste: None,
                        delivery_status: DeliveryStatus::Unknown,
                        outcome: "caller_future_dropped".to_owned(),
                        completed_steps: 0,
                        first_unknown_step: Some(0),
                        error_code: Some("cancelled_in_flight".to_owned()),
                        error_message: Some(
                            "direct act future dropped after dispatch started".to_owned(),
                        ),
                        evidence_ref: None,
                        deduplicated: false,
                        observe_after_error: None,
                        cleanup_unconfirmed: Some(
                            "input release pending after caller dropped".into(),
                        ),
                    };
                    self.runtime.kernel().action_dedup.lock().commit_completed(
                        self.dedup_key.clone(),
                        self.fingerprint,
                        receipt.clone(),
                    );
                    Ok(receipt)
                } else {
                    self.runtime
                        .kernel()
                        .action_dedup
                        .lock()
                        .abort_in_flight(&self.dedup_key);
                    Err(DeviceError::Cancelled {
                        reason: "direct act future dropped before dispatch".to_owned(),
                    })
                };
                let _ = self.done_tx.send(Some(terminal));

                // Synchronously quarantine any ephemeral lease before spawning async key release.
                let ephemeral_id = self.ephemeral_lease_slot.lock().take();
                let quarantined = ephemeral_id
                    .and_then(|id| self.runtime.kernel().arbiter.quarantine_for_release(id));
                if (was_dispatched && ephemeral_id.is_none()) || quarantined.is_some() {
                    let runtime = self.runtime.clone();
                    let (owner, call) = self.dedup_key.clone();
                    let binding = self.binding.clone();
                    self.runtime.kernel().tasks.spawn_on(
                        async move {
                            ActionKernel::finish_action_cleanup(
                                runtime,
                                binding,
                                owner,
                                call,
                                quarantined.map(|q| q.0),
                            )
                            .await
                        },
                        &self.handle,
                    );
                }
            }
        }

        let mut in_flight_guard = ActInFlightGuard {
            runtime: runtime.clone(),
            handle,
            dedup_key: dedup_key.clone(),
            fingerprint: fp,
            call_id: envelope.call_id.clone(),
            binding: envelope.binding.clone(),
            dispatched: Arc::clone(&dispatched),
            ephemeral_lease_slot: Arc::clone(&ephemeral_lease_slot),
            cancel: guard_cancel.clone(),
            done_tx: done_tx.clone(),
            completed: false,
        };

        let merged_cancel = kernel.stopping.child_token();
        if caller_cancel.is_cancelled() || guard_cancel.is_cancelled() {
            merged_cancel.cancel();
        }
        let mc = merged_cancel.clone();
        let cc = caller_cancel.clone();
        let gc = guard_cancel.clone();
        let cancel_bridge = tokio::spawn(async move {
            tokio::select! {
                _ = cc.cancelled() => mc.cancel(),
                _ = gc.cancelled() => mc.cancel(),
            }
        });

        let mut after = None;
        let result = kernel
            .execute_act_leader(
                &runtime,
                envelope,
                merged_cancel,
                dispatched,
                ephemeral_lease_slot,
                actor_origin,
                &mut after,
            )
            .await;
        cancel_bridge.abort();
        in_flight_guard.completed = true;
        {
            let mut ledger = kernel.action_dedup.lock();
            match &result {
                Ok(receipt) if receipt.delivery_status != DeliveryStatus::NotDispatched => {
                    ledger.commit_completed(dedup_key.clone(), fp, receipt.clone());
                }
                _ => {
                    ledger.abort_in_flight(&dedup_key);
                }
            }
        }
        let _ = done_tx.send(Some(result.clone()));
        result.map(|receipt| (receipt, after))
    }

    async fn execute_act_leader<T: ActionTarget>(
        &self,
        target: &T,
        envelope: ActionEnvelope,
        caller_cancel: CancellationToken,
        dispatched: Arc<AtomicBool>,
        ephemeral_lease_slot: Arc<Mutex<Option<u64>>>,
        actor_origin: ActorOrigin,
        after: &mut Option<ObservedFrame>,
    ) -> Result<ActionReceipt, DeviceError> {
        // 2. Validate binding & target state.
        if envelope.binding.runtime_instance != self.runtime_instance {
            return Ok(Self::not_dispatched(
                &envelope.call_id,
                "stale_observation",
                "binding runtime_instance does not match active runtime",
            ));
        }

        let rec = target.target_view(&envelope)?;
        if let Some(reason) = rec.unavailable {
            return Ok(Self::not_dispatched(
                &envelope.call_id,
                "stale_observation",
                reason,
            ));
        }
        if rec.generation != envelope.binding.connection_generation {
            return Ok(Self::not_dispatched(
                &envelope.call_id,
                "stale_observation",
                format!(
                    "connection generation mismatch: expected {}, got {}",
                    rec.generation, envelope.binding.connection_generation
                ),
            ));
        }
        let Some(geometry) = rec.geometry else {
            return Ok(Self::not_dispatched(
                &envelope.call_id,
                "stale_observation",
                "target has no verified geometry",
            ));
        };
        if geometry.rev != envelope.binding.geometry_rev {
            return Ok(Self::not_dispatched(
                &envelope.call_id,
                "stale_observation",
                format!(
                    "geometry_rev mismatch: current {}, supplied {}",
                    geometry.rev, envelope.binding.geometry_rev
                ),
            ));
        }

        // A geometry change also clears writer history. Report the binding change first.
        let mut supplied_obs_id = match rec.writer {
            Ok(id) => id,
            Err(err) => {
                return Ok(Self::not_dispatched(
                    &envelope.call_id,
                    err.code(),
                    err.to_string(),
                ));
            }
        };
        if let Some(ref fref) = envelope.frame_ref {
            if fref.binding != envelope.binding {
                return Ok(Self::not_dispatched(
                    &envelope.call_id,
                    "stale_observation",
                    "frame_ref.binding does not match action binding",
                ));
            }
            if fref.passive || fref.observation_id == 0 {
                return Ok(Self::not_dispatched(
                    &envelope.call_id,
                    "stale_observation",
                    "passive frame_ref cannot authorize mutating action",
                ));
            }
            if let Err(err) = fref.transform.verify_source_geometry(
                geometry.source_px.0,
                geometry.source_px.1,
                geometry.rotation,
            ) {
                return Ok(Self::not_dispatched(
                    &envelope.call_id,
                    err.code(),
                    err.to_string(),
                ));
            }
            supplied_obs_id = fref.observation_id;
        } else if actor_origin == ActorOrigin::Human {
            // Preview is full-frame, not the last caller's observation or ROI.
            supplied_obs_id = 0;
        }

        let native = match envelope.preflight(&rec.caps, rec.kind, &geometry) {
            Ok(steps) => steps,
            Err((code, message)) => {
                return Ok(Self::not_dispatched(&envelope.call_id, code, message));
            }
        };
        let receiver = match target.prepare(&envelope.binding.key, &native) {
            Ok(receiver) => receiver,
            Err(err @ DeviceError::TargetNotFound { .. }) => return Err(err),
            Err(err) => {
                return Ok(Self::not_dispatched(
                    &envelope.call_id,
                    err.code(),
                    err.to_string(),
                ));
            }
        };
        let domains = target.domains(&envelope.binding.key);

        let mut ephemeral_lease_id: Option<u64> = None;
        let mut trusted_human_passthrough = false;
        let mut extra_cancels: Vec<CancellationToken> = Vec::new();
        let (active_lease_id, active_lease_epoch, lease_cancel) = if let Some(lease_id) =
            envelope.lease_id
        {
            // F02: Verify grant covers ALL requested domains AND bind to the grant's
            // own CancellationToken so takeover/estop/disconnect stops this batch immediately!
            match self.arbiter.verify_dispatch_authority(
                &domains,
                Some(lease_id),
                envelope.lease_epoch,
                &envelope.owner_id,
            ) {
                Ok(Some(grant_token)) => (lease_id, envelope.lease_epoch, grant_token),
                Ok(None) => {
                    return Ok(Self::not_dispatched(
                        &envelope.call_id,
                        "lease_not_found",
                        format!("explicit lease {lease_id} is not active"),
                    ));
                }
                Err(err) => {
                    return Ok(Self::not_dispatched(
                        &envelope.call_id,
                        err.code(),
                        err.to_string(),
                    ));
                }
            }
        } else {
            // Borrow an already-active outer write grant owned by the same `owner_id`
            // (e.g. Operator v2 holding `operator:<task_id>` across SkyDive/BYOK actions)
            // without re-acquiring or releasing that outer lease on step completion.
            match self
                .arbiter
                .active_grant_for_owner(&envelope.owner_id, &domains)
            {
                Ok(Some((gid, gep, gtok))) => {
                    if envelope.lease_epoch == 0 || envelope.lease_epoch == gep {
                        (gid, gep, gtok)
                    } else {
                        return Ok(Self::not_dispatched(
                            &envelope.call_id,
                            "epoch_revoked",
                            format!(
                                "lease epoch revoked (current {gep}, supplied {})",
                                envelope.lease_epoch
                            ),
                        ));
                    }
                }
                Err(err) => {
                    return Ok(Self::not_dispatched(
                        &envelope.call_id,
                        err.code(),
                        err.to_string(),
                    ));
                }
                Ok(None) => {
                    if self.arbiter.is_emergency_latched() {
                        return Ok(Self::not_dispatched(
                            &envelope.call_id,
                            "emergency_stop_latched",
                            format!(
                                "emergency stop is latched at epoch {}",
                                self.arbiter.emergency_epoch()
                            ),
                        ));
                    }
                    let domain_epochs = self.arbiter.domain_epochs(&domains);
                    let current_epoch: u64 = domain_epochs.values().sum();
                    if !domains.is_empty() && envelope.lease_epoch != current_epoch {
                        return Ok(Self::not_dispatched(
                            &envelope.call_id,
                            "epoch_revoked",
                            format!(
                                "domain epoch revoked (current {current_epoch}, supplied {})",
                                envelope.lease_epoch
                            ),
                        ));
                    }
                    // B09/H1: Trusted host human preview panels (authenticated with `host_token`)
                    // may dispatch human mouse/keyboard events while the target is under Human
                    // ManualLock/Soft or an active human gesture, without releasing ManualLock
                    // (so untrusted agents remain 100% locked out) and without attaching an
                    // ephemeral lease that would prematurely release held buttons on DOWN.
                    let human_locked_passthrough = actor_origin == ActorOrigin::Human
                        && !domains.is_empty()
                        && domains.iter().all(|d| {
                            let cs = self.arbiter.control_state(d);
                            cs.holder == divekit_contract::ControlHolder::Free
                                || self.arbiter.has_active_human_gesture(d)
                                || (cs.holder == divekit_contract::ControlHolder::Human
                                    && matches!(
                                        cs.kind,
                                        ControlKind::ManualLock | ControlKind::Soft
                                    ))
                        });
                    if human_locked_passthrough {
                        trusted_human_passthrough = true;
                        let estop_tok = self.estop_cancel.lock().clone();
                        {
                            let mut hmap = self.human_lock_cancels.lock();
                            for d in &domains {
                                let key = (d.clone(), envelope.owner_id.clone());
                                extra_cancels.push(hmap.entry(key).or_default().clone());
                            }
                        }
                        (0u64, current_epoch, estop_tok)
                    } else {
                        let reservations: Vec<DomainReservation> = domains
                            .iter()
                            .cloned()
                            .map(DomainReservation::write)
                            .collect();
                        // Keep the exact per-domain ticket through any asynchronous reclamation.
                        match self
                            .acquire_ephemeral_lease_with_reclaim(
                                &envelope.owner_id,
                                &reservations,
                                envelope.override_human_takeover,
                                &domain_epochs,
                            )
                            .await
                        {
                            Ok(acquired) => {
                                ephemeral_lease_id = Some(acquired.receipt.grant_id);
                                *ephemeral_lease_slot.lock() = ephemeral_lease_id;
                                (
                                    acquired.receipt.grant_id,
                                    acquired.receipt.epoch,
                                    acquired.cancel,
                                )
                            }
                            Err(conflicts) => {
                                let code = if conflicts.iter().any(|c| c.reason == "epoch_revoked")
                                {
                                    "epoch_revoked"
                                } else if conflicts
                                    .iter()
                                    .any(|c| c.reason == "emergency_stop_latched")
                                {
                                    "emergency_stop_latched"
                                } else if conflicts.iter().any(|c| c.reason.starts_with("human_")) {
                                    "human_takeover_active"
                                } else {
                                    "resource_busy"
                                };
                                let detail = conflicts
                                    .iter()
                                    .map(|c| {
                                        format!(
                                            "{} (held by {}, reason={})",
                                            c.key.display_label(),
                                            c.holder_id,
                                            c.reason
                                        )
                                    })
                                    .collect::<Vec<_>>()
                                    .join(", ");
                                return Ok(Self::not_dispatched(&envelope.call_id, code, detail));
                            }
                        }
                    }
                }
            }
        };

        // Lease reclamation may have awaited another owner. Read the frame
        // baseline at dispatch, not before the wait, and reject a displaced ticket.
        let Some(last_observed_seq) = target.baseline(&envelope.binding) else {
            if let Some(id) = ephemeral_lease_id {
                self.arbiter.release(id);
            }
            return Ok(Self::not_dispatched(
                &envelope.call_id,
                "stale_observation",
                "binding changed before dispatch",
            ));
        };

        // Combined cancellation token (caller cancellation OR instant takeover/estop/disconnect/release revocation).
        let combined_cancel = CancellationToken::new();
        if lease_cancel.is_cancelled()
            || caller_cancel.is_cancelled()
            || extra_cancels.iter().any(CancellationToken::is_cancelled)
        {
            combined_cancel.cancel();
        }
        let c1 = combined_cancel.clone();
        let l_tok = lease_cancel.clone();
        let u_tok = caller_cancel.clone();
        let watch_cancel = tokio::spawn(async move {
            let extra_fut = async move {
                if extra_cancels.is_empty() {
                    std::future::pending::<()>().await;
                } else {
                    let futs: Vec<_> = extra_cancels
                        .iter()
                        .map(|t| Box::pin(t.cancelled()))
                        .collect();
                    let _ = futures::future::select_all(futs).await;
                }
            };
            tokio::select! {
                _ = l_tok.cancelled() => c1.cancel(),
                _ = u_tok.cancelled() => c1.cancel(),
                _ = extra_fut => c1.cancel(),
            }
        });

        let write_fence = WriteFence {
            call_id: envelope.call_id.clone(),
            owner_id: envelope.owner_id.clone(),
            lease_id: active_lease_id,
            lease_epoch: active_lease_epoch,
            domains: domains.clone(),
            arbiter: Arc::clone(&self.arbiter),
            trusted_human_passthrough,
        };
        // Record pre-action frame baseline BEFORE dispatch so `observe_after` can
        // detect stale cached pre-action frames (R3-04 / F4).
        let pre_action_seq = envelope
            .frame_ref
            .as_ref()
            .map_or(last_observed_seq, |f| f.source_seq.max(last_observed_seq));
        let action_started_at_ms = now_unix_ms();

        // Mark dispatch entry BEFORE awaiting adapter execution so a Future drop
        // mid-batch commits `Unknown` and flushes held keys instead of leaving
        // `InFlight` wedged forever.
        dispatched.store(true, Ordering::Release);
        let step_outcome = target
            .dispatch(
                &receiver,
                Dispatch {
                    remote_batch: rec.kind.is_some() && rec.caps.remote_batch(),
                    envelope: &envelope,
                    geometry: &geometry,
                    observation_id: supplied_obs_id,
                    fence: &write_fence,
                    native: &native,
                    cancel: combined_cancel,
                },
            )
            .await;

        watch_cancel.abort();

        let paste = if rec.kind == Some(DeviceKind::AndroidPhone)
            && envelope
                .steps
                .iter()
                .any(|s| matches!(s, crate::model::ActionStep::Type { .. }))
        {
            target
                .pending_paste(&receiver, &envelope.binding.key)
                .await
                .filter(|p| p.owner_id == envelope.owner_id && p.call_id == envelope.call_id)
        } else {
            None
        };
        let mut receipt = match step_outcome {
            DispatchOutcome::Remote(result) => {
                let (receipt, observation) = *result;
                *after = observation;
                receipt
            }
            DispatchOutcome::Steps(AdapterStepOutcome::Executed { completed_steps }) => {
                let mut evidence_ref = None;
                let mut observe_after_error = None;
                let mut delivery_status = DeliveryStatus::Accepted;
                if envelope.observe_after {
                    match target
                        .capture_after(
                            EvidenceBaseline {
                                binding: &envelope.binding,
                                baseline: pre_action_seq,
                                started_at_ms: action_started_at_ms,
                            },
                            caller_cancel,
                        )
                        .await
                    {
                        Ok(obs) => {
                            let post = &obs.frame_ref.binding;
                            let pre = &envelope.binding;
                            if post.runtime_instance != pre.runtime_instance
                                || post.key != pre.key
                                || post.connection_generation != pre.connection_generation
                                || post.geometry_rev < pre.geometry_rev
                            {
                                observe_after_error =
                                    Some("stale_post_action_frame: target binding changed".into());
                            } else {
                                evidence_ref = Some(obs.frame_ref.clone());
                                *after = Some(obs);
                                delivery_status = DeliveryStatus::ExecutedWithEvidence;
                            }
                        }
                        Err(err) => {
                            observe_after_error = Some(err.to_string());
                            delivery_status = DeliveryStatus::Accepted;
                        }
                    }
                }
                ActionReceipt {
                    call_id: envelope.call_id.clone(),
                    paste,
                    delivery_status,
                    outcome: if observe_after_error.is_some() {
                        "accepted"
                    } else {
                        "executed"
                    }
                    .to_owned(),
                    completed_steps,
                    first_unknown_step: None,
                    error_code: None,
                    error_message: None,
                    evidence_ref,
                    deduplicated: false,
                    observe_after_error,
                    cleanup_unconfirmed: None,
                }
            }
            DispatchOutcome::Steps(AdapterStepOutcome::FailedBeforeDispatch {
                completed_steps,
                error_code,
                error_message,
            }) => ActionReceipt {
                call_id: envelope.call_id.clone(),
                paste,
                delivery_status: if completed_steps == 0 {
                    DeliveryStatus::NotDispatched
                } else {
                    DeliveryStatus::Unknown
                },
                outcome: "failed_before_dispatch".to_owned(),
                completed_steps,
                first_unknown_step: (completed_steps > 0).then_some(completed_steps),
                error_code: Some(error_code),
                error_message: Some(error_message),
                evidence_ref: None,
                deduplicated: false,
                observe_after_error: None,
                cleanup_unconfirmed: None,
            },
            DispatchOutcome::Steps(AdapterStepOutcome::UncertainAfterDispatch {
                completed_steps,
                first_unknown_step,
                error_code,
                error_message,
            }) => ActionReceipt {
                call_id: envelope.call_id.clone(),
                paste,
                delivery_status: DeliveryStatus::Unknown,
                outcome: "unknown_after_dispatch".to_owned(),
                completed_steps,
                first_unknown_step: Some(first_unknown_step),
                error_code: Some(error_code),
                error_message: Some(error_message),
                evidence_ref: None,
                deduplicated: false,
                observe_after_error: None,
                cleanup_unconfirmed: None,
            },
        };

        if let Some(id) = ephemeral_lease_id
            && let Some((qid, owner, _)) = self.arbiter.quarantine_for_release(id)
        {
            let runtime = target.clone();
            let binding = envelope.binding.clone();
            let call = envelope.call_id.clone();
            let local_cleanup = self
                .tasks
                .spawn(async move {
                    Self::finish_action_cleanup(
                        runtime,
                        binding,
                        owner,
                        call,
                        Some(qid),
                    )
                    .await
                })
                .await
                .unwrap_or_else(|err| Some(format!("input cleanup task failed: {err}")));
            if let Some(reason) = local_cleanup {
                receipt.cleanup_unconfirmed = Some(match receipt.cleanup_unconfirmed {
                    Some(remote) => format!("{remote}; {reason}"),
                    None => reason,
                });
            }
        }

        target.settled(&envelope, &geometry, actor_origin, &receipt);
        Ok(receipt)
    }

    fn not_dispatched(call_id: &str, code: &str, msg: impl Into<String>) -> ActionReceipt {
        ActionReceipt {
            call_id: call_id.to_owned(),
            paste: None,
            delivery_status: DeliveryStatus::NotDispatched,
            outcome: "rejected".to_owned(),
            completed_steps: 0,
            first_unknown_step: None,
            error_code: Some(code.to_owned()),
            error_message: Some(msg.into()),
            evidence_ref: None,
            deduplicated: false,
            observe_after_error: None,
            cleanup_unconfirmed: None,
        }
    }
}
