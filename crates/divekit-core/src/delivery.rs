use crate::{DeviceError, FrameEncoding, TargetGeometry, UnifiedDomainArbiter};
use divekit_contract::{DomainArbiter as _, PhysicalDomainKey, Rect};
use std::sync::Arc;

/// Atomic write-point authority fence verified right before EVERY physical
/// input dispatch inside the adapter's serialized input lock.
///
/// Prevents TOCTOU races where an old owner's `MouseUp`/`KeyUp` pauses after
/// initial authorization, gets revoked, a new owner acquires the domain and
/// presses `MouseDown`, and the stale `MouseUp` later resumes and releases the
/// new owner's held gesture.
#[derive(Clone)]
pub struct WriteFence {
    pub call_id: String,
    pub owner_id: String,
    pub lease_id: u64,
    pub lease_epoch: u64,
    pub domains: Vec<PhysicalDomainKey>,
    pub arbiter: Arc<UnifiedDomainArbiter>,
    /// True ONLY when an authenticated host-local human UI panel (`host_token` verified)
    /// dispatches direct human input while the target is under `Human` `ManualLock`/`Soft`.
    /// Still strictly enforces `EmergencyStop`, domain epoch monotonicity, and `Human`/`Free` holder.
    pub trusted_human_passthrough: bool,
}

impl WriteFence {
    pub fn verify_live(&self) -> Result<(), DeviceError> {
        if self.trusted_human_passthrough {
            if self.arbiter.is_emergency_latched() {
                return Err(DeviceError::EmergencyStopLatched {
                    epoch: self.arbiter.emergency_epoch(),
                });
            }
            let mut current_epoch = 0;
            for domain in &self.domains {
                let cs = self.arbiter.control_state(domain);
                current_epoch += cs.epoch;
                let allowed = cs.holder == divekit_contract::ControlHolder::Free
                    || (cs.holder == divekit_contract::ControlHolder::Human
                        && matches!(
                            cs.kind,
                            divekit_contract::ControlKind::ManualLock | divekit_contract::ControlKind::Soft
                        ));
                if !allowed {
                    return Err(DeviceError::ResourceBusy {
                        detail: format!(
                            "domain {} control changed during human input (holder={:?}, kind={:?})",
                            domain.display_label(),
                            cs.holder,
                            cs.kind
                        ),
                    });
                }
            }
            if current_epoch != self.lease_epoch {
                return Err(DeviceError::EpochRevoked {
                    current_epoch,
                    supplied_epoch: self.lease_epoch,
                });
            }
            return Ok(());
        }
        self.arbiter.verify_dispatch_authority(
            &self.domains,
            Some(self.lease_id),
            self.lease_epoch,
            &self.owner_id,
        )?;
        Ok(())
    }
}

/// Outcome of a single adapter observation.
#[derive(Clone, Debug)]
pub struct AdapterObserveOutput {
    pub remote: Option<crate::RemoteFrame>,
    pub observation_id: u64,
    pub source_seq: u64,
    pub captured_at_ms: u64,
    pub encoding: FrameEncoding,
    pub width: u32,
    pub height: u32,
    pub geometry: TargetGeometry,
    pub bytes: Arc<[u8]>,
    pub pointer: Option<(i32, i32)>,
    pub active_window_title: Option<String>,
    pub accessibility: divekit_contract::AxSummary,
    /// Actual ROI applied to the delivered image (in target-local source pixel coordinates),
    /// populated ONLY when cropping actually occurred.
    pub crop_applied: Option<Rect>,
}

/// Outcome of an adapter-level step batch execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterStepOutcome {
    Executed {
        completed_steps: usize,
    },
    /// Delivery failed BEFORE any OS/remote side effect was emitted for `step_index`.
    FailedBeforeDispatch {
        completed_steps: usize,
        error_code: String,
        error_message: String,
    },
    /// Transport/execution broke AFTER dispatch started; never auto-replay!
    UncertainAfterDispatch {
        completed_steps: usize,
        first_unknown_step: usize,
        error_code: String,
        error_message: String,
    },
}

impl AdapterStepOutcome {
    pub fn rejected(code: &str, message: impl Into<String>) -> Self {
        Self::FailedBeforeDispatch {
            completed_steps: 0,
            error_code: code.to_owned(),
            error_message: message.into(),
        }
    }
}
