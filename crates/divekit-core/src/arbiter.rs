//! Thin async-cancellation and [`DeviceError`] bridge over the single
//! workspace-wide [`divekit_contract::UnifiedDomainArbiter`].
//!
//! Zero duplicate state machine lives here: all locks, active grants,
//! quarantines, per-domain epochs, takeover states, emergency-stop state, and
//! listeners are stored solely inside `divekit_contract::UnifiedDomainArbiter`.

use std::collections::BTreeMap;
use std::sync::Arc;

use divekit_contract::{
    ArbiterCancelToken, DomainArbiter, DomainConflict, DomainReservation, DomainRevocationEvent,
    PhysicalDomainKey, ReservationReceipt, RevokedGrantSummary,
};
use tokio_util::sync::CancellationToken;

use crate::model::{ActorOrigin, ControlKind, ControlState, DeviceError};

pub(crate) fn bridge_cancel(token: &ArbiterCancelToken) -> CancellationToken {
    let tokio_cancel = CancellationToken::new();
    let cloned = tokio_cancel.clone();
    token.on_cancel(move || cloned.cancel());
    tokio_cancel
}

/// Result of acquiring a write lease inside `divekit-devices`, carrying a per-lease
/// [`CancellationToken`] bridged directly from `divekit_contract::ArbiterCancelToken`.
#[derive(Clone, Debug)]
pub struct AcquiredLease {
    pub receipt: ReservationReceipt,
    pub emergency_epoch: u64,
    pub cancel: CancellationToken,
}

/// Thin zero-state wrapper around the single authoritative
/// [`divekit_contract::UnifiedDomainArbiter`].
#[derive(Clone, Default)]
pub struct UnifiedDomainArbiter {
    core: Arc<divekit_contract::UnifiedDomainArbiter>,
}

impl std::ops::Deref for UnifiedDomainArbiter {
    type Target = divekit_contract::UnifiedDomainArbiter;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl UnifiedDomainArbiter {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Wrap an existing shared `divekit_contract::UnifiedDomainArbiter` instance so
    /// host `DaemonServer` and `DeviceRuntime` share the exact same underlying `Arc`.
    #[must_use]
    pub fn from_contract(core: Arc<divekit_contract::UnifiedDomainArbiter>) -> Self {
        Self { core }
    }

    /// Access the underlying `divekit_contract::UnifiedDomainArbiter` `Arc`.
    #[must_use]
    pub fn as_contract(&self) -> Arc<divekit_contract::UnifiedDomainArbiter> {
        Arc::clone(&self.core)
    }

    pub fn verify_per_domain_epochs(
        &self,
        expected: &BTreeMap<PhysicalDomainKey, u64>,
    ) -> Result<(), DeviceError> {
        self.core
            .verify_per_domain_epochs(expected)
            .map_err(DeviceError::from)
    }

    pub fn acquire_lease(
        &self,
        owner_id: &str,
        reservations: &[DomainReservation],
        override_soft_takeover: bool,
    ) -> Result<AcquiredLease, Vec<DomainConflict>> {
        let acquired = self
            .core
            .acquire_lease(owner_id, reservations, override_soft_takeover)?;
        Ok(AcquiredLease {
            receipt: acquired.receipt,
            emergency_epoch: acquired.emergency_epoch,
            cancel: bridge_cancel(&acquired.cancel),
        })
    }

    pub fn acquire_lease_with_policy(
        &self,
        owner_id: &str,
        reservations: &[DomainReservation],
        soft_override: Option<bool>,
    ) -> Result<AcquiredLease, Vec<DomainConflict>> {
        let acquired =
            self.core
                .acquire_lease_with_policy(owner_id, reservations, soft_override)?;
        Ok(AcquiredLease {
            receipt: acquired.receipt,
            emergency_epoch: acquired.emergency_epoch,
            cancel: bridge_cancel(&acquired.cancel),
        })
    }

    pub fn acquire_ephemeral_lease(
        &self,
        owner_id: &str,
        reservations: &[DomainReservation],
        soft_override: Option<bool>,
    ) -> Result<AcquiredLease, Vec<DomainConflict>> {
        let acquired = self
            .core
            .acquire_ephemeral_lease(owner_id, reservations, soft_override)?;
        Ok(AcquiredLease {
            receipt: acquired.receipt,
            emergency_epoch: acquired.emergency_epoch,
            cancel: bridge_cancel(&acquired.cancel),
        })
    }

    pub fn active_grant_for_owner(
        &self,
        owner_id: &str,
        domains: &[PhysicalDomainKey],
    ) -> Result<Option<(u64, u64, CancellationToken)>, DeviceError> {
        let found = self
            .core
            .active_grant_for_owner(owner_id, domains)
            .map_err(DeviceError::from)?;
        Ok(found.map(|(gid, epoch, tok)| (gid, epoch, bridge_cancel(&tok))))
    }

    pub fn verify_dispatch_authority(
        &self,
        domains: &[PhysicalDomainKey],
        lease_id: Option<u64>,
        expected_epoch: u64,
        owner_id: &str,
    ) -> Result<Option<CancellationToken>, DeviceError> {
        let opt_tok = self
            .core
            .verify_dispatch_authority(domains, lease_id, expected_epoch, owner_id)
            .map_err(DeviceError::from)?;
        Ok(opt_tok.as_ref().map(bridge_cancel))
    }

    pub fn human_preempt_begin(
        &self,
        domains: &[PhysicalDomainKey],
        session_id: &str,
        owner_id: &str,
        cause: Option<String>,
    ) -> Result<(ControlState, u64, Vec<RevokedGrantSummary>), DeviceError> {
        self.core
            .human_preempt_begin(domains, session_id, owner_id, cause)
            .map_err(DeviceError::from)
    }

    pub fn engage_takeover(
        &self,
        domains: &[PhysicalDomainKey],
        actor: ActorOrigin,
        kind: ControlKind,
        owner_id: &str,
        cause: Option<String>,
    ) -> Result<(ControlState, u64), DeviceError> {
        self.core
            .engage_takeover(domains, actor, kind, owner_id, cause)
            .map_err(DeviceError::from)
    }

    pub fn engage_takeover_detailed(
        &self,
        domains: &[PhysicalDomainKey],
        actor: ActorOrigin,
        kind: ControlKind,
        owner_id: &str,
        cause: Option<String>,
    ) -> Result<(ControlState, u64, Vec<RevokedGrantSummary>), DeviceError> {
        self.core
            .engage_takeover_detailed(domains, actor, kind, owner_id, cause)
            .map_err(DeviceError::from)
    }

    pub fn release_takeover(
        &self,
        domains: &[PhysicalDomainKey],
        actor: ActorOrigin,
        cause: Option<String>,
    ) -> Result<(ControlState, u64), DeviceError> {
        self.core
            .release_takeover(domains, actor, cause)
            .map_err(DeviceError::from)
    }

    pub fn release_takeover_for_owner(
        &self,
        domains: &[PhysicalDomainKey],
        actor: ActorOrigin,
        owner_id: Option<&str>,
        cause: Option<String>,
    ) -> Result<(ControlState, u64), DeviceError> {
        self.core
            .release_takeover_for_owner(domains, actor, owner_id, cause)
            .map_err(DeviceError::from)
    }

    pub fn record_pointer_motion(
        &self,
        key: &PhysicalDomainKey,
        displacement_px: u32,
    ) -> Result<bool, DeviceError> {
        self.core
            .record_pointer_motion(key, displacement_px)
            .map_err(DeviceError::from)
    }

    pub fn clear_emergency_stop(&self, actor: ActorOrigin) -> Result<u64, DeviceError> {
        self.core
            .clear_emergency_stop(actor)
            .map_err(DeviceError::from)
    }

    pub fn quarantine_for_release_checked(
        &self,
        grant_id: u64,
        expected_owner_id: Option<&str>,
    ) -> Result<Option<(u64, String, Vec<PhysicalDomainKey>)>, DeviceError> {
        self.core
            .quarantine_for_release_checked(grant_id, expected_owner_id)
            .map_err(DeviceError::from)
    }
}

impl DomainArbiter for UnifiedDomainArbiter {
    fn try_acquire(
        &self,
        owner_id: &str,
        reservations: &[DomainReservation],
    ) -> Result<ReservationReceipt, Vec<DomainConflict>> {
        self.core.try_acquire(owner_id, reservations)
    }

    fn release(&self, grant_id: u64) {
        self.core.release(grant_id);
    }

    fn quarantine(&self, grant_id: u64) -> Option<u64> {
        self.core.quarantine(grant_id)
    }

    fn quarantine_domains(&self, holder_id: &str, domains: &[PhysicalDomainKey]) -> Option<u64> {
        self.core.quarantine_domains(holder_id, domains)
    }

    fn release_quarantine(&self, quarantine_id: u64) {
        self.core.release_quarantine(quarantine_id);
    }

    fn epoch_for(&self, key: &PhysicalDomainKey) -> u64 {
        self.core.epoch_for(key)
    }

    fn is_emergency_latched(&self) -> bool {
        self.core.is_emergency_latched()
    }

    fn has_active_write(&self, key: &PhysicalDomainKey) -> bool {
        self.core.has_active_write(key)
    }

    fn subscribe_revocations(&self, listener: Arc<dyn Fn(DomainRevocationEvent) + Send + Sync>) {
        self.core.subscribe_revocations(listener);
    }
}
