//! Core [`DeviceRuntime`] owning the unified target directory, lifecycle
//! coalescing & idempotency ledger, physical input-domain arbitration,
//! observation boundary, and `dive.screen.v2` subscription hub + on-demand
//! passive frame producers.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use divekit_contract::{
    DomainArbiter, DomainReservation, ExecutionMode, PhysicalDomainKey,
    canonical_domains_for_target, canonicalize_target_key, strip_prefix_ascii_ci,
};
use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;
use divekit_core::{
    capture::{CaptureHistory, EvidenceBaseline},
    execution::{ActionKernel, ActionTarget, Dispatch, TargetView},
    ledger::{DedupAcquire, DedupLedger},
};
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_64;
use zeroize::Zeroizing;

use crate::adapter::{
    AdapterConnectContext, AdapterConnectOutput, DeviceAdapter,
    NativeStreamGuard,
};
use crate::arbiter::UnifiedDomainArbiter;
use crate::credentials::{CredentialVault, IssuedCredentialRef};
use crate::model::{
    ActionEnvelope, ActionReceipt, ActorOrigin, Binding, CapabilityState, CatalogScope,
    CleanupUnconfirmedInfo, ConnectionPhase, ConnectionState, ControlKind, ControlPolicy,
    ControlState, ControlTransitionReceipt, DeviceError, DeviceKind, DeviceLease,
    FrameEncoding, LifecycleOp, LifecycleReceipt, LifecycleRequest,
    LifecycleStatus, LocalWindowEntry, MAX_ACTION_BATCH_STEPS, ObserveOptions, ObservedFrame,
    RuntimeConfig, SnapshotFreshness, SnapshotResponse, TargetOrigin, TargetPresence, TargetRecord,
    WatchEvent, normalize_scope, now_unix_ms,
};
use crate::store::{
    DeviceStore, MemoryDeviceStore, RuntimePersistedState, SavedDeviceRecord,
};
use crate::stream::{
    GeometrySignature, MediaKind, ScreenFrameHeader, ScreenFramePacket, ScreenHub, ScreenOffer,
    ScreenSubscription, generation_to_wire_epoch, media_flags,
};

fn infer_device_kind(key: &str) -> crate::model::DeviceKind {
    if strip_prefix_ascii_ci(key, "local:window:").is_some() {
        crate::model::DeviceKind::LocalWindow
    } else if strip_prefix_ascii_ci(key, "pve:").is_some() {
        crate::model::DeviceKind::PveVm
    } else if strip_prefix_ascii_ci(key, "vnc:").is_some() {
        crate::model::DeviceKind::VncDesktop
    } else if strip_prefix_ascii_ci(key, "v42:").is_some() {
        crate::model::DeviceKind::V42Desktop
    } else if strip_prefix_ascii_ci(key, "uu:").is_some()
        || strip_prefix_ascii_ci(key, "uu-device:").is_some()
        || strip_prefix_ascii_ci(key, "uuyc:").is_some()
    {
        crate::model::DeviceKind::UuRemote
    } else if strip_prefix_ascii_ci(key, "phone:").is_some()
        || strip_prefix_ascii_ci(key, "android:").is_some()
    {
        crate::model::DeviceKind::AndroidPhone
    } else {
        crate::model::DeviceKind::LocalDisplay
    }
}

fn adapter_covers_domain(adapter: &dyn DeviceAdapter, domain: &PhysicalDomainKey) -> bool {
    match domain {
        PhysicalDomainKey::Local => adapter.owns_target("local:primary"),
        PhysicalDomainKey::Phone(serial) => {
            adapter.owns_target(&format!("phone:{serial}"))
                || adapter.owns_target(&format!("android:{serial}"))
        }
        PhysicalDomainKey::Remote(id) => adapter.owns_target(id),
        PhysicalDomainKey::Opaque(id) => adapter.owns_target(id),
    }
}

fn domain_to_target_key(domain: &PhysicalDomainKey) -> String {
    match domain {
        PhysicalDomainKey::Local => "local:primary".to_owned(),
        PhysicalDomainKey::Phone(serial) => format!("phone:{serial}"),
        PhysicalDomainKey::Remote(id) | PhysicalDomainKey::Opaque(id) => id.clone(),
    }
}

fn connect_params_fingerprint(
    address: Option<&str>,
    ssh_host: Option<&str>,
    session_id: Option<&str>,
    credential_ref: Option<&str>,
) -> u64 {
    let mut buf = String::new();
    buf.push_str(address.unwrap_or(""));
    buf.push('\0');
    buf.push_str(ssh_host.unwrap_or(""));
    buf.push('\0');
    buf.push_str(session_id.unwrap_or(""));
    buf.push('\0');
    if let Some(cred) = credential_ref {
        buf.push('1');
        buf.push('\0');
        buf.push_str(cred);
    } else {
        buf.push('0');
    }
    xxh3_64(buf.as_bytes())
}

struct InFlightConnect {
    operation_id: Uuid,
    params_fingerprint: u64,
    done_rx: watch::Receiver<Option<Result<TargetRecord, DeviceError>>>,
    waiter_count: usize,
    cancel: CancellationToken,
    /// Set to `true` ONLY when `disconnect_inner` or a newer operation explicitly
    /// supersedes this connect. When `false`, last-waiter cancellation MUST still
    /// converge the catalog out of `Connecting` back to `Detached`.
    superseded: Arc<AtomicBool>,
}

struct ProducerHandle {
    producer_id: Uuid,
    generation: u64,
    cancel: CancellationToken,
}

fn resolve_saved_effective_label(
    kind: DeviceKind,
    key: &str,
    saved_label: &str,
    existing_label: Option<&str>,
    discovered_label: Option<&str>,
) -> String {
    if kind == DeviceKind::AndroidPhone && crate::model::is_default_phone_display_name(saved_label, key) {
        if let Some(live) = discovered_label
            && !crate::model::is_default_phone_display_name(live, key)
        {
            return live.to_owned();
        }
        if let Some(cur) = existing_label
            && !crate::model::is_default_phone_display_name(cur, key)
        {
            return cur.to_owned();
        }
    }
    saved_label.to_owned()
}

enum CapturePurpose<'a> {
    Observe,
    Screen {
        generation: u64,
        max_edge: Option<u32>,
        last: &'a mut (u64, u32, u64),
    },
    After(EvidenceBaseline<'a>),
}

struct CatalogState {
    rev: u64,
    freshness: SnapshotFreshness,
    records: BTreeMap<String, TargetRecord>,
    selected_by_scope: BTreeMap<String, String>,
    captures: HashMap<String, CaptureHistory>,
    /// Last polling screen producer capture failure reason per target key (63a).
    last_screen_errors: HashMap<String, String>,
    /// Strictly monotonic highest `connection_generation` ever assigned to each target key
    /// so `Disconnect -> Refresh -> Connect` can never regress back to `(1, 1)` and resurrect
    /// stale bindings.
    max_generation_by_key: HashMap<String, u64>,
    /// Last discovery/refresh error per adapter_id (cleared on successful adapter refresh).
    adapter_errors: BTreeMap<String, String>,
    /// Last non-placeholder live label discovered per target key (e.g. Android ADB model),
    /// preserved across `reload_saved_devices_from_store` / `refresh_all` so saved auto-placeholders
    /// never overwrite live device model names.
    discovered_labels: HashMap<String, String>,
    history: VecDeque<(u64, WatchEvent)>,
    history_limit: usize,
}

impl CatalogState {
    fn new(history_limit: usize) -> Self {
        Self {
            rev: 0,
            freshness: SnapshotFreshness::Cold,
            records: BTreeMap::new(),
            selected_by_scope: BTreeMap::new(),
            captures: HashMap::new(),
            last_screen_errors: HashMap::new(),
            max_generation_by_key: HashMap::new(),
            adapter_errors: BTreeMap::new(),
            discovered_labels: HashMap::new(),
            history: VecDeque::new(),
            history_limit: history_limit.max(16),
        }
    }

    fn note_generation(&mut self, key: &str, gen_val: u64) -> u64 {
        let entry = self.max_generation_by_key.entry(key.to_owned()).or_insert(0);
        if gen_val > *entry {
            *entry = gen_val;
        }
        *entry
    }

    fn next_generation(&mut self, key: &str) -> u64 {
        let current_rec = self.records.get(key).map_or(0, |r| r.connection.generation);
        let floor = self
            .max_generation_by_key
            .get(key)
            .copied()
            .unwrap_or(0)
            .max(current_rec);
        let next = floor.saturating_add(1);
        self.max_generation_by_key.insert(key.to_owned(), next);
        next
    }
}

fn watch_event_rev(ev: &WatchEvent) -> Option<u64> {
    match ev {
        WatchEvent::Upsert { rev, .. }
        | WatchEvent::Remove { rev, .. }
        | WatchEvent::Selection { rev, .. }
        | WatchEvent::Emergency { rev, .. } => Some(*rev),
        WatchEvent::Reset { .. } => None,
    }
}

/// Subscription handle for directory `watch(after_rev)` events.
pub struct CatalogWatcher {
    backlog: VecDeque<WatchEvent>,
    rx: broadcast::Receiver<WatchEvent>,
    runtime: Arc<DeviceRuntime>,
    scope: String,
    /// Strictly monotonic revision floor: after emitting `Reset { snapshot }`,
    /// any queued delta with `rev <= min_rev` is skipped so revisions never regress.
    min_rev: u64,
}

impl CatalogWatcher {
    fn filter_event(&mut self, ev: WatchEvent) -> Option<WatchEvent> {
        match &ev {
            WatchEvent::Reset { snapshot } => {
                self.min_rev = self.min_rev.max(snapshot.rev);
                Some(ev)
            }
            _ => {
                if let Some(rev) = watch_event_rev(&ev) {
                    if rev <= self.min_rev {
                        return None;
                    }
                    self.min_rev = rev;
                }
                Some(ev)
            }
        }
    }

    /// Receive the next [`WatchEvent`]. If the consumer lagged behind the
    /// broadcast ring, returns `WatchEvent::Reset { snapshot }` to resync cleanly
    /// and never replays revisions older than or equal to `snapshot.rev`.
    pub async fn recv(&mut self) -> Option<WatchEvent> {
        while let Some(ev) = self.backlog.pop_front() {
            if let Some(out) = self.filter_event(ev) {
                return Some(out);
            }
        }
        loop {
            match self.rx.recv().await {
                Ok(ev) => {
                    if let Some(out) = self.filter_event(ev) {
                        return Some(out);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let snapshot = self.runtime.snapshot(&CatalogScope {
                        scope: self.scope.clone(),
                    });
                    self.min_rev = self.min_rev.max(snapshot.rev);
                    return Some(WatchEvent::Reset { snapshot });
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    pub fn try_recv(&mut self) -> Option<WatchEvent> {
        while let Some(ev) = self.backlog.pop_front() {
            if let Some(out) = self.filter_event(ev) {
                return Some(out);
            }
        }
        loop {
            match self.rx.try_recv() {
                Ok(ev) => {
                    if let Some(out) = self.filter_event(ev) {
                        return Some(out);
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    let snapshot = self.runtime.snapshot(&CatalogScope {
                        scope: self.scope.clone(),
                    });
                    self.min_rev = self.min_rev.max(snapshot.rev);
                    return Some(WatchEvent::Reset { snapshot });
                }
                Err(_) => return None,
            }
        }
    }
}

/// Single authoritative runtime for devices, leases, observations, and streams.
pub struct DeviceRuntime {
    self_ref: Weak<Self>,
    actions: ActionKernel,
    config: RuntimeConfig,
    store: Arc<dyn DeviceStore>,
    screen_hub: Arc<ScreenHub>,
    adapters: Arc<RwLock<Vec<Arc<dyn DeviceAdapter>>>>,
    #[cfg(feature = "android")]
    android_adapter: RwLock<Option<Arc<crate::adapters::AndroidDeviceAdapter>>>,
    catalog: Mutex<CatalogState>,
    watch_tx: broadcast::Sender<WatchEvent>,
    trace_tx: broadcast::Sender<crate::ActionTraceEvent>,
    #[cfg(feature = "ipc")]
    gesture_screens: Mutex<HashMap<(String, String), Vec<GestureScreen>>>,
    in_flight_connects: Mutex<HashMap<String, InFlightConnect>>,
    disconnect_quarantines: Mutex<HashMap<String, Vec<u64>>>,
    /// Unconfirmed held-input release records per target key (H3).
    cleanup_unconfirmed: Mutex<HashMap<String, Vec<CleanupUnconfirmedInfo>>>,
    /// Lease releases whose live adapter input release failed and may be retried by `lease_id` (H3).
    unconfirmed_lease_releases: Mutex<HashMap<u64, (String, Vec<PhysicalDomainKey>)>>,
    lifecycle_dedup: Arc<Mutex<DedupLedger<LifecycleReceipt>>>,
    credential_vault: CredentialVault,
    screen_producers: Mutex<HashMap<String, ProducerHandle>>,
    native_screen_producers: Mutex<HashMap<(String, MediaKind), ProducerHandle>>,
    on_local_policy_changed: RwLock<
        Option<Arc<dyn Fn(ControlPolicy) -> futures::future::BoxFuture<'static, ()> + Send + Sync>>,
    >,
    on_emergency_stop: RwLock<Option<Arc<dyn Fn(String) + Send + Sync>>>,
    last_persistence_error: Mutex<Option<String>>,
}

#[cfg(feature = "ipc")]
struct GestureScreen {
    subscription: Uuid,
    controls: HashSet<u64>,
}

impl DeviceRuntime {
    /// Subscribe to confirmed action trajectories independently of catalog revisions.
    pub fn watch_actions(&self) -> broadcast::Receiver<crate::ActionTraceEvent> {
        self.trace_tx.subscribe()
    }

    #[cfg(feature = "ipc")]
    pub(crate) fn register_gesture_screen(
        &self,
        binding: &Binding,
        session: &str,
        subscription: Uuid,
    ) {
        self.gesture_screens
            .lock()
            .entry((binding.key.clone(), session.trim().into()))
            .or_default()
            .push(GestureScreen {
                subscription,
                controls: HashSet::new(),
            });
    }

    #[cfg(feature = "ipc")]
    pub(crate) async fn close_gesture_screen(
        &self,
        target: &str,
        session: &str,
        subscription: Uuid,
    ) {
        let key = (target.to_owned(), session.trim().to_owned());
        let controls = {
            let mut screens = self.gesture_screens.lock();
            let Some(group) = screens.get_mut(&key) else {
                return;
            };
            let Some(index) = group.iter().position(|s| s.subscription == subscription) else {
                return;
            };
            let screen = group.remove(index);
            if group.is_empty() {
                screens.remove(&key);
            }
            screen.controls
        };
        for id in controls {
            self.end_gesture(target, session, Some("screen_eof".into()), Some(id))
                .await;
        }
    }

    /// Create a new [`DeviceRuntime`] backed by an in-memory store.
    #[must_use]
    pub fn new_in_memory() -> Arc<Self> {
        Self::with_store(
            Uuid::new_v4(),
            Arc::new(UnifiedDomainArbiter::new()),
            Arc::new(MemoryDeviceStore::new()),
        )
    }

    /// Create a [`DeviceRuntime`] sharing an explicit `runtime_instance`,
    /// [`UnifiedDomainArbiter`], and [`DeviceStore`].
    #[must_use]
    pub fn with_store(
        runtime_instance: Uuid,
        arbiter: Arc<UnifiedDomainArbiter>,
        store: Arc<dyn DeviceStore>,
    ) -> Arc<Self> {
        Self::with_store_and_config(runtime_instance, arbiter, store, RuntimeConfig::default())
    }

    /// Create a [`DeviceRuntime`] with explicit [`RuntimeConfig`] capacity/pacing knobs.
    #[must_use]
    pub fn with_store_and_config(
        runtime_instance: Uuid,
        arbiter: Arc<UnifiedDomainArbiter>,
        store: Arc<dyn DeviceStore>,
        config: RuntimeConfig,
    ) -> Arc<Self> {
        let hist_cap = config.watch_history_capacity.max(16);
        let (watch_tx, _) = broadcast::channel(hist_cap);
        let rt = Arc::new_cyclic(|weak| Self {
            self_ref: weak.clone(),
            actions: ActionKernel::new(runtime_instance, arbiter, config.dedup_capacity),
            config,
            store,
            screen_hub: Arc::new(ScreenHub::new()),
            adapters: Arc::new(RwLock::new(Vec::new())),
            #[cfg(feature = "android")]
            android_adapter: RwLock::new(None),
            catalog: Mutex::new(CatalogState::new(hist_cap)),
            watch_tx,
            trace_tx: broadcast::channel(hist_cap).0,
            #[cfg(feature = "ipc")]
            gesture_screens: Mutex::default(),
            in_flight_connects: Mutex::new(HashMap::new()),
            disconnect_quarantines: Mutex::new(HashMap::new()),
            cleanup_unconfirmed: Mutex::new(HashMap::new()),
            unconfirmed_lease_releases: Mutex::new(HashMap::new()),
            lifecycle_dedup: Arc::new(Mutex::new(DedupLedger::new(config.dedup_capacity))),
            credential_vault: CredentialVault::default(),
            screen_producers: Mutex::new(HashMap::new()),
            native_screen_producers: Mutex::new(HashMap::new()),
            on_local_policy_changed: RwLock::new(None),
            on_emergency_stop: RwLock::new(None),
            last_persistence_error: Mutex::new(None),
        });
        rt.load_persisted_state();
        rt
    }

    /// Inspect the last persistence load/save error (if any) instead of silently swallowing it.
    #[must_use]
    pub fn last_persistence_error(&self) -> Option<String> {
        self.last_persistence_error.lock().clone()
    }

    /// Register a zero-polling lazy hook invoked when a write claim encounters a
    /// `core:*` external holder conflict so the host can reclaim an exited
    /// TTL-less peer process before retrying once (F01).
    pub fn set_on_reclaim_stale_holders(
        &self,
        hook: Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>,
    ) {
        *self.actions.on_reclaim_stale_holders.write() = Some(hook);
    }

    fn load_persisted_state(&self) {
        match self.store.load_runtime_state() {
            Ok(state) => {
                // H7: Cross-restart zero ghost locks. Legacy `manual_locks` and
                // `emergency_latched` fields are accepted on deserialize for backward
                // compatibility with older `device-state.json` files, but NEVER
                // resurrected on startup. Only harmless preferences (`selected_by_scope`) apply.
                if state.emergency_latched || !state.manual_locks.is_empty() {
                    tracing::info!(
                        legacy_manual_locks = state.manual_locks.len(),
                        legacy_emergency_latched = state.emergency_latched,
                        "ignoring legacy persisted runtime control locks on fresh startup (H7)"
                    );
                }
                let mut cat = self.catalog.lock();
                cat.selected_by_scope = state
                    .selected_by_scope
                    .into_iter()
                    .map(|(k, v)| (normalize_scope(&k), v))
                    .collect();
            }
            Err(err) => {
                let msg = format!("failed to load persisted device runtime state: {err}");
                tracing::error!(%err, "failed to load persisted device runtime state");
                *self.last_persistence_error.lock() = Some(msg);
            }
        }
        match self.store.load_devices() {
            Ok(devices) => {
                let mut cat = self.catalog.lock();
                for dev in devices {
                    let domains = canonical_domains_for_target(&dev.key);
                    let control = self.actions.arbiter.effective_control_state(&domains);
                    cat.rev = cat.rev.saturating_add(1);
                    let rev = cat.rev;
                    let record = TargetRecord {
                        key: dev.key.clone(),
                        aliases: dev.serial.iter().cloned().collect(),
                        kind: dev.kind,
                        label: dev.label,
                        origin: TargetOrigin::Saved,
                        saved: true,
                        endpoints: dev.endpoints,
                        presence: TargetPresence::Configured,
                        connection: ConnectionState::default(),
                        caps: CapabilityState::default(),
                        last_verified_at_ms: None,
                        stale_since_ms: None,
                        geometry: None,
                        input_domains: domains,
                        control,
                        revision: rev,
                    };
                    cat.records.insert(dev.key, record);
                }
            }
            Err(err) => {
                let msg = format!("failed to load persisted saved devices: {err}");
                tracing::error!(%err, "failed to load persisted saved devices");
                *self.last_persistence_error.lock() = Some(msg);
            }
        }
    }

    fn persist_runtime_state(&self) -> Result<(), DeviceError> {
        // H7: Persist ONLY harmless preferences (`selected_by_scope`); runtime
        // `manual_locks` and `emergency_latched` are strictly in-memory per instance.
        let selected_by_scope = self.catalog.lock().selected_by_scope.clone();
        let state = RuntimePersistedState {
            selected_by_scope,
            manual_locks: BTreeMap::new(),
            emergency_latched: false,
            emergency_epoch: 0,
            emergency_reason: None,
        };
        if let Err(err) = self.store.save_runtime_state(&state) {
            let msg = format!("failed to persist device runtime state: {err}");
            tracing::error!(%err, "failed to persist device runtime state");
            *self.last_persistence_error.lock() = Some(msg);
            return Err(err);
        }
        *self.last_persistence_error.lock() = None;
        Ok(())
    }

    fn release_inputs_timeout(&self) -> Option<Duration> {
        (self.config.release_inputs_timeout_ms > 0)
            .then(|| Duration::from_millis(self.config.release_inputs_timeout_ms))
    }

    fn record_cleanup_unconfirmed(&self, info: CleanupUnconfirmedInfo) {
        let mut map = self.cleanup_unconfirmed.lock();
        let list = map.entry(info.target_key.clone()).or_default();
        list.retain(|existing| {
            !(existing.adapter_id == info.adapter_id && existing.owner_id == info.owner_id)
        });
        list.push(info);
    }

    fn clear_cleanup_unconfirmed_entry(&self, target_key: &str, adapter_id: &str, owner: Option<&str>) {
        let mut map = self.cleanup_unconfirmed.lock();
        if let Some(list) = map.get_mut(target_key) {
            list.retain(|existing| {
                existing.adapter_id != adapter_id || (owner.is_some() && existing.owner_id.as_deref() != owner)
            });
            if list.is_empty() {
                map.remove(target_key);
            }
        }
    }

    fn clear_cleanup_unconfirmed_for_target(&self, target_key: &str) {
        self.cleanup_unconfirmed.lock().remove(target_key);
        let domains = self.resolve_domains_for_target(target_key);
        self.unconfirmed_lease_releases
            .lock()
            .retain(|_, (_, doms)| !doms.iter().any(|d| domains.contains(d)));
    }

    /// Inspect any unconfirmed held-input cleanup diagnostics currently pending on `target_key` (H3).
    #[must_use]
    pub fn cleanup_unconfirmed(&self, target_key: &str) -> Vec<CleanupUnconfirmedInfo> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        self.cleanup_unconfirmed
            .lock()
            .get(&canonical)
            .cloned()
            .unwrap_or_default()
    }

    /// Inspect all unconfirmed held-input cleanup diagnostics across all targets (H3).
    #[must_use]
    pub fn all_cleanup_unconfirmed(&self) -> Vec<CleanupUnconfirmedInfo> {
        self.cleanup_unconfirmed
            .lock()
            .values()
            .flatten()
            .cloned()
            .collect()
    }

    /// Inspect the last polling screen capture failure recorded for `target_key` (63a).
    #[must_use]
    pub fn last_screen_error(&self, target_key: &str) -> Option<String> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        self.catalog.lock().last_screen_errors.get(&canonical).cloned()
    }

    /// Concurrently flush `release_inputs_for_target` across all `(adapter, target_key, owner_id)`
    /// pairs with the configured bounded timeout, recording honest `CleanupUnconfirmedInfo` on
    /// any adapter failure or timeout (H3).
    async fn flush_targets_concurrently(
        &self,
        jobs: Vec<(Arc<dyn DeviceAdapter>, String, Option<String>)>,
    ) -> (Vec<String>, Vec<CleanupUnconfirmedInfo>) {
        if jobs.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let timeout = self.release_inputs_timeout();
        let futs = jobs.into_iter().map(|(adapter, tkey, owner_id)| async move {
            let adapter_id = adapter.adapter_id().to_owned();
            let call = adapter.release_inputs_for_target(&tkey, owner_id.as_deref());
            let res = match timeout {
                Some(dur) => match tokio::time::timeout(dur, call).await {
                    Ok(inner) => inner,
                    Err(_) => Err(DeviceError::AdapterFailure {
                        message: format!(
                            "release_inputs_for_target timed out after {}ms",
                            dur.as_millis()
                        ),
                    }),
                },
                None => call.await,
            };
            (adapter_id, tkey, owner_id, res)
        });
        let results = join_all(futs).await;
        let mut released_adapters = Vec::new();
        let mut unconfirmed = Vec::new();
        for (adapter_id, tkey, owner_id, res) in results {
            match res {
                Ok(()) => {
                    self.clear_cleanup_unconfirmed_entry(&tkey, &adapter_id, owner_id.as_deref());
                    if !released_adapters.contains(&adapter_id) {
                        released_adapters.push(adapter_id);
                    }
                }
                Err(err) => {
                    let info = CleanupUnconfirmedInfo {
                        target_key: tkey,
                        adapter_id,
                        owner_id,
                        reason: err.to_string(),
                        recorded_at_ms: now_unix_ms(),
                    };
                    self.record_cleanup_unconfirmed(info.clone());
                    unconfirmed.push(info);
                }
            }
        }
        (released_adapters, unconfirmed)
    }

    /// Concurrently flush `release_all_inputs()` across every registered adapter with a
    /// bounded timeout so a slow remote never delays local desktop or phone key release (H3).
    async fn flush_all_adapters_concurrently(&self) -> (Vec<String>, Vec<CleanupUnconfirmedInfo>) {
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        if adapters.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let timeout = self.release_inputs_timeout();
        let futs = adapters.into_iter().map(|adapter| async move {
            let adapter_id = adapter.adapter_id().to_owned();
            let call = adapter.release_all_inputs();
            let res = match timeout {
                Some(dur) => match tokio::time::timeout(dur, call).await {
                    Ok(inner) => inner,
                    Err(_) => Err(DeviceError::AdapterFailure {
                        message: format!(
                            "release_all_inputs timed out after {}ms",
                            dur.as_millis()
                        ),
                    }),
                },
                None => call.await,
            };
            (adapter_id, res)
        });
        let results = join_all(futs).await;
        let mut released_adapters = Vec::new();
        let mut unconfirmed = Vec::new();
        for (adapter_id, res) in results {
            match res {
                Ok(()) => {
                    if !released_adapters.contains(&adapter_id) {
                        released_adapters.push(adapter_id);
                    }
                }
                Err(err) => {
                    let info = CleanupUnconfirmedInfo {
                        target_key: "*".to_owned(),
                        adapter_id,
                        owner_id: None,
                        reason: err.to_string(),
                        recorded_at_ms: now_unix_ms(),
                    };
                    self.record_cleanup_unconfirmed(info.clone());
                    unconfirmed.push(info);
                }
            }
        }
        (released_adapters, unconfirmed)
    }

    /// Immediately retry targeted held-input release for `target_key` (H3 recovery path).
    pub async fn retry_release_inputs(&self, target_key: &str) -> Result<Vec<String>, DeviceError> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        let domains = self.resolve_domains_for_target(&canonical);
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        let mut jobs = Vec::new();
        let mut seen: HashSet<(String, String)> = HashSet::new();
        let mut target_keys = vec![canonical.clone()];
        for d in &domains {
            let tk = domain_to_target_key(d);
            if !target_keys.contains(&tk) {
                target_keys.push(tk);
            }
        }
        let pending: Vec<_> = target_keys
            .iter()
            .flat_map(|key| self.cleanup_unconfirmed(key))
            .collect();
        if pending.is_empty() {
            for key in &target_keys {
                for adapter in &adapters {
                    if adapter.owns_target(key) && seen.insert((adapter.adapter_id().to_owned(), key.clone())) {
                        jobs.push((Arc::clone(adapter), key.clone(), None));
                    }
                }
            }
        } else {
            // A failed panel cleanup must never release a second owner's held input.
            for entry in pending {
                let Some(adapter) = adapters.iter().find(|a| a.adapter_id() == entry.adapter_id) else {
                    return Err(DeviceError::AdapterFailure {
                        message: format!("cleanup_unconfirmed: adapter {} no longer available", entry.adapter_id),
                    });
                };
                jobs.push((Arc::clone(adapter), entry.target_key, entry.owner_id));
            }
        }
        let (released, unconfirmed) = self.flush_targets_concurrently(jobs).await;
        if let Some(first) = unconfirmed.first() {
            return Err(DeviceError::AdapterFailure {
                message: format!(
                    "cleanup_unconfirmed on '{}' ({}): {}",
                    first.target_key, first.adapter_id, first.reason
                ),
            });
        }
        self.clear_cleanup_unconfirmed_for_target(&canonical);
        if let Some(qids) = self.disconnect_quarantines.lock().remove(&canonical) {
            for qid in qids {
                self.actions.arbiter.release_quarantine(qid);
            }
        }
        Ok(released)
    }

    fn enter_operation(&self) -> Result<tokio_util::task::task_tracker::TaskTrackerToken, DeviceError> {
        let guard = self.actions.tasks.token();
        if self.actions.stopping.is_cancelled() {
            return Err(DeviceError::Cancelled {
                reason: "device runtime disposed".into(),
            });
        }
        Ok(guard)
    }

    pub(crate) fn begin_shutdown(&self) {
        self.actions.stopping.cancel();
        self.actions.tasks.close();
    }

    /// Deterministically stop all screen producers, cancel in-flight connects, and
    /// release/disconnect active targets across registered adapters (used by `DeviceHost::dispose`).
    pub async fn shutdown_all_adapters(&self) -> Vec<String> {
        self.begin_shutdown();
        // 1. Cancel all in-flight connects.
        let connects: Vec<InFlightConnect> = self
            .in_flight_connects
            .lock()
            .drain()
            .map(|(_, entry)| entry)
            .collect();
        for entry in connects {
            entry.superseded.store(true, Ordering::Release);
            entry.cancel.cancel();
        }
        // 2. Stop all polling & native screen producers.
        let poll_handles: Vec<ProducerHandle> = self
            .screen_producers
            .lock()
            .drain()
            .map(|(_, h)| h)
            .collect();
        for h in poll_handles {
            h.cancel.cancel();
        }
        let native_handles: Vec<ProducerHandle> = self
            .native_screen_producers
            .lock()
            .drain()
            .map(|(_, h)| h)
            .collect();
        for h in native_handles {
            h.cancel.cancel();
        }
        self.actions.tasks.wait().await;
        self.screen_hub.close_all_consumers();
        self.actions.arbiter.as_contract().revoke_runtime_grants();
        // 3. Concurrently release held inputs & disconnect ready targets.
        let active_keys: Vec<String> = {
            let cat = self.catalog.lock();
            cat.records
                .iter()
                .filter(|(_, r)| {
                    matches!(
                        r.connection.phase,
                        ConnectionPhase::Ready | ConnectionPhase::Connecting | ConnectionPhase::Verifying
                    )
                })
                .map(|(k, _)| k.clone())
                .collect()
        };
        let timeout = self.release_inputs_timeout();
        let (_, unconfirmed) = self.flush_all_adapters_concurrently().await;
        let mut disconnect_futs = Vec::new();
        for key in active_keys {
            if let Some(adapter) = self.find_adapter(&key) {
                let k = key.clone();
                disconnect_futs.push(async move {
                    let call = adapter.disconnect(&k, CancellationToken::new());
                    match timeout {
                        Some(dur) => match tokio::time::timeout(dur, call).await {
                            Ok(Ok(())) => None,
                            Ok(Err(err)) => Some(format!("{k}: {err}")),
                            Err(_) => Some(format!(
                                "{k}: disconnect timed out after {}ms",
                                dur.as_millis()
                            )),
                        },
                        None => match call.await {
                            Ok(()) => None,
                            Err(err) => Some(format!("{k}: {err}")),
                        },
                    }
                });
            }
        }
        let mut errors: Vec<String> = join_all(disconnect_futs).await.into_iter().flatten().collect();
        for u in unconfirmed {
            errors.push(format!("{}: {}", u.adapter_id, u.reason));
        }
        self.adapters.write().clear();
        #[cfg(feature = "android")]
        self.android_adapter.write().take();
        errors
    }

    /// Register an async host callback fired whenever `set_control_policy` updates the
    /// local desktop domain (used by Form B `resident_daemon` to sync `CoreControlHandle`).
    pub fn set_on_local_policy_changed(
        &self,
        cb: Arc<dyn Fn(ControlPolicy) -> futures::future::BoxFuture<'static, ()> + Send + Sync>,
    ) {
        *self.on_local_policy_changed.write() = Some(cb);
    }

    /// Register a host callback fired whenever `emergency_stop` latches (used by
    /// Form B `resident_daemon` to stop the core control owner as well).
    pub fn set_on_emergency_stop(&self, cb: Arc<dyn Fn(String) + Send + Sync>) {
        *self.on_emergency_stop.write() = Some(cb);
    }

    /// Update the local desktop coexistence policy from the host side without
    /// re-invoking the host callback (prevents ping-pong loops on hot config reload).
    pub fn sync_local_policy_from_host(&self, policy: ControlPolicy) -> ControlState {
        let state = self.actions.arbiter.set_policy(PhysicalDomainKey::Local, policy);
        self.sync_control_into_catalog(&[PhysicalDomainKey::Local]);
        state
    }

    /// Update the local desktop execution mode (`Standard` / `StepConfirm` / `DryRun` / `Guide`)
    /// across registered adapters and immediately refresh local target capabilities in the catalog.
    pub fn set_local_execution_mode(&self, mode: ExecutionMode) {
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        for adapter in &adapters {
            adapter.set_execution_mode(mode);
        }
        let allow_input = matches!(mode, ExecutionMode::Standard);
        let mut events = Vec::new();
        {
            let mut cat = self.catalog.lock();
            let local_keys: Vec<String> = cat
                .records
                .iter()
                .filter(|(_, r)| r.input_domains.contains(&PhysicalDomainKey::Local))
                .map(|(k, _)| k.clone())
                .collect();
            for key in local_keys {
                cat.rev = cat.rev.saturating_add(1);
                let rev = cat.rev;
                if let Some(rec) = cat.records.get_mut(&key) {
                    let is_mode_reason = |r: &str| {
                        matches!(
                            r,
                            "dry_run_mode"
                                | "guide_mode"
                                | "step_confirm_requires_approval"
                                | "execution_mode_readonly"
                        )
                    };
                    let mode_reason = match mode {
                        ExecutionMode::DryRun => "dry_run_mode",
                        ExecutionMode::Guide => "guide_mode",
                        ExecutionMode::StepConfirm => "step_confirm_requires_approval",
                        _ => "execution_mode_readonly",
                    };
                    // Apply execution-mode gating to every write capability (`input` for local
                    // displays, `act` for UU foreground windows sharing `PhysicalDomainKey::Local`).
                    for write_cap in ["input", "act"] {
                        let supports_cap = rec.kind != crate::model::DeviceKind::LocalWindow
                            && rec.caps.supported.iter().any(|c| c == write_cap);
                        if !supports_cap {
                            continue;
                        }
                        if allow_input {
                            if rec
                                .caps
                                .blocked_by
                                .get(write_cap)
                                .is_some_and(|r| is_mode_reason(r))
                            {
                                rec.caps.blocked_by.remove(write_cap);
                                if !rec.caps.usable.iter().any(|c| c == write_cap) {
                                    rec.caps.usable.push(write_cap.to_owned());
                                }
                            }
                        } else {
                            rec.caps.usable.retain(|c| c != write_cap);
                            let has_intrinsic_block = rec
                                .caps
                                .blocked_by
                                .get(write_cap)
                                .is_some_and(|r| !is_mode_reason(r));
                            if !has_intrinsic_block {
                                rec.caps
                                    .blocked_by
                                    .insert(write_cap.to_owned(), mode_reason.to_owned());
                            }
                        }
                    }
                    rec.revision = rev;
                    let ev = WatchEvent::Upsert {
                        rev,
                        record: rec.clone(),
                    };
                    Self::push_history(&mut cat, ev.clone());
                    events.push(ev);
                }
            }
        }
        for ev in events {
            let _ = self.watch_tx.send(ev);
        }
    }

    /// Re-read `[targets.devices.*]` from `DeviceStore` (called on host hot-config
    /// reload) so edits/additions/deletions to saved devices take effect immediately
    /// without losing live connection/geometry state of online targets (F09).
    pub fn reload_saved_devices_from_store(&self) -> Result<(), DeviceError> {
        let saved_devices = self.store.load_devices()?;
        let mut saved_map: HashMap<String, SavedDeviceRecord> = HashMap::new();
        for dev in saved_devices {
            saved_map.insert(dev.key.clone(), dev);
        }

        let mut events = Vec::new();
        let resolved_saved_domains: HashMap<String, Vec<PhysicalDomainKey>> = saved_map
            .keys()
            .map(|k| (k.clone(), self.resolve_domains_for_target(k)))
            .collect();
        {
            let mut cat = self.catalog.lock();
            // 1. Update or remove previously-saved entries.
            let existing_saved_keys: Vec<String> = cat
                .records
                .iter()
                .filter(|(_, r)| r.saved)
                .map(|(k, _)| k.clone())
                .collect();
            for key in existing_saved_keys {
                if let Some(dev) = saved_map.remove(&key) {
                    let discovered_label = cat.discovered_labels.get(&key).map(String::as_str);
                    let effective_label = resolve_saved_effective_label(
                        dev.kind,
                        &key,
                        &dev.label,
                        cat.records.get(&key).map(|r| r.label.as_str()),
                        discovered_label,
                    );
                    let changed = cat.records.get(&key).is_some_and(|rec| {
                        rec.label != effective_label
                            || rec.endpoints != dev.endpoints
                            || rec.kind != dev.kind
                    });
                    if changed {
                        cat.rev = cat.rev.saturating_add(1);
                        let rev = cat.rev;
                        if let Some(rec) = cat.records.get_mut(&key) {
                            rec.label = effective_label;
                            rec.endpoints = dev.endpoints;
                            rec.kind = dev.kind;
                            rec.revision = rev;
                            let ev = WatchEvent::Upsert {
                                rev,
                                record: rec.clone(),
                            };
                            Self::push_history(&mut cat, ev.clone());
                            events.push(ev);
                        }
                    }
                } else {
                    // Removed from disk config.
                    let is_saved_only = cat
                        .records
                        .get(&key)
                        .is_some_and(|r| r.origin == TargetOrigin::Saved && r.connection.phase != ConnectionPhase::Ready);
                    if is_saved_only {
                        cat.records.remove(&key);
                        cat.selected_by_scope.retain(|_, v| v != &key);
                        cat.rev = cat.rev.saturating_add(1);
                        let ev = WatchEvent::Remove {
                            rev: cat.rev,
                            key,
                        };
                        Self::push_history(&mut cat, ev.clone());
                        events.push(ev);
                    } else if cat.records.contains_key(&key) {
                        cat.rev = cat.rev.saturating_add(1);
                        let rev = cat.rev;
                        if let Some(rec) = cat.records.get_mut(&key) {
                            rec.saved = false;
                            rec.revision = rev;
                            let ev = WatchEvent::Upsert {
                                rev,
                                record: rec.clone(),
                            };
                            Self::push_history(&mut cat, ev.clone());
                            events.push(ev);
                        }
                    }
                }
            }

            // 2. Insert newly added saved devices.
            for (_, dev) in saved_map {
                let domains = resolved_saved_domains
                    .get(&dev.key)
                    .cloned()
                    .unwrap_or_else(|| canonical_domains_for_target(&dev.key));
                let control = self.actions.arbiter.effective_control_state(&domains);
                cat.rev = cat.rev.saturating_add(1);
                let rev = cat.rev;
                let discovered_label = cat.discovered_labels.get(&dev.key).cloned();
                let record = match cat.records.get_mut(&dev.key) {
                    Some(rec) => {
                        let effective_label = resolve_saved_effective_label(
                            dev.kind,
                            &dev.key,
                            &dev.label,
                            Some(&rec.label),
                            discovered_label.as_deref(),
                        );
                        rec.saved = true;
                        rec.label = effective_label;
                        rec.endpoints = dev.endpoints;
                        rec.revision = rev;
                        rec.clone()
                    }
                    None => {
                        let rec = TargetRecord {
                            key: dev.key.clone(),
                            aliases: dev.serial.iter().cloned().collect(),
                            kind: dev.kind,
                            label: dev.label,
                            origin: TargetOrigin::Saved,
                            saved: true,
                            endpoints: dev.endpoints,
                            presence: TargetPresence::Configured,
                            connection: ConnectionState::default(),
                            caps: CapabilityState::default(),
                            last_verified_at_ms: None,
                            stale_since_ms: None,
                            geometry: None,
                            input_domains: domains,
                            control,
                            revision: rev,
                        };
                        cat.records.insert(dev.key, rec.clone());
                        rec
                    }
                };
                let ev = WatchEvent::Upsert { rev, record };
                Self::push_history(&mut cat, ev.clone());
                events.push(ev);
            }
        }
        for ev in events {
            let _ = self.watch_tx.send(ev);
        }
        Ok(())
    }

    /// Dynamically compute currently active device IPC capabilities based on
    /// registered adapters and live write mode.
    #[must_use]
    pub fn advertised_capabilities(&self) -> Vec<String> {
        let mut caps = vec![
            "catalog.snapshot.l0".to_owned(),
            "catalog.watch.v1".to_owned(),
            "lifecycle.v1".to_owned(),
            "arbiter.physical_domains.v1".to_owned(),
            "control.takeover.v1".to_owned(),
            "control.emergency_stop.v1".to_owned(),
            "observe.passive_isolated.v1".to_owned(),
            "screen.dive_screen_v2".to_owned(),
            "credentials.transient_ref.v1".to_owned(),
        ];
        let adapters = self.adapters.read();
        for adapter in adapters.iter() {
            for &cap in adapter.capabilities() {
                if !caps.iter().any(|existing| existing == cap) {
                    caps.push(cap.to_owned());
                }
            }
        }
        caps
    }

    /// Issue an opaque, process-local, single-use credential reference stored
    /// exclusively in RAM (never written to `legacy.toml`, `device-state.json`, or logs).
    pub fn issue_credential_ref(
        &self,
        secret: String,
        purpose: Option<String>,
        ttl_ms: Option<u64>,
    ) -> Result<IssuedCredentialRef, DeviceError> {
        self.credential_vault.issue(secret, purpose, ttl_ms)
    }

    /// Consume a previously issued `credential_ref` at most once and return its
    /// zeroizing secret buffer.
    pub fn consume_credential_ref(
        &self,
        credential_ref: &str,
    ) -> Result<Zeroizing<String>, DeviceError> {
        self.credential_vault.consume(credential_ref)
    }

    #[must_use]
    pub fn runtime_instance(&self) -> Uuid {
        self.actions.runtime_instance
    }

    #[must_use]
    pub fn config(&self) -> RuntimeConfig {
        self.config
    }

    #[must_use]
    pub fn arbiter(&self) -> Arc<UnifiedDomainArbiter> {
        Arc::clone(&self.actions.arbiter)
    }

    #[must_use]
    pub fn domain_arbiter(&self) -> Arc<dyn DomainArbiter> {
        Arc::clone(&self.actions.arbiter) as Arc<dyn DomainArbiter>
    }

    #[must_use]
    pub fn screen_hub(&self) -> Arc<ScreenHub> {
        Arc::clone(&self.screen_hub)
    }

    #[must_use]
    pub fn store(&self) -> Arc<dyn DeviceStore> {
        Arc::clone(&self.store)
    }

    /// Register a pluggable [`DeviceAdapter`] (e.g. `LocalDesktopAdapter`).
    /// Registers an [`AndroidDeviceAdapter`] and retains a typed handle so all in-process
    /// phone entrypoints and hot-config reload share the single authoritative Android session.
    #[cfg(feature = "android")]
    pub fn register_android_adapter(&self, adapter: Arc<crate::adapters::AndroidDeviceAdapter>) {
        *self.android_adapter.write() = Some(Arc::clone(&adapter));
        self.register_adapter(adapter);
    }

    /// Returns the registered [`AndroidDeviceAdapter`], if mounted on this runtime.
    #[cfg(feature = "android")]
    #[must_use]
    pub fn android_adapter(&self) -> Option<Arc<crate::adapters::AndroidDeviceAdapter>> {
        self.android_adapter.read().clone()
    }

    /// Hot-updates [`AndroidAdapterConfig`] on the mounted [`AndroidDeviceAdapter`], returning
    /// `true` if an Android adapter is registered.
    #[cfg(feature = "android")]
    pub fn update_android_config(
        &self,
        config: crate::adapters::android::AndroidAdapterConfig,
    ) -> bool {
        if let Some(adapter) = self.android_adapter() {
            adapter.update_config(config);
            true
        } else {
            false
        }
    }

    pub fn register_adapter(&self, adapter: Arc<dyn DeviceAdapter>) {
        adapter.bind_runtime(self.self_ref.clone());
        self.adapters.write().push(Arc::clone(&adapter));
        // Reconcile input_domains for any pre-loaded saved targets owned by this adapter
        // so aliases immediately share the canonical physical domain before connect.
        let owned_keys: Vec<String> = {
            let cat = self.catalog.lock();
            cat.records
                .keys()
                .filter(|k| adapter.owns_target(k))
                .cloned()
                .collect()
        };
        let updates: Vec<(String, Vec<PhysicalDomainKey>)> = owned_keys
            .into_iter()
            .filter_map(|k| {
                adapter
                    .resolved_input_domains(&k)
                    .map(|d| (k, d))
            })
            .collect();
        if !updates.is_empty() {
            let mut cat = self.catalog.lock();
            for (k, domains) in updates {
                if let Some(rec) = cat.records.get_mut(&k) {
                    rec.input_domains = domains;
                    rec.control = self.actions.arbiter.effective_control_state(&rec.input_domains);
                }
            }
        }
    }

    /// Single authoritative physical-domain resolver for `target_key`.
    ///
    /// Queries the owning adapter's [`DeviceAdapter::resolved_input_domains`] first so
    /// aliases (`vnc:work-alias`, `phone:auto`) collapse onto the exact same physical
    /// domain as their canonical endpoint/serial; falls back to the catalog record's
    /// recorded `input_domains`, and finally to `canonical_domains_for_target`.
    fn resolve_domains_for_target(&self, target_key: &str) -> Vec<PhysicalDomainKey> {
        if let Some(adapter) = self.find_adapter(target_key)
            && let Some(domains) = adapter.resolved_input_domains(target_key)
        {
            return domains;
        }
        let catalog_key = {
            let cat = self.catalog.lock();
            if let Some(rec) = cat.records.get(target_key)
                && !rec.input_domains.is_empty()
            {
                return rec.input_domains.clone();
            }
            Self::resolve_target_key_locked(&cat, target_key)
        };
        if let Some(resolved_key) = catalog_key {
            if let Some(adapter) = self.find_adapter(&resolved_key)
                && let Some(domains) = adapter.resolved_input_domains(&resolved_key)
            {
                return domains;
            }
            let cat = self.catalog.lock();
            if let Some(rec) = cat.records.get(&resolved_key)
                && !rec.input_domains.is_empty()
            {
                return rec.input_domains.clone();
            }
            return canonical_domains_for_target(&resolved_key);
        }
        canonical_domains_for_target(target_key)
    }

    /// Seed or update a target record directly (useful for saved devices or tests).
    pub fn upsert_record(&self, mut record: TargetRecord) -> TargetRecord {
        let adapter = self.find_adapter(&record.key);
        if let Some(adapter) = &adapter
            && let Some(domains) = adapter.resolved_input_domains(&record.key)
        {
            record.input_domains = domains;
        } else if record.input_domains.is_empty() {
            record.input_domains = canonical_domains_for_target(&record.key);
        }
        let mut cat = self.catalog.lock();
        cat.rev = cat.rev.saturating_add(1);
        record.revision = cat.rev;
        record.control = self.actions.arbiter.effective_control_state(&record.input_domains);
        let monotonic_gen = cat.note_generation(&record.key, record.connection.generation);
        if record.connection.generation < monotonic_gen {
            record.connection.generation = monotonic_gen;
        }
        if let Some(previous) = cat.records.get(&record.key) {
            let same_generation = previous.connection.generation == record.connection.generation;
            if same_generation
                && previous.connection.phase == ConnectionPhase::Ready
                && record.connection.phase == ConnectionPhase::Ready
                && record.geometry.is_none()
                && previous.connection.live_ref.is_some()
                && previous.connection.live_ref == record.connection.live_ref
            {
                record.geometry = previous.geometry.clone();
            }
            if let (Some(old), Some(new)) = (&previous.geometry, &mut record.geometry) {
                let changed = GeometrySignature::from_geometry(old) != GeometrySignature::from_geometry(new);
                new.rev = if changed {
                    old.rev.saturating_add(1)
                } else {
                    old.rev.max(1)
                };
                if changed && same_generation {
                    self.screen_hub
                        .rebind_geometry_for_generation(&record.key, record.connection.generation, new);
                }
            }
            if !same_generation
                || previous.geometry != record.geometry
                || record.connection.phase != ConnectionPhase::Ready
            {
                cat.captures.remove(&record.key);
                if let Some(adapter) = adapter {
                    adapter.commit_writer(&record.key, None);
                }
            }
        }
        let event = WatchEvent::Upsert {
            rev: cat.rev,
            record: record.clone(),
        };
        cat.records.insert(record.key.clone(), record.clone());
        Self::push_history(&mut cat, event.clone());
        drop(cat);
        let _ = self.watch_tx.send(event);
        record
    }

    /// Save a non-secret device record into `DeviceStore` and publish it to the catalog.
    pub fn save_device(&self, saved: SavedDeviceRecord) -> Result<TargetRecord, DeviceError> {
        self.store.upsert_device(saved.clone())?;
        let domains = self.resolve_domains_for_target(&saved.key);
        let control = self.actions.arbiter.effective_control_state(&domains);
        let (existing, discovered_label) = {
            let cat = self.catalog.lock();
            (
                cat.records.get(&saved.key).cloned(),
                cat.discovered_labels.get(&saved.key).cloned(),
            )
        };
        let record = match existing {
            Some(mut rec) => {
                let effective_label = resolve_saved_effective_label(
                    saved.kind,
                    &saved.key,
                    &saved.label,
                    Some(&rec.label),
                    discovered_label.as_deref(),
                );
                rec.saved = true;
                rec.label = effective_label;
                rec.endpoints = saved.endpoints;
                rec
            }
            None => TargetRecord {
                key: saved.key.clone(),
                aliases: saved.serial.into_iter().collect(),
                kind: saved.kind,
                label: saved.label,
                origin: TargetOrigin::Saved,
                saved: true,
                endpoints: saved.endpoints,
                presence: TargetPresence::Configured,
                connection: ConnectionState::default(),
                caps: CapabilityState::default(),
                last_verified_at_ms: None,
                stale_since_ms: None,
                geometry: None,
                input_domains: domains,
                control,
                revision: 0,
            },
        };
        Ok(self.upsert_record(record))
    }

    fn push_history(cat: &mut CatalogState, event: WatchEvent) {
        let rev = cat.rev;
        if cat.history.len() >= cat.history_limit {
            cat.history.pop_front();
        }
        cat.history.push_back((rev, event));
    }

    fn resolve_target_key_locked(cat: &CatalogState, raw: &str) -> Option<String> {
        let canonical = canonicalize_target_key(raw);
        if cat.records.contains_key(&canonical) {
            return Some(canonical);
        }
        let trimmed = raw.trim();
        if cat.records.contains_key(trimmed) {
            return Some(trimmed.to_owned());
        }
        for rec in cat.records.values() {
            if rec
                .aliases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(trimmed) || a.eq_ignore_ascii_case(&canonical))
            {
                return Some(rec.key.clone());
            }
        }
        None
    }

    fn find_adapter(&self, target_key: &str) -> Option<Arc<dyn DeviceAdapter>> {
        self.adapters
            .read()
            .iter()
            .find(|a| a.owns_target(target_key))
            .cloned()
    }

    /// Surface 1 (L0): Instant zero-probe snapshot of the current device catalog.
    #[must_use]
    pub fn snapshot(&self, scope: &CatalogScope) -> SnapshotResponse {
        let scope_name = normalize_scope(&scope.scope);
        let cat = self.catalog.lock();
        let selected = cat.selected_by_scope.get(&scope_name).cloned();
        let records: Vec<TargetRecord> = cat
            .records
            .values()
            .map(|r| {
                let mut cloned = r.clone();
                cloned.control = self.actions.arbiter.effective_control_state(&cloned.input_domains);
                cloned
            })
            .collect();
        SnapshotResponse {
            runtime_instance: self.actions.runtime_instance,
            rev: cat.rev,
            selected,
            records,
            freshness: cat.freshness,
            emergency_latched: self.actions.arbiter.is_emergency_latched(),
            emergency_epoch: self.actions.arbiter.emergency_epoch(),
            adapter_errors: cat.adapter_errors.clone(),
        }
    }

    /// Surface 1: Subscribe to directory updates after `after_rev` (emitting an
    /// immediate `WatchEvent::Reset` if `after_rev` fell behind retained history,
    /// and filtering all subsequent events with `rev <= reset.snapshot.rev`).
    #[must_use]
    pub fn watch(self: &Arc<Self>, after_rev: u64, scope: &CatalogScope) -> CatalogWatcher {
        let scope_name = normalize_scope(&scope.scope);
        let normalized_scope = CatalogScope {
            scope: scope_name.clone(),
        };
        let rx = self.watch_tx.subscribe();
        let mut backlog = VecDeque::new();
        let mut min_rev = after_rev;
        {
            let cat = self.catalog.lock();
            if after_rev > cat.rev {
                drop(cat);
                let snap = self.snapshot(&normalized_scope);
                min_rev = snap.rev;
                backlog.push_back(WatchEvent::Reset { snapshot: snap });
            } else if after_rev < cat.rev {
                let oldest_retained = cat.history.front().map(|(r, _)| *r).unwrap_or(0);
                if oldest_retained == 0 || oldest_retained > after_rev.saturating_add(1) {
                    drop(cat);
                    let snap = self.snapshot(&normalized_scope);
                    min_rev = snap.rev;
                    backlog.push_back(WatchEvent::Reset { snapshot: snap });
                } else {
                    for (rev, ev) in &cat.history {
                        if *rev > after_rev {
                            backlog.push_back(ev.clone());
                        }
                    }
                }
            }
        }
        CatalogWatcher {
            backlog,
            rx,
            runtime: Arc::clone(self),
            scope: scope_name,
            min_rev,
        }
    }

    /// Record a discovery/refresh failure for `adapter_id`, marking the catalog stale while
    /// preserving the last valid target records so hot callers surface real diagnostics.
    pub fn note_adapter_refresh_error(&self, adapter_id: &str, message: impl Into<String>) {
        let mut cat = self.catalog.lock();
        cat.adapter_errors
            .insert(adapter_id.to_owned(), message.into());
        cat.freshness = SnapshotFreshness::Stale;
    }

    /// Explicitly refresh a single registered adapter by `adapter_id` without waiting
    /// on slower external adapters (e.g. refresh `"local-desktop"` before opening IPC
    /// while remote/phone discovery runs concurrently in the background).
    pub async fn refresh_adapter(
        &self,
        adapter_id: &str,
        cancel: CancellationToken,
    ) -> Result<SnapshotResponse, DeviceError> {
        let adapter = self
            .adapters
            .read()
            .iter()
            .find(|a| a.adapter_id() == adapter_id)
            .cloned()
            .ok_or_else(|| DeviceError::TargetNotFound {
                target: adapter_id.to_owned(),
            })?;
        match adapter.discover_targets(cancel).await {
            Ok(records) => {
                self.apply_adapter_discovery(&adapter, records);
                Ok(self.snapshot(&CatalogScope::default()))
            }
            Err(err) => {
                self.note_adapter_refresh_error(adapter_id, err.to_string());
                Err(err)
            }
        }
    }

    fn apply_adapter_discovery(
        &self,
        adapter: &Arc<dyn DeviceAdapter>,
        records: Vec<TargetRecord>,
    ) {
        let mut seen_keys: HashSet<String> = HashSet::new();
        for mut rec in records {
            seen_keys.insert(rec.key.clone());
            let (existing, floor_gen, prev_discovered_label) = {
                let mut cat = self.catalog.lock();
                let prev_disc = if rec.kind == DeviceKind::AndroidPhone
                    && !crate::model::is_default_phone_display_name(&rec.label, &rec.key)
                {
                    cat.discovered_labels
                        .insert(rec.key.clone(), rec.label.clone())
                } else {
                    cat.discovered_labels.get(&rec.key).cloned()
                };
                (
                    cat.records.get(&rec.key).cloned(),
                    cat.max_generation_by_key.get(&rec.key).copied().unwrap_or(0),
                    prev_disc,
                )
            };
            let mut generation_advanced = false;
            if let Some(old) = existing {
                if old.saved {
                    rec.saved = true;
                    if rec.endpoints.is_empty() {
                        rec.endpoints = old.endpoints;
                    }
                    if rec.kind == DeviceKind::AndroidPhone
                        && !crate::model::is_default_phone_display_name(&old.label, &rec.key)
                        && prev_discovered_label.as_deref() != Some(old.label.as_str())
                    {
                        rec.label = old.label;
                    }
                }
                let prev_gen = old.connection.generation.max(floor_gen);
                let both_ready = old.connection.phase == ConnectionPhase::Ready
                    && rec.connection.phase == ConnectionPhase::Ready;
                let same_live_session = both_ready
                    && old.connection.live_ref.is_some()
                    && old.connection.live_ref == rec.connection.live_ref;
                let live_ref_changed = both_ready
                    && old.connection.live_ref.is_some()
                    && rec.connection.live_ref.is_some()
                    && old.connection.live_ref != rec.connection.live_ref;
                if same_live_session {
                    // Preserve the target's existing generation across idempotent Refresh
                    // so unrelated peer connects never break active streams or bindings.
                    rec.connection.generation = prev_gen;
                    // A02: Preserve negotiated `blocked_by` capabilities on the same live session
                    // (e.g. `stream` blocked when scrcpy fell back to ADB) when a static discovery
                    // refresh omits `blocked_by` without negotiating a new stream-capable transport.
                    if !old.caps.blocked_by.is_empty() && rec.caps.blocked_by.is_empty() {
                        let same_transport = old.connection.transport == rec.connection.transport;
                        for (cap, reason) in &old.caps.blocked_by {
                            if cap == "stream"
                                && !same_transport
                                && rec.caps.usable.iter().any(|u| u == "stream")
                            {
                                continue;
                            }
                            rec.caps.blocked_by.insert(cap.clone(), reason.clone());
                            rec.caps.usable.retain(|u| u != cap);
                        }
                    }
                } else if live_ref_changed {
                    rec.connection.generation = rec
                        .connection
                        .generation
                        .max(prev_gen.saturating_add(1));
                    generation_advanced = true;
                } else if rec.connection.generation < prev_gen {
                    rec.connection.generation = prev_gen;
                } else if both_ready && rec.connection.generation > old.connection.generation {
                    generation_advanced = true;
                }
            } else if rec.connection.generation < floor_gen {
                rec.connection.generation = floor_gen;
            }
            let new_key = rec.key.clone();
            let new_gen = rec.connection.generation;
            self.upsert_record(rec);
            if generation_advanced {
                let _ = self.screen_hub.emit_lost(&new_key, "generation_changed");
                self.screen_hub.clear_lost(&new_key, new_gen);
                if let Some(qids) = self.disconnect_quarantines.lock().remove(&new_key) {
                    for qid in qids {
                        self.actions.arbiter.release_quarantine(qid);
                    }
                }
                self.clear_cleanup_unconfirmed_for_target(&new_key);
            }
        }

        // Remove non-saved targets owned by this adapter that disappeared
        // (NEVER prune a target that still has an active live session).
        let mut removed_events = Vec::new();
        {
            let mut cat = self.catalog.lock();
            cat.adapter_errors.remove(adapter.adapter_id());
            if cat.adapter_errors.is_empty() && cat.freshness != SnapshotFreshness::Refreshing {
                cat.freshness = SnapshotFreshness::Fresh;
            }
            let stale_keys: Vec<String> = cat
                .records
                .iter()
                .filter(|(k, r)| {
                    !r.saved
                        && adapter.owns_target(k)
                        && !seen_keys.contains(*k)
                        && !k.starts_with("local:window:")
                        && !adapter.has_active_session(k)
                })
                .map(|(k, _)| k.clone())
                .collect();
            for key in stale_keys {
                cat.records.remove(&key);
                cat.captures.remove(&key);
                cat.selected_by_scope.retain(|_, v| v != &key);
                cat.rev = cat.rev.saturating_add(1);
                let ev = WatchEvent::Remove {
                    rev: cat.rev,
                    key: key.clone(),
                };
                Self::push_history(&mut cat, ev.clone());
                removed_events.push((key, ev));
            }
        }
        for (key, ev) in removed_events {
            self.stop_screen_producer(&key);
            let _ = self.screen_hub.emit_lost(&key, "target_disappeared");
            let _ = self.watch_tx.send(ev);
        }
    }

    /// Explicitly refresh all registered adapters (L1/L2 discovery).
    /// Adapters run concurrently via `FuturesUnordered` and publish immediately as
    /// each finishes; disappearing non-saved targets are removed from the catalog.
    pub async fn refresh_all(&self, cancel: CancellationToken) -> SnapshotResponse {
        {
            let mut cat = self.catalog.lock();
            cat.freshness = SnapshotFreshness::Refreshing;
        }
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        let mut any_error = false;
        let mut pending = FuturesUnordered::new();
        for adapter in adapters {
            let token = cancel.clone();
            pending.push(async move {
                let id = adapter.adapter_id();
                let res = adapter.discover_targets(token).await;
                (adapter, id, res)
            });
        }

        while let Some((adapter, id, res)) = pending.next().await {
            match res {
                Ok(records) => self.apply_adapter_discovery(&adapter, records),
                Err(err) => {
                    any_error = true;
                    self.note_adapter_refresh_error(id, err.to_string());
                    tracing::warn!(adapter = id, %err, "adapter refresh failed; isolating staleness");
                }
            }
        }

        // Also reconcile any edited/added saved devices from store on refresh (F09).
        if let Err(err) = self.reload_saved_devices_from_store() {
            any_error = true;
            tracing::warn!(%err, "failed to reload saved devices during refresh");
        }

        {
            let mut cat = self.catalog.lock();
            cat.freshness = if any_error {
                SnapshotFreshness::Stale
            } else {
                SnapshotFreshness::Fresh
            };
        }
        self.snapshot(&CatalogScope::default())
    }

    /// Build a [`Binding`] from the current catalog state for `target_key`.
    pub fn current_binding(&self, target_key: &str) -> Result<Binding, DeviceError> {
        let cat = self.catalog.lock();
        let key = Self::resolve_target_key_locked(&cat, target_key).ok_or_else(|| {
            DeviceError::TargetNotFound {
                target: target_key.to_owned(),
            }
        })?;
        let rec = cat
            .records
            .get(&key)
            .ok_or_else(|| DeviceError::TargetNotFound {
                target: target_key.to_owned(),
            })?;
        Ok(Binding {
            runtime_instance: self.actions.runtime_instance,
            key: rec.key.clone(),
            connection_generation: rec.connection.generation,
            geometry_rev: rec.geometry.as_ref().map_or(0, |g| g.rev),
        })
    }

    /// Return the latest active writer `observation_id` recorded on `target_key` (0 if none).
    #[must_use]
    pub fn latest_writer_observation_id(&self, target_key: &str) -> u64 {
        let cat = self.catalog.lock();
        let key = Self::resolve_target_key_locked(&cat, target_key)
            .unwrap_or_else(|| canonicalize_target_key(target_key));
        cat.captures.get(&key).map_or(0, CaptureHistory::latest_writer)
    }

    /// Project a host's tool subset against the live capabilities of one catalog target.
    #[cfg(feature = "tools")]
    pub fn tool_projection(&self, target_key: &str, surface: divekit_tools::ToolSurface<'_>) -> Result<serde_json::Value, DeviceError> {
        let (key, caps) = {
            let cat = self.catalog.lock();
            let rec = Self::resolve_target_key_locked(&cat, target_key)
                .and_then(|key| cat.records.get(&key))
                .ok_or_else(|| DeviceError::TargetNotFound { target: target_key.to_owned() })?;
            (rec.key.clone(), rec.caps.clone())
        };
        Ok(surface.project(&key, &caps, Some(MAX_ACTION_BATCH_STEPS)))
    }

    fn fingerprint_lifecycle(req: &LifecycleRequest) -> u64 {
        let canonical = serde_json::json!({
            "target": canonicalize_target_key(&req.target),
            "op": req.op,
            "scope": normalize_scope(&req.scope),
            "address": req.address,
            "ssh_host": req.ssh_host,
            "credential_ref": req.credential_ref,
            "session_id": req.session_id,
        });
        xxh3_64(canonical.to_string().as_bytes())
    }

    /// Surface 1: Execute a target lifecycle operation (`refresh`, `select`, `connect`,
    /// `disconnect`, `reconnect`, `forget`, `pair`, `bind`, `open_client`).
    pub async fn lifecycle(
        self: &Arc<Self>,
        req: LifecycleRequest,
        cancel: CancellationToken,
    ) -> Result<LifecycleReceipt, DeviceError> {
        let _op = self.enter_operation()?;
        if req.call_id.trim().is_empty() || req.owner.trim().is_empty() {
            return Err(DeviceError::InvalidRequest {
                message: "lifecycle requires non-empty owner and call_id".to_owned(),
            });
        }
        let fp = Self::fingerprint_lifecycle(&req);
        let dedup_key = (req.owner.clone(), req.call_id.clone());

        let acquired_slot = {
            self.lifecycle_dedup
                .lock()
                .try_reserve(dedup_key.clone(), fp, &req.call_id)?
        };
        let (is_leader, mut done_rx) = match acquired_slot {
            DedupAcquire::Cached(mut receipt) => {
                receipt.deduplicated = true;
                return Ok(receipt);
            }
            DedupAcquire::WaitInFlight { done_rx } => (false, done_rx),
            DedupAcquire::Leader { done_tx, op_cancel } => {
                let done_rx = done_tx.subscribe();
                let rt = Arc::clone(self);
                let req_bg = req.clone();
                let key_bg = dedup_key.clone();
                self.actions.tasks.spawn(async move {
                    let result = rt.execute_lifecycle_leader(req_bg, op_cancel, key_bg.clone(), fp).await;
                    {
                        let mut ledger = rt.lifecycle_dedup.lock();
                        match &result {
                            Ok(receipt) if receipt.status != LifecycleStatus::Pending => {
                                ledger.commit_completed(key_bg.clone(), fp, receipt.clone());
                            }
                            Ok(_) => {} // Already published by coalesced_connect before spawning backfill.
                            Err(_) => {
                                ledger.abort_in_flight(&key_bg);
                            }
                        }
                    }
                    let _ = done_tx.send(Some(result));
                });
                (true, done_rx)
            }
        };

        struct LifecycleWaiterGuard {
            dedup: Arc<Mutex<DedupLedger<LifecycleReceipt>>>,
            key: (String, String),
            armed: bool,
        }
        impl Drop for LifecycleWaiterGuard {
            fn drop(&mut self) {
                if self.armed {
                    let to_cancel = self.dedup.lock().release_in_flight_waiter(&self.key);
                    if let Some(tok) = to_cancel {
                        tok.cancel();
                    }
                }
            }
        }
        let mut waiter_guard = LifecycleWaiterGuard {
            dedup: Arc::clone(&self.lifecycle_dedup),
            key: dedup_key.clone(),
            armed: true,
        };

        loop {
            if let Some(res) = done_rx.borrow().clone() {
                waiter_guard.armed = false;
                return res.map(|mut r| {
                    if !is_leader {
                        r.deduplicated = true;
                    }
                    r
                });
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // Drop guard decrements waiter count and cancels the underlying
                    // connect ONLY if this was the last active waiter for `(owner, call_id)`.
                    drop(waiter_guard);
                    let target_key = {
                        let cat = self.catalog.lock();
                        Self::resolve_target_key_locked(&cat, &req.target)
                            .unwrap_or_else(|| canonicalize_target_key(&req.target))
                    };
                    let rec = self.catalog.lock().records.get(&target_key).cloned();
                    return Ok(LifecycleReceipt {
                        operation_id: Uuid::new_v4(),
                        status: LifecycleStatus::Cancelled,
                        target_key,
                        op: req.op,
                        coalesced: !is_leader,
                        deduplicated: false,
                        record: rec,
                        error_code: Some("cancelled".to_owned()),
                        error_message: Some("caller cancelled lifecycle wait".to_owned()),
                    });
                }
                changed = done_rx.changed() => {
                    if changed.is_err() {
                        waiter_guard.armed = false;
                        return Err(DeviceError::Cancelled {
                            reason: "in-flight lifecycle leader dropped".to_owned(),
                        });
                    }
                }
            }
        }
    }

    async fn execute_lifecycle_leader(
        self: &Arc<Self>,
        req: LifecycleRequest,
        cancel: CancellationToken,
        dedup_key: (String, String),
        dedup_fp: u64,
    ) -> Result<LifecycleReceipt, DeviceError> {
        let scope_name = normalize_scope(&req.scope);
        let target_key = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, &req.target)
                .unwrap_or_else(|| canonicalize_target_key(&req.target))
        };

        match req.op {
            LifecycleOp::Refresh => {
                let _ = self.refresh_all(cancel).await;
                let rec = self.catalog.lock().records.get(&target_key).cloned();
                Ok(LifecycleReceipt {
                    operation_id: Uuid::new_v4(),
                    status: LifecycleStatus::Ready,
                    target_key,
                    op: req.op,
                    coalesced: false,
                    deduplicated: false,
                    record: rec,
                    error_code: None,
                    error_message: None,
                })
            }
            LifecycleOp::Select => {
                // F08: Apply the same structured URI userinfo rejection to persisted scope names.
                crate::store::reject_if_uri_userinfo("scope", &scope_name)?;
                let rec = {
                    let mut cat = self.catalog.lock();
                    let Some(resolved) = Self::resolve_target_key_locked(&cat, &req.target) else {
                        return Err(DeviceError::TargetNotFound {
                            target: req.target.clone(),
                        });
                    };
                    cat.selected_by_scope
                        .insert(scope_name.clone(), resolved.clone());
                    cat.rev = cat.rev.saturating_add(1);
                    let ev = WatchEvent::Selection {
                        rev: cat.rev,
                        scope: scope_name,
                        selected: Some(resolved.clone()),
                    };
                    Self::push_history(&mut cat, ev.clone());
                    let record = cat.records.get(&resolved).cloned();
                    drop(cat);
                    let _ = self.watch_tx.send(ev);
                    record
                };
                let _ = self.persist_runtime_state();
                Ok(LifecycleReceipt {
                    operation_id: Uuid::new_v4(),
                    status: LifecycleStatus::Ready,
                    target_key: rec.as_ref().map_or(target_key, |r| r.key.clone()),
                    op: req.op,
                    coalesced: false,
                    deduplicated: false,
                    record: rec,
                    error_code: None,
                    error_message: None,
                })
            }
            LifecycleOp::Connect | LifecycleOp::Reconnect => {
                let params_fp = connect_params_fingerprint(
                    req.address.as_deref(),
                    req.ssh_host.as_deref(),
                    req.session_id.as_deref(),
                    req.credential_ref.as_deref(),
                );
                if req.op == LifecycleOp::Connect {
                    // F02: Refuse to silently coalesce onto an in-flight connect for the
                    // same target that used a DIFFERENT address/ssh_host/session_id/credential,
                    // BEFORE consuming the caller's single-use credential_ref.
                    let conflict = self
                        .in_flight_connects
                        .lock()
                        .get(&target_key)
                        .is_some_and(|existing| existing.params_fingerprint != params_fp);
                    if conflict {
                        return Err(DeviceError::InvalidRequest {
                            message: format!(
                                "conflicting connect already in flight for '{target_key}' with different address or credential parameters"
                            ),
                        });
                    }
                }
                let secret = match req.credential_ref.as_deref() {
                    Some(cred_ref) => Some(self.consume_credential_ref(cred_ref)?),
                    None => None,
                };
                let ctx = AdapterConnectContext {
                    address: req.address.clone(),
                    ssh_host: req.ssh_host.clone(),
                    session_id: req.session_id.clone(),
                    secret,
                };
                if req.op == LifecycleOp::Reconnect {
                    self.disconnect_inner(&target_key, cancel.clone()).await?;
                }
                self.coalesced_connect(
                    &target_key,
                    req.op,
                    ctx,
                    params_fp,
                    req.wait_ms,
                    cancel,
                    (dedup_key, dedup_fp),
                )
                .await
            }
            LifecycleOp::Disconnect => {
                let rec = self.disconnect_inner(&target_key, cancel).await?;
                Ok(LifecycleReceipt {
                    operation_id: Uuid::new_v4(),
                    status: LifecycleStatus::Ready,
                    target_key,
                    op: req.op,
                    coalesced: false,
                    deduplicated: false,
                    record: rec,
                    error_code: None,
                    error_message: None,
                })
            }
            LifecycleOp::Forget => {
                if req.target.trim().is_empty() {
                    return Err(DeviceError::InvalidRequest {
                        message: "forget requires an explicit non-empty target".to_owned(),
                    });
                }
                let was_saved = self
                    .catalog
                    .lock()
                    .records
                    .get(&target_key)
                    .is_some_and(|r| r.saved);
                // F07: Never swallow disconnect failures before forgetting.
                self.disconnect_inner(&target_key, cancel).await?;
                // F09: Verify the store actually removed a saved device instead of faking Ready.
                let removed = self.store.remove_device(&target_key)?;
                if was_saved && !removed {
                    return Err(DeviceError::AdapterFailure {
                        message: format!(
                            "failed to remove saved device '{target_key}' from config store"
                        ),
                    });
                }
                let mut cat = self.catalog.lock();
                cat.records.remove(&target_key);
                cat.captures.remove(&target_key);
                cat.selected_by_scope.retain(|_, v| v != &target_key);
                cat.rev = cat.rev.saturating_add(1);
                let ev = WatchEvent::Remove {
                    rev: cat.rev,
                    key: target_key.clone(),
                };
                Self::push_history(&mut cat, ev.clone());
                drop(cat);
                let _ = self.watch_tx.send(ev);
                let _ = self.persist_runtime_state();
                Ok(LifecycleReceipt {
                    operation_id: Uuid::new_v4(),
                    status: LifecycleStatus::Ready,
                    target_key,
                    op: req.op,
                    coalesced: false,
                    deduplicated: false,
                    record: None,
                    error_code: None,
                    error_message: None,
                })
            }
            LifecycleOp::Pair | LifecycleOp::Bind => {
                let adapter = self
                    .find_adapter(&target_key)
                    .ok_or_else(|| DeviceError::TargetNotFound {
                        target: target_key.clone(),
                    })?;
                let secret = match req.credential_ref.as_deref() {
                    Some(cred_ref) => Some(self.consume_credential_ref(cred_ref)?),
                    None => None,
                };
                let ctx = AdapterConnectContext {
                    address: req.address.clone(),
                    ssh_host: req.ssh_host.clone(),
                    session_id: req.session_id.clone(),
                    secret,
                };
                let rec = if req.op == LifecycleOp::Pair {
                    let out = adapter.pair(&target_key, ctx, cancel).await?;
                    self.apply_pair_output(&target_key, out)
                } else {
                    let out = adapter.bind_session(&target_key, ctx, cancel).await?;
                    self.commit_ready_connection(&target_key, out)
                };
                Ok(LifecycleReceipt {
                    operation_id: Uuid::new_v4(),
                    status: LifecycleStatus::Ready,
                    target_key: rec.key.clone(),
                    op: req.op,
                    coalesced: false,
                    deduplicated: false,
                    record: Some(rec),
                    error_code: None,
                    error_message: None,
                })
            }
            LifecycleOp::OpenClient => {
                let adapter = self
                    .find_adapter(&target_key)
                    .ok_or_else(|| DeviceError::TargetNotFound {
                        target: target_key.clone(),
                    })?;
                let _detail = adapter.open_client(&target_key, cancel).await?;
                let rec = self.catalog.lock().records.get(&target_key).cloned();
                Ok(LifecycleReceipt {
                    operation_id: Uuid::new_v4(),
                    status: LifecycleStatus::Ready,
                    target_key,
                    op: req.op,
                    coalesced: false,
                    deduplicated: false,
                    record: rec,
                    error_code: None,
                    error_message: None,
                })
            }
        }
    }

    /// S04: `Pair` proves pairing completed without claiming an active `Online`/`Ready`
    /// connection; keep `Detached` and never advance `connection_generation` or clear
    /// screen lost state until an actual `Connect` succeeds.
    fn apply_pair_output(&self, key: &str, out: AdapterConnectOutput) -> TargetRecord {
        let domains = self.resolve_domains_for_target(key);
        let (rec, ev) = {
            let mut cat = self.catalog.lock();
            let existing = cat.records.get(key).cloned();
            let control = self.actions.arbiter.effective_control_state(&domains);
            cat.rev = cat.rev.saturating_add(1);
            let rev = cat.rev;
            let rec = match existing {
                Some(mut r) => {
                    if r.connection.phase != ConnectionPhase::Ready {
                        r.presence = TargetPresence::Configured;
                        r.connection.phase = ConnectionPhase::Detached;
                        r.connection.live_ref = out.live_ref;
                        r.connection.transport = Some(out.transport);
                        r.connection.reason = Some("paired_not_connected".to_owned());
                        r.caps.supported = out.supported_caps;
                        r.caps.usable = out.usable_caps;
                        r.caps.blocked_by = out.blocked_by;
                    }
                    r.last_verified_at_ms = Some(now_unix_ms());
                    r.input_domains = domains;
                    r.control = control;
                    r.revision = rev;
                    r
                }
                None => {
                    let generation = cat.max_generation_by_key.get(key).copied().unwrap_or(0);
                    TargetRecord {
                        key: key.to_owned(),
                        aliases: Vec::new(),
                        kind: infer_device_kind(key),
                        label: key.to_owned(),
                        origin: TargetOrigin::Discovered,
                        saved: false,
                        endpoints: Vec::new(),
                        presence: TargetPresence::Configured,
                        connection: ConnectionState {
                            phase: ConnectionPhase::Detached,
                            generation,
                            live_ref: out.live_ref,
                            transport: Some(out.transport),
                            reason: Some("paired_not_connected".to_owned()),
                        },
                        caps: CapabilityState {
                            supported: out.supported_caps,
                            usable: out.usable_caps,
                            blocked_by: out.blocked_by,
                        },
                        last_verified_at_ms: Some(now_unix_ms()),
                        stale_since_ms: None,
                        geometry: None,
                        input_domains: domains,
                        control,
                        revision: rev,
                    }
                }
            };
            let ev = WatchEvent::Upsert {
                rev,
                record: rec.clone(),
            };
            cat.records.insert(key.to_owned(), rec.clone());
            Self::push_history(&mut cat, ev.clone());
            (rec, ev)
        };
        let _ = self.watch_tx.send(ev);
        rec
    }

    /// S04: Single authoritative commit point for live ready connections (`Connect`,
    /// `Reconnect`, `Bind`): advances `connection_generation` monotonically, updates
    /// geometry revision, clears `ScreenHub` lost state, and emits one catalog watch event.
    fn commit_ready_connection(&self, key: &str, out: AdapterConnectOutput) -> TargetRecord {
        let domains = self.resolve_domains_for_target(key);
        let adapter = self.find_adapter(key);
        let (rec, next_gen, ev) = {
            let mut cat = self.catalog.lock();
            let existing = cat.records.get(key).cloned();
            let next_gen = cat.next_generation(key);
            cat.captures.remove(key);
            if let Some(adapter) = adapter {
                adapter.commit_writer(key, None);
            }
            let next_geom = out.geometry.map(|mut g| {
                let prev_rev = existing
                    .as_ref()
                    .and_then(|r| r.geometry.as_ref())
                    .map_or(0, |old| old.rev);
                g.rev = prev_rev.saturating_add(1);
                g
            });
            let control = self.actions.arbiter.effective_control_state(&domains);
            cat.rev = cat.rev.saturating_add(1);
            let rev = cat.rev;
            let rec = match existing {
                Some(mut r) => {
                    r.presence = TargetPresence::Online;
                    r.connection = ConnectionState {
                        phase: ConnectionPhase::Ready,
                        generation: next_gen,
                        live_ref: out.live_ref,
                        transport: Some(out.transport),
                        reason: None,
                    };
                    r.caps.supported = out.supported_caps;
                    r.caps.usable = out.usable_caps;
                    r.caps.blocked_by = out.blocked_by;
                    r.last_verified_at_ms = Some(now_unix_ms());
                    r.stale_since_ms = None;
                    r.geometry = next_geom;
                    r.input_domains = domains;
                    r.control = control;
                    r.revision = rev;
                    r
                }
                None => TargetRecord {
                    key: key.to_owned(),
                    aliases: Vec::new(),
                    kind: infer_device_kind(key),
                    label: key.to_owned(),
                    origin: TargetOrigin::Discovered,
                    saved: false,
                    endpoints: Vec::new(),
                    presence: TargetPresence::Online,
                    connection: ConnectionState {
                        phase: ConnectionPhase::Ready,
                        generation: next_gen,
                        live_ref: out.live_ref,
                        transport: Some(out.transport),
                        reason: None,
                    },
                    caps: CapabilityState {
                        supported: out.supported_caps,
                        usable: out.usable_caps,
                        blocked_by: out.blocked_by,
                    },
                    last_verified_at_ms: Some(now_unix_ms()),
                    stale_since_ms: None,
                    geometry: next_geom,
                    input_domains: domains,
                    control,
                    revision: rev,
                },
            };
            let ev = WatchEvent::Upsert {
                rev,
                record: rec.clone(),
            };
            cat.records.insert(key.to_owned(), rec.clone());
            Self::push_history(&mut cat, ev.clone());
            (rec, next_gen, ev)
        };
        // F06: Always clear lost state for the new generation even when 0 viewers
        // are subscribed so active `observe` + `act` works immediately after reconnect.
        self.screen_hub.clear_lost(key, next_gen);
        // H3: A freshly established connection generation MUST NOT inherit stale
        // `disconnect_quarantines` or unconfirmed cleanup state from a prior dead session.
        if let Some(qids) = self.disconnect_quarantines.lock().remove(key) {
            for qid in qids {
                self.actions.arbiter.release_quarantine(qid);
            }
        }
        self.clear_cleanup_unconfirmed_for_target(key);
        let _ = self.watch_tx.send(ev);
        rec
    }

    #[allow(clippy::too_many_arguments)]
    async fn coalesced_connect(
        self: &Arc<Self>,
        target_key: &str,
        op: LifecycleOp,
        ctx: AdapterConnectContext,
        params_fingerprint: u64,
        wait_ms: Option<u64>,
        waiter_cancel: CancellationToken,
        pending_dedup: ((String, String), u64),
    ) -> Result<LifecycleReceipt, DeviceError> {
        let adapter = self
            .find_adapter(target_key)
            .ok_or_else(|| DeviceError::TargetNotFound {
                target: target_key.to_owned(),
            })?;

        let (operation_id, coalesced, mut done_rx) = {
            let mut inflight = self.in_flight_connects.lock();
            if let Some(existing) = inflight.get_mut(target_key) {
                if existing.params_fingerprint != params_fingerprint {
                    return Err(DeviceError::InvalidRequest {
                        message: format!(
                            "conflicting connect already in flight for '{target_key}' with different address or credential parameters"
                        ),
                    });
                }
                existing.waiter_count = existing.waiter_count.saturating_add(1);
                (existing.operation_id, true, existing.done_rx.clone())
            } else {
                let operation_id = Uuid::new_v4();
                let (done_tx, done_rx) = watch::channel(None);
                let op_cancel = self.actions.stopping.child_token();
                let superseded = Arc::new(AtomicBool::new(false));
                inflight.insert(
                    target_key.to_owned(),
                    InFlightConnect {
                        operation_id,
                        params_fingerprint,
                        done_rx: done_rx.clone(),
                        waiter_count: 1,
                        cancel: op_cancel.clone(),
                        superseded: Arc::clone(&superseded),
                    },
                );
                {
                    let mut cat = self.catalog.lock();
                    if cat.records.contains_key(target_key) {
                        cat.rev = cat.rev.saturating_add(1);
                        let rev = cat.rev;
                        let cloned = if let Some(rec) = cat.records.get_mut(target_key) {
                            rec.connection.phase = ConnectionPhase::Connecting;
                            rec.connection.reason = None;
                            rec.revision = rev;
                            Some(rec.clone())
                        } else {
                            None
                        };
                        if let Some(record) = cloned {
                            let ev = WatchEvent::Upsert { rev, record };
                            Self::push_history(&mut cat, ev.clone());
                            let _ = self.watch_tx.send(ev);
                        }
                    }
                }
                let rt = Arc::clone(self);
                let key = target_key.to_owned();
                self.actions.tasks.spawn(async move {
                    let result = adapter.connect_with_context(&key, ctx, op_cancel.clone()).await;

                    // F07: Distinguish "superseded by disconnect/newer op" (must NOT touch
                    // catalog) from "sole active connect cancelled by its last waiter"
                    // (MUST converge catalog from `Connecting` back to `Detached`).
                    let was_superseded = {
                        let mut inflight = rt.in_flight_connects.lock();
                        if inflight
                            .get(&key)
                            .is_some_and(|e| e.operation_id == operation_id)
                        {
                            inflight.remove(&key);
                            superseded.load(Ordering::Acquire)
                        } else {
                            true
                        }
                    };

                    if was_superseded {
                        // F02: If the adapter finished connecting right as disconnect/supersede
                        // raced, immediately tear down the late-arriving session so no live
                        // transport or credential copy lingers in the adapter.
                        if result.is_ok() {
                            let _ = adapter.disconnect(&key, CancellationToken::new()).await;
                        }
                        let _ = done_tx.send(Some(Err(DeviceError::Cancelled {
                            reason: "connect superseded or cancelled by disconnect".to_owned(),
                        })));
                        return;
                    }

                    let result = if op_cancel.is_cancelled() {
                        if result.is_ok() {
                            let _ = adapter.disconnect(&key, CancellationToken::new()).await;
                        }
                        Err(DeviceError::Cancelled {
                            reason: "connect cancelled by last waiter".to_owned(),
                        })
                    } else {
                        result
                    };

                    let final_res = match result {
                        Ok(out) => Ok(rt.commit_ready_connection(&key, out)),
                        Err(err) => {
                            let mut cat = rt.catalog.lock();
                            if cat.records.contains_key(&key) {
                                cat.rev = cat.rev.saturating_add(1);
                                let rev = cat.rev;
                                let cloned = if let Some(rec) = cat.records.get_mut(&key) {
                                    rec.connection.phase =
                                        if matches!(err, DeviceError::Cancelled { .. }) {
                                            ConnectionPhase::Detached
                                        } else {
                                            ConnectionPhase::Lost
                                        };
                                    rec.connection.reason = Some(err.to_string());
                                    rec.revision = rev;
                                    Some(rec.clone())
                                } else {
                                    None
                                };
                                if let Some(record) = cloned {
                                    let ev = WatchEvent::Upsert { rev, record };
                                    Self::push_history(&mut cat, ev.clone());
                                    let _ = rt.watch_tx.send(ev);
                                }
                            }
                            Err(err)
                        }
                    };
                    let _ = done_tx.send(Some(final_res));
                });
                (operation_id, false, done_rx)
            }
        };

        let publish_pending = |mut rx: watch::Receiver<Option<Result<TargetRecord, DeviceError>>>| {
            let (dedup_key, dedup_fp) = pending_dedup;
            let target_key = target_key.to_owned();
            let pending = LifecycleReceipt {
                operation_id,
                status: LifecycleStatus::Pending,
                target_key: target_key.clone(),
                op,
                coalesced,
                deduplicated: false,
                record: self.catalog.lock().records.get(&target_key).cloned(),
                error_code: None,
                error_message: None,
            };
            // The receiver may already hold a terminal result. Publish Pending
            // before the backfill task can observe it, never after it completes.
            self.lifecycle_dedup.lock().commit_pending(dedup_key.clone(), dedup_fp, pending.clone());
            let rt = Arc::clone(self);
            self.actions.tasks.spawn(async move {
                let final_res = loop {
                    if let Some(res) = rx.borrow().clone() {
                        break res;
                    }
                    if rx.changed().await.is_err() {
                        break Err(DeviceError::Cancelled {
                            reason: "connect task dropped".to_owned(),
                        });
                    }
                };
                let final_receipt = match final_res {
                    Ok(record) => LifecycleReceipt {
                        operation_id,
                        status: LifecycleStatus::Ready,
                        target_key: record.key.clone(),
                        op,
                        coalesced,
                        deduplicated: false,
                        record: Some(record),
                        error_code: None,
                        error_message: None,
                    },
                    Err(err) => LifecycleReceipt {
                        operation_id,
                        status: if matches!(err, DeviceError::Cancelled { .. }) {
                            LifecycleStatus::Cancelled
                        } else {
                            LifecycleStatus::Failed
                        },
                        target_key: target_key.clone(),
                        op,
                        coalesced,
                        deduplicated: false,
                        record: rt.catalog.lock().records.get(&target_key).cloned(),
                        error_code: Some(err.code().to_owned()),
                        error_message: Some(err.to_string()),
                    },
                };
                rt.lifecycle_dedup.lock().upgrade_pending_to_completed(
                    dedup_key,
                    dedup_fp,
                    final_receipt,
                );
            });
            pending
        };

        if wait_ms == Some(0) {
            return Ok(publish_pending(done_rx));
        }

        let wait_fut = async {
            loop {
                if let Some(res) = done_rx.borrow().clone() {
                    return res;
                }
                if done_rx.changed().await.is_err() {
                    return Err(DeviceError::Cancelled {
                        reason: "connect task dropped".to_owned(),
                    });
                }
            }
        };

        let awaited = match wait_ms {
            Some(ms) => {
                tokio::select! {
                    biased;
                    _ = waiter_cancel.cancelled() => {
                        self.release_connect_waiter(target_key, operation_id);
                        return Ok(LifecycleReceipt {
                            operation_id,
                            status: LifecycleStatus::Cancelled,
                            target_key: target_key.to_owned(),
                            op,
                            coalesced,
                            deduplicated: false,
                            record: self.catalog.lock().records.get(target_key).cloned(),
                            error_code: Some("cancelled".to_owned()),
                            error_message: Some("caller cancelled connect wait".to_owned()),
                        });
                    }
                    res = wait_fut => Some(res),
                    () = tokio::time::sleep(Duration::from_millis(ms)) => None,
                }
            }
            None => {
                tokio::select! {
                    biased;
                    _ = waiter_cancel.cancelled() => {
                        self.release_connect_waiter(target_key, operation_id);
                        return Ok(LifecycleReceipt {
                            operation_id,
                            status: LifecycleStatus::Cancelled,
                            target_key: target_key.to_owned(),
                            op,
                            coalesced,
                            deduplicated: false,
                            record: self.catalog.lock().records.get(target_key).cloned(),
                            error_code: Some("cancelled".to_owned()),
                            error_message: Some("caller cancelled connect wait".to_owned()),
                        });
                    }
                    res = wait_fut => Some(res),
                }
            }
        };

        match awaited {
            None => Ok(publish_pending(done_rx)),
            Some(Ok(record)) => Ok(LifecycleReceipt {
                operation_id,
                status: LifecycleStatus::Ready,
                target_key: record.key.clone(),
                op,
                coalesced,
                deduplicated: false,
                record: Some(record),
                error_code: None,
                error_message: None,
            }),
            Some(Err(err)) => Ok(LifecycleReceipt {
                operation_id,
                status: if matches!(err, DeviceError::Cancelled { .. }) {
                    LifecycleStatus::Cancelled
                } else {
                    LifecycleStatus::Failed
                },
                target_key: target_key.to_owned(),
                op,
                coalesced,
                deduplicated: false,
                record: self.catalog.lock().records.get(target_key).cloned(),
                error_code: Some(err.code().to_owned()),
                error_message: Some(err.to_string()),
            }),
        }
    }

    fn release_connect_waiter(&self, target_key: &str, operation_id: Uuid) {
        let mut inflight = self.in_flight_connects.lock();
        if let Some(entry) = inflight.get_mut(target_key)
            && entry.operation_id == operation_id
        {
            entry.waiter_count = entry.waiter_count.saturating_sub(1);
            if entry.waiter_count == 0 {
                entry.cancel.cancel();
            }
        }
    }

    fn stop_screen_producer(&self, target_key: &str) {
        if let Some(handle) = self.screen_producers.lock().remove(target_key) {
            handle.cancel.cancel();
        }
        let mut native = self.native_screen_producers.lock();
        let keys: Vec<(String, MediaKind)> = native
            .keys()
            .filter(|(k, _)| k == target_key)
            .cloned()
            .collect();
        for k in keys {
            if let Some(handle) = native.remove(&k) {
                handle.cancel.cancel();
            }
        }
    }

    async fn disconnect_inner(
        &self,
        target_key: &str,
        cancel: CancellationToken,
    ) -> Result<Option<TargetRecord>, DeviceError> {
        // Cancel any in-flight connect & stop screen producer for this target.
        if let Some(entry) = self.in_flight_connects.lock().remove(target_key) {
            entry.superseded.store(true, Ordering::Release);
            entry.cancel.cancel();
        }
        self.stop_screen_producer(target_key);

        // F02: Revoke active leases/epochs for this target's domains immediately
        // so any in-flight `act` stops before dispatching trailing steps.
        let domains = self.resolve_domains_for_target(target_key);
        let _ = self
            .actions.arbiter
            .revoke_domains_for_disconnect(&domains, "disconnected");

        // F07: Propagate adapter release/disconnect failures instead of faking Detached.
        let was_connected = self.catalog.lock().records.get(target_key).is_some_and(|r| {
            matches!(
                r.connection.phase,
                ConnectionPhase::Ready | ConnectionPhase::Connecting
            )
        });
        if let Some(adapter) = self.find_adapter(target_key) {
            let release_res = adapter.release_inputs_for_target(target_key, None).await;
            let disconnect_res = adapter.disconnect(target_key, cancel).await;
            if let Err(err) = release_res.and(disconnect_res) {
                if let Some(qid) = self
                    .actions.arbiter
                    .quarantine_domains("disconnect_failed", &domains)
                {
                    self.disconnect_quarantines
                        .lock()
                        .entry(target_key.to_owned())
                        .or_default()
                        .push(qid);
                }
                let _ = self.screen_hub.emit_lost(target_key, "disconnect_failed");
                let mut cat = self.catalog.lock();
                if cat.records.contains_key(target_key) {
                    cat.rev = cat.rev.saturating_add(1);
                    let rev = cat.rev;
                    let next_gen = cat.next_generation(target_key);
                    let cloned = if let Some(rec) = cat.records.get_mut(target_key) {
                        rec.connection.phase = ConnectionPhase::Lost;
                        rec.connection.generation = next_gen;
                        rec.connection.reason = Some(err.to_string());
                        rec.caps.usable.clear();
                        rec.revision = rev;
                        Some(rec.clone())
                    } else {
                        None
                    };
                    if let Some(record) = cloned {
                        let ev = WatchEvent::Upsert { rev, record };
                        Self::push_history(&mut cat, ev.clone());
                        drop(cat);
                        let _ = self.watch_tx.send(ev);
                    }
                }
                return Err(err);
            }
        } else if was_connected {
            return Err(DeviceError::TargetNotFound {
                target: target_key.to_owned(),
            });
        }

        // F07: Cleanup is now confirmed! Release any prior disconnect_failed
        // quarantines for this target so it recovers cleanly instead of staying
        // permanently locked.
        if let Some(qids) = self.disconnect_quarantines.lock().remove(target_key) {
            for qid in qids {
                self.actions.arbiter.release_quarantine(qid);
            }
        }

        // Emit `Lost` on `ScreenHub` so last frame freezes & old-geometry input is rejected.
        let _ = self.screen_hub.emit_lost(target_key, "disconnected");

        let mut cat = self.catalog.lock();
        cat.captures.remove(target_key);
        let rec = if cat.records.contains_key(target_key) {
            cat.rev = cat.rev.saturating_add(1);
            let rev = cat.rev;
            let next_gen = cat.next_generation(target_key);
            let cloned = if let Some(rec) = cat.records.get_mut(target_key) {
                rec.connection.phase = ConnectionPhase::Detached;
                rec.connection.generation = next_gen;
                rec.connection.live_ref = None;
                rec.connection.reason = Some("disconnected".to_owned());
                rec.caps.usable.clear();
                rec.revision = rev;
                Some(rec.clone())
            } else {
                None
            };
            if let Some(record) = cloned {
                let ev = WatchEvent::Upsert {
                    rev,
                    record: record.clone(),
                };
                Self::push_history(&mut cat, ev.clone());
                drop(cat);
                let _ = self.watch_tx.send(ev);
                Some(record)
            } else {
                None
            }
        } else {
            None
        };
        Ok(rec)
    }

    /// Surface 3: Capture one frame (`observe(binding, options)`).
    pub async fn observe(
        &self,
        target_or_binding: &str,
        options: ObserveOptions,
        cancel: CancellationToken,
    ) -> Result<ObservedFrame, DeviceError> {
        self.observe_with_origin(target_or_binding, options, cancel)
            .await
            .map(|(frame, _)| frame)
    }

    /// IPC needs the origin from this capture, not a later catalog revision.
    pub(crate) async fn observe_with_origin(
        &self,
        target_or_binding: &str,
        mut options: ObserveOptions,
        cancel: CancellationToken,
    ) -> Result<(ObservedFrame, (i32, i32)), DeviceError> {
        let _op = self.enter_operation()?;
        options.include_accessibility |=
            options.overlay == Some(crate::model::ObserveOverlay::Numbered);
        self.capture_frame(target_or_binding, options, cancel, CapturePurpose::Observe)
            .await
    }

    async fn capture_frame(
        &self,
        target_or_binding: &str,
        options: ObserveOptions,
        cancel: CancellationToken,
        purpose: CapturePurpose<'_>,
    ) -> Result<(ObservedFrame, (i32, i32)), DeviceError> {
        let (target_key, conn_gen, geom_rev, capture_seq) = {
            let cat = self.catalog.lock();
            let key = Self::resolve_target_key_locked(&cat, target_or_binding).ok_or_else(|| {
                DeviceError::TargetNotFound {
                    target: target_or_binding.to_owned(),
                }
            })?;
            let rec = cat
                .records
                .get(&key)
                .ok_or_else(|| DeviceError::TargetNotFound {
                    target: target_or_binding.to_owned(),
                })?;
            if rec.connection.phase != ConnectionPhase::Ready {
                return Err(DeviceError::TargetUnavailable {
                    target: key,
                    reason: format!("target connection phase is {:?}", rec.connection.phase),
                });
            }
            let generation = match purpose {
                CapturePurpose::Screen { generation, .. } => generation,
                CapturePurpose::After(evidence) => evidence.binding.connection_generation,
                CapturePurpose::Observe => rec.connection.generation,
            };
            if generation != rec.connection.generation {
                return Err(DeviceError::StaleObservation {
                    reason: "capture generation expired".into(),
                });
            }
            (
                rec.key.clone(),
                rec.connection.generation,
                rec.geometry.as_ref().map_or(0, |g| g.rev),
                self.screen_hub.begin_capture(&key),
            )
        };

        let adapter = self
            .find_adapter(&target_key)
            .ok_or_else(|| DeviceError::TargetNotFound {
                target: target_key.clone(),
            })?;

        let output = adapter.observe(&target_key, &options, cancel).await?;
        let binding = Binding {
            runtime_instance: self.actions.runtime_instance,
            key: target_key,
            connection_generation: conn_gen,
            geometry_rev: geom_rev,
        };
        self.commit_capture(
            adapter.as_ref(),
            binding,
            capture_seq,
            output,
            options,
            purpose,
        )
    }

    fn commit_capture(
        &self,
        adapter: &dyn DeviceAdapter,
        binding: Binding,
        capture_seq: u64,
        mut output: crate::adapter::AdapterObserveOutput,
        options: ObserveOptions,
        purpose: CapturePurpose<'_>,
    ) -> Result<(ObservedFrame, (i32, i32)), DeviceError> {
        let target_key = binding.key.clone();
        let conn_gen = binding.connection_generation;
        let producer = match purpose {
            CapturePurpose::Screen { max_edge, last, .. } => Some((max_edge, last, xxh3_64(&output.bytes))),
            CapturePurpose::After(evidence) => {
                output.verify_evidence(evidence)?;
                None
            }
            CapturePurpose::Observe => None,
        };
        let mut cat = self.catalog.lock();
        let stale = || DeviceError::StaleObservation {
            reason: format!("capture {capture_seq} on '{target_key}' superseded during observe"),
        };
        let rev = cat.rev.saturating_add(1);
        let CatalogState { records, captures, .. } = &mut *cat;
        let rec = records.get_mut(&target_key).ok_or_else(stale)?;
        if rec.connection.phase != ConnectionPhase::Ready || rec.connection.generation != conn_gen {
            return Err(stale());
        }
        let commit = captures.entry(target_key.clone()).or_default().commit(
            &mut rec.geometry,
            binding,
            capture_seq, &mut output, &options, self.config.dedup_capacity,
        )?;
        if !commit.late {
            rec.last_verified_at_ms = Some(output.captured_at_ms);
            rec.stale_since_ms = None;
        }
        if commit.changed {
            rec.revision = rev;
            let event = WatchEvent::Upsert {
                rev,
                record: rec.clone(),
            };
            cat.rev = rev;
            Self::push_history(&mut cat, event.clone());
            let _ = self.watch_tx.send(event);
            self.screen_hub
                .rebind_geometry_for_generation(&target_key, conn_gen, &output.geometry);
        }

        cat.last_screen_errors.remove(&target_key);
        if let Some(update) = commit.writer_update() {
            adapter.commit_writer(&target_key, update);
        }
        let effective_geom_rev = commit.frame_ref.binding.geometry_rev;
        let mut duplicate = false;
        let exact_edge = producer.map(|(edge, last, hash)| {
            let signature = (output.source_seq, effective_geom_rev, hash);
            duplicate = output.source_seq > 0 && *last == signature;
            *last = signature;
            edge
        });
        if !duplicate && options.roi.is_none() && self.screen_hub.subscriber_count(&target_key) > 0 {
            let media_kind = match output.encoding {
                FrameEncoding::Png => MediaKind::Png,
                FrameEncoding::Jpeg => MediaKind::Jpeg,
                FrameEncoding::RgbaRaw => MediaKind::RgbaRaw,
            };
            let hdr = ScreenFrameHeader::new(
                media_kind,
                media_flags::FULL_FRAME | media_flags::KEYFRAME,
                generation_to_wire_epoch(conn_gen),
                effective_geom_rev,
                output.source_seq as u32,
                0,
                output.captured_at_ms.saturating_mul(1000),
            );
            self.screen_hub
                .publish_frame_for_generation_with_capture_and_size(
                    &target_key,
                    conn_gen,
                    capture_seq,
                    Some(&output.geometry),
                    Some((output.width, output.height)),
                    exact_edge,
                    ScreenFramePacket {
                        header: hdr,
                        payload: Arc::clone(&output.bytes),
                    },
                );
        }

        let origin = output.geometry.origin_px;
        Ok((output.into_frame(commit.frame_ref, &options), origin))
    }

    /// Surface 3: Open a `dive.screen.v2` consumer subscription on `binding` and
    /// ensure an on-demand shared passive frame producer is running for the target (F06).
    pub fn subscribe(
        self: &Arc<Self>,
        binding: Binding,
        offer: &ScreenOffer,
    ) -> Result<ScreenSubscription, DeviceError> {
        let _op = self.enter_operation()?;
        if binding.runtime_instance != self.actions.runtime_instance {
            return Err(DeviceError::StaleObservation {
                reason: "runtime_instance mismatch".to_owned(),
            });
        }
        let rec = {
            let cat = self.catalog.lock();
            cat.records
                .get(&binding.key)
                .cloned()
                .ok_or_else(|| DeviceError::TargetNotFound {
                    target: binding.key.clone(),
                })?
        };
        if rec.connection.phase != ConnectionPhase::Ready {
            return Err(DeviceError::StaleObservation {
                reason: format!(
                    "target '{}' is not ready (phase={:?})",
                    rec.key, rec.connection.phase
                ),
            });
        }
        if rec.connection.generation != binding.connection_generation {
            return Err(DeviceError::StaleObservation {
                reason: format!(
                    "binding connection_generation {} does not match current generation {}",
                    binding.connection_generation, rec.connection.generation
                ),
            });
        }
        let current_geom_rev = rec.geometry.as_ref().map_or(0, |g| g.rev);
        if binding.geometry_rev != current_geom_rev {
            return Err(DeviceError::StaleObservation {
                reason: format!(
                    "binding geometry_rev {} does not match current geometry_rev {current_geom_rev}",
                    binding.geometry_rev
                ),
            });
        }
        // 63a: Never fabricate JPEG/PNG when no adapter/producer owns this target;
        // empty supported list flows into ScreenHub::negotiate_codec UnsupportedCapability.
        let supported_codecs = self
            .find_adapter(&rec.key)
            .map(|a| a.supported_codecs_for_offer(&rec.key, offer))
            .unwrap_or_default();
        let control = self.actions.arbiter.effective_control_state(&rec.input_domains);
        let sub = self.screen_hub.subscribe(
            binding,
            offer,
            &supported_codecs,
            rec.geometry,
            control,
        )?;
        self.ensure_screen_producer(
            &rec.key,
            rec.connection.generation,
            offer,
            sub.ready().actual_codec,
        );
        Ok(sub)
    }

    fn ensure_screen_producer(
        self: &Arc<Self>,
        target_key: &str,
        generation: u64,
        offer: &ScreenOffer,
        codec: MediaKind,
    ) {
        let Some(adapter) = self.find_adapter(target_key) else {
            return;
        };
        let geom_rev = {
            let cat = self.catalog.lock();
            cat.records
                .get(target_key)
                .and_then(|r| r.geometry.as_ref())
                .map_or(1, |g| g.rev.max(1))
        };

        // First offer native push streaming (e.g. scrcpy v4 H.264, V42 H.264, RFB RectV1).
        {
            let mut native = self.native_screen_producers.lock();
            let native_key = (target_key.to_owned(), codec);
            if let Some(existing) = native.get(&native_key)
                && existing.generation == generation
                && !existing.cancel.is_cancelled()
            {
                return;
            }
            let producer_id = Uuid::new_v4();
            let native_cancel = self.actions.stopping.child_token();
            let rt_for_drop = Arc::downgrade(self);
            let drop_key = native_key.clone();
            let producer = self.actions.tasks.token();
            let guard = NativeStreamGuard::new(move || {
                drop(producer);
                if let Some(rt) = rt_for_drop.upgrade() {
                    let mut map = rt.native_screen_producers.lock();
                    if map
                        .get(&drop_key)
                        .is_some_and(|h| h.producer_id == producer_id)
                    {
                        map.remove(&drop_key);
                    }
                }
            });
            // Pre-register before spawning so an immediate task exit on another worker
            // thread always finds its own `producer_id` slot when `guard` drops.
            if let Some(old) = native.insert(
                native_key.clone(),
                ProducerHandle {
                    producer_id,
                    generation,
                    cancel: native_cancel.clone(),
                },
            ) {
                old.cancel.cancel();
            }
            drop(native);
            if adapter.start_native_stream(
                target_key,
                generation,
                geom_rev,
                codec,
                Arc::clone(&self.screen_hub),
                native_cancel,
                guard,
            ) {
                return;
            }
            // Adapter declined native push: `guard` already dropped and cleared the slot
            // above; fall through to the shared passive polling producer.
        }

        let mut producers = self.screen_producers.lock();
        if let Some(existing) = producers.get(target_key)
            && existing.generation == generation
            && !existing.cancel.is_cancelled()
        {
            return;
        }
        if let Some(old) = producers.remove(target_key) {
            old.cancel.cancel();
        }
        let producer_id = Uuid::new_v4();
        let prod_cancel = self.actions.stopping.child_token();
        producers.insert(
            target_key.to_owned(),
            ProducerHandle {
                producer_id,
                generation,
                cancel: prod_cancel.clone(),
            },
        );
        drop(producers);

        let rt = Arc::clone(self);
        let key = target_key.to_owned();
        let default_fps = offer
            .fps
            .unwrap_or(self.config.default_screen_fps)
            .max(1);
        let resync = self.screen_hub.resync_notify(&key);
        let sub_change = self.screen_hub.subscriber_change_notify(&key);

        self.actions.tasks.spawn(async move {
            let mut last_published: HashMap<(MediaKind, Option<u32>), (u64, u32, u64)> = HashMap::new();
            loop {
                if prod_cancel.is_cancelled() || rt.screen_hub.subscriber_count(&key) == 0 {
                    break;
                }
                let current_gen_ok = {
                    let cat = rt.catalog.lock();
                    cat.records.get(&key).is_some_and(|r| {
                        r.connection.phase == ConnectionPhase::Ready
                            && r.connection.generation == generation
                    })
                };
                if !current_gen_ok {
                    break;
                }

                // F06: Dynamically serve EVERY active `(codec, max_edge)` subscriber spec
                // not already handled by a native push producer.
                let specs: Vec<_> = rt
                    .screen_hub
                    .active_consumer_specs(&key)
                    .into_iter()
                    .filter(|s| {
                        let native = rt.native_screen_producers.lock();
                        !native
                            .get(&(key.clone(), s.codec))
                            .is_some_and(|h| h.generation == generation && !h.cancel.is_cancelled())
                    })
                    .collect();
                if specs.is_empty() {
                    break;
                }
                let max_fps = specs
                    .iter()
                    .filter_map(|s| s.fps)
                    .max()
                    .unwrap_or(default_fps)
                    .max(1);
                // 63a: Schedule next frame from capture START time without an artificial 16ms floor
                // or "capture then sleep full interval" double penalty.
                let tick_start = tokio::time::Instant::now();
                let interval = Duration::from_micros((1_000_000u64 / u64::from(max_fps)).max(1_000));
                let mut fatal_capture_loss = false;

                for spec in specs {
                    if prod_cancel.is_cancelled() {
                        break;
                    }
                    let frame_encoding = match spec.codec {
                        MediaKind::Png => FrameEncoding::Png,
                        MediaKind::RgbaRaw => FrameEncoding::RgbaRaw,
                        _ => FrameEncoding::Jpeg,
                    };
                    let opts = ObserveOptions {
                        passive: true,
                        encoding: frame_encoding,
                        quality: Some(80),
                        max_size: spec.max_edge.map(|e| (e, e)),
                        roi: None,
                        include_accessibility: false,
                        overlay: None,
                    };
                    let last = last_published.entry((spec.codec, spec.max_edge)).or_default();
                    let purpose = CapturePurpose::Screen {
                        generation,
                        max_edge: spec.max_edge,
                        last,
                    };
                    match rt.capture_frame(&key, opts, prod_cancel.clone(), purpose).await {
                        Ok(_) | Err(DeviceError::StaleObservation { .. }) => continue,
                        Err(err) => {
                            let err_msg = err.to_string();
                            tracing::warn!(
                                target = %key,
                                error = %err_msg,
                                "screen polling producer capture failed"
                            );
                            rt.catalog
                                .lock()
                                .last_screen_errors
                                .insert(key.clone(), err_msg.clone());
                            if matches!(
                                err,
                                DeviceError::TargetUnavailable { .. }
                                    | DeviceError::TargetNotFound { .. }
                            ) {
                                let _ = rt
                                    .screen_hub
                                    .emit_lost(&key, format!("capture_failed: {err_msg}"));
                                fatal_capture_loss = true;
                                break;
                            }
                        }
                    }
                }

                if fatal_capture_loss {
                    break;
                }

                let next_tick = tick_start + interval;
                if next_tick > tokio::time::Instant::now() {
                    tokio::select! {
                        biased;
                        _ = prod_cancel.cancelled() => break,
                        _ = sub_change.notified() => {
                            last_published.clear();
                        },
                        _ = resync.notified() => {
                            last_published.clear();
                        },
                        _ = tokio::time::sleep_until(next_tick) => {},
                    }
                } else {
                    tokio::task::yield_now().await;
                }
            }
            // F04: Remove ONLY our exact `producer_id` slot so we never disturb a
            // newer descendant producer spawned while this task was winding down.
            let mut producers = rt.screen_producers.lock();
            if producers
                .get(&key)
                .is_some_and(|h| h.producer_id == producer_id)
            {
                producers.remove(&key);
            }
        });
    }

    /// Surface 2: Atomically acquire physical write authority over all input
    /// domains required by `target_keys`.
    ///
    /// Legacy boolean signature kept for backward compatibility: `override_soft_takeover`
    /// passes an explicit `Some(bool)`. For H2 domain-policy-driven `last_actor_wins`,
    /// call [`Self::claim_with_policy`] with `None`.
    pub fn claim(
        &self,
        target_keys: &[String],
        owner_id: &str,
        override_soft_takeover: bool,
    ) -> Result<DeviceLease, DeviceError> {
        self.claim_with_policy(target_keys, owner_id, Some(override_soft_takeover))
    }

    fn claim_reservations(&self, target_keys: &[String], owner_id: &str) -> Result<Vec<DomainReservation>, DeviceError> {
        if target_keys.is_empty() || owner_id.trim().is_empty() {
            return Err(DeviceError::InvalidRequest {
                message: "claim requires non-empty target_keys and owner_id".to_owned(),
            });
        }
        let mut reservations = Vec::new();
        for raw in target_keys {
            let domains = self.resolve_domains_for_target(raw);
            if domains.is_empty() {
                return Err(DeviceError::TargetNotFound { target: raw.clone() });
            }
            reservations.extend(domains.into_iter().map(DomainReservation::write));
        }
        Ok(reservations)
    }

    /// Surface 2 (v2): Atomically acquire physical write authority with tri-state
    /// soft-takeover policy (`None` follows each domain's `ControlPolicy::last_actor_wins`).
    pub fn claim_with_policy(
        &self,
        target_keys: &[String],
        owner_id: &str,
        soft_override: Option<bool>,
    ) -> Result<DeviceLease, DeviceError> {
        let _op = self.enter_operation()?;
        let reservations = self.claim_reservations(target_keys, owner_id)?;
        let acquired = self
            .actions.arbiter
            .acquire_lease_with_policy(owner_id, &reservations, soft_override)
            .map_err(|conflicts| self.map_conflicts_to_error(&conflicts))?;
        let domains = acquired
            .receipt
            .domains
            .into_iter()
            .map(|r| r.key)
            .collect();
        Ok(DeviceLease {
            lease_id: acquired.receipt.grant_id,
            runtime_instance: self.actions.runtime_instance,
            owner_id: owner_id.to_owned(),
            domains,
            epoch: acquired.receipt.epoch,
            emergency_epoch: acquired.emergency_epoch,
        })
    }

    fn map_conflicts_to_error(&self, conflicts: &[divekit_contract::DomainConflict]) -> DeviceError {
        if conflicts.iter().any(|c| c.reason == "emergency_stop_latched") {
            return DeviceError::EmergencyStopLatched {
                epoch: self.actions.arbiter.emergency_epoch(),
            };
        }
        if let Some(human) = conflicts
            .iter()
            .find(|c| c.reason.starts_with("human_"))
        {
            return DeviceError::HumanTakeoverActive {
                domain: human.key.display_label(),
                reason: human.reason.clone(),
            };
        }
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
        DeviceError::ResourceBusy { detail }
    }

    async fn acquire_lease_with_reclaim(
        &self,
        owner_id: &str,
        reservations: &[DomainReservation],
        soft_override: Option<bool>,
    ) -> Result<crate::arbiter::AcquiredLease, Vec<divekit_contract::DomainConflict>> {
        match self
            .actions.arbiter
            .acquire_lease_with_policy(owner_id, reservations, soft_override)
        {
            Ok(acquired) => Ok(acquired),
            Err(conflicts) if conflicts.iter().any(|c| c.holder_id.starts_with("core:")) => {
                let hook = self.actions.on_reclaim_stale_holders.read().clone();
                if let Some(reclaim) = hook {
                    reclaim().await;
                    self.actions.arbiter
                        .acquire_lease_with_policy(owner_id, reservations, soft_override)
                } else {
                    Err(conflicts)
                }
            }
            Err(conflicts) => Err(conflicts),
        }
    }

    /// Async variant of [`Self::claim`] that lazily reclaims exited TTL-less
    /// external Core lease holders when encountering a `core:*` conflict (F01).
    pub async fn claim_async(
        &self,
        target_keys: &[String],
        owner_id: &str,
        override_soft_takeover: bool,
    ) -> Result<DeviceLease, DeviceError> {
        self.claim_async_with_policy(target_keys, owner_id, Some(override_soft_takeover))
            .await
    }

    /// Async v2 variant of [`Self::claim_with_policy`] supporting tri-state `soft_override`.
    pub async fn claim_async_with_policy(
        &self,
        target_keys: &[String],
        owner_id: &str,
        soft_override: Option<bool>,
    ) -> Result<DeviceLease, DeviceError> {
        let _op = self.enter_operation()?;
        let reservations = self.claim_reservations(target_keys, owner_id)?;
        let acquired = self
            .acquire_lease_with_reclaim(owner_id, &reservations, soft_override)
            .await
            .map_err(|conflicts| self.map_conflicts_to_error(&conflicts))?;
        let domains = acquired
            .receipt
            .domains
            .into_iter()
            .map(|r| r.key)
            .collect();
        Ok(DeviceLease {
            lease_id: acquired.receipt.grant_id,
            runtime_instance: self.actions.runtime_instance,
            owner_id: owner_id.to_owned(),
            domains,
            epoch: acquired.receipt.epoch,
            emergency_epoch: acquired.emergency_epoch,
        })
    }

    /// Release a previously acquired [`DeviceLease`], cancelling its grant token
    /// and flushing held inputs on affected adapters BEFORE freeing the domain (F02/H3).
    pub async fn release_lease(&self, lease_id: u64) -> Result<(), DeviceError> {
        self.release_lease_checked(lease_id, None, None).await
    }

    /// R6-02 + H3: Release a lease with optional `runtime_instance` and `owner_id`
    /// verification. Prevents stale post-restart `lease_id=1` calls from killing
    /// a new instance's lease #1, and records honest `cleanup_unconfirmed` state
    /// for real retry if a live adapter input flush fails.
    pub async fn release_lease_checked(
        &self,
        lease_id: u64,
        expected_runtime_instance: Option<Uuid>,
        expected_owner_id: Option<&str>,
    ) -> Result<(), DeviceError> {
        if let Some(expected_rt) = expected_runtime_instance
            && expected_rt != self.actions.runtime_instance
        {
            return Err(DeviceError::StaleObservation {
                reason: format!(
                    "release_lease runtime_instance mismatch: expected {expected_rt}, active {}",
                    self.actions.runtime_instance
                ),
            });
        }
        let runtime = self.live_handle()?;
        let quarantined = self
            .actions.arbiter
            .quarantine_for_release_checked(lease_id, expected_owner_id)?;

        let (qid_opt, owner_id, domains) = match quarantined {
            Some((qid, owner_id, domains)) => (Some(qid), owner_id, domains),
            None => {
                // H3: If a previous live release attempt failed to confirm key release,
                // retrying `release_lease(lease_id)` MUST retry the actual adapter flush
                // instead of silently returning Ok(()).
                let retry_entry = self.unconfirmed_lease_releases.lock().get(&lease_id).cloned();
                match retry_entry {
                    Some((owner_id, domains)) => {
                        if let Some(expected) = expected_owner_id
                            && owner_id != expected
                        {
                            return Err(DeviceError::NotPermitted {
                                reason: format!(
                                    "lease {lease_id} cleanup belongs to owner '{owner_id}', not '{expected}'"
                                ),
                            });
                        }
                        (None, owner_id, domains)
                    }
                    None => return Ok(()),
                }
            }
        };

        // Keep quarantine until confirmation even if the caller drops its action
        // while the adapter is already releasing inputs.
        self.actions.tasks
            .spawn(async move { runtime.flush_lease_release(lease_id, qid_opt, owner_id, domains).await })
            .await
            .map_err(|err| DeviceError::AdapterFailure {
                message: format!("lease cleanup task failed: {err}"),
            })?
    }

    async fn flush_lease_release(
        &self,
        lease_id: u64,
        qid_opt: Option<u64>,
        owner_id: String,
        domains: Vec<PhysicalDomainKey>,
    ) -> Result<(), DeviceError> {
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        let mut jobs = Vec::new();
        let mut seen: HashSet<(String, String)> = HashSet::new();
        for domain in &domains {
            let tkey = domain_to_target_key(domain);
            for adapter in &adapters {
                if !adapter_covers_domain(adapter.as_ref(), domain) {
                    continue;
                }
                if seen.insert((adapter.adapter_id().to_owned(), tkey.clone())) {
                    jobs.push((Arc::clone(adapter), tkey.clone(), Some(owner_id.clone())));
                }
            }
        }
        let (_released, unconfirmed) = self.flush_targets_concurrently(jobs).await;
        if let Some(qid) = qid_opt {
            self.actions.arbiter.release_quarantine(qid);
        }
        if let Some(first) = unconfirmed.first() {
            self.unconfirmed_lease_releases
                .lock()
                .insert(lease_id, (owner_id.clone(), domains));
            tracing::warn!(
                lease_id,
                owner_id = %owner_id,
                target = %first.target_key,
                adapter = %first.adapter_id,
                reason = %first.reason,
                "release_lease adapter input release unconfirmed; quarantine cleared to avoid deadlock and retry state retained (H3)"
            );
            return Err(DeviceError::AdapterFailure {
                message: format!(
                    "cleanup_unconfirmed on '{}' ({}): {}",
                    first.target_key, first.adapter_id, first.reason
                ),
            });
        }
        self.unconfirmed_lease_releases.lock().remove(&lease_id);
        Ok(())
    }

    // An atomic act has no public lease receipt. Keep failed releases addressable
    // by target for retry or reconnect, even if the awaiting caller disappears.
    async fn finish_action_cleanup(
        &self,
        binding: Binding,
        owner_id: String,
        quarantine: Option<u64>,
    ) -> Option<String> {
        let target = &binding.key;
        let jobs = self
            .find_adapter(target)
            .into_iter()
            .map(|adapter| (adapter, target.clone(), Some(owner_id.clone())))
            .collect();
        let (_, failed) = self.flush_targets_concurrently(jobs).await;
        let reason = failed.first().map(|info| info.reason.clone());
        if let Some(qid) = quarantine {
            let catalog = self.catalog.lock();
            let same_generation = catalog
                .records
                .get(target)
                .is_some_and(|r| r.connection.generation == binding.connection_generation);
            if reason.is_some() && same_generation {
                self.disconnect_quarantines
                    .lock()
                    .entry(target.clone())
                    .or_default()
                    .push(qid);
            } else {
                self.actions.arbiter.release_quarantine(qid);
            }
        }
        reason
    }

    fn live_handle(&self) -> Result<Arc<Self>, DeviceError> {
        self.self_ref.upgrade().ok_or_else(|| DeviceError::Cancelled {
            reason: "device runtime has been dropped".into(),
        })
    }

    /// Automation always obeys manual locks, including when hosted in the UI process.
    pub async fn act(
        &self,
        envelope: ActionEnvelope,
        caller_cancel: CancellationToken,
    ) -> Result<ActionReceipt, DeviceError> {
        self.act_with_origin(envelope, caller_cancel, ActorOrigin::Agent).await
    }

    /// In-process callers select Human only for actual panel input. IPC authenticates
    /// that origin before entering this method.
    pub async fn act_with_origin(
        &self,
        envelope: ActionEnvelope,
        caller_cancel: CancellationToken,
        actor_origin: ActorOrigin,
    ) -> Result<ActionReceipt, DeviceError> {
        self.act_with_frame(envelope, caller_cancel, actor_origin)
            .await
            .map(|(receipt, _)| receipt)
    }

    /// Only the leader receives the encoded pixels. Replays carry the original evidence reference.
    pub async fn act_with_frame(
        &self,
        envelope: ActionEnvelope,
        caller_cancel: CancellationToken,
        actor_origin: ActorOrigin,
    ) -> Result<(ActionReceipt, Option<ObservedFrame>), DeviceError> {
        let runtime = self.live_handle()?;
        let _op = self.enter_operation()?;
        if envelope.steps.len() > MAX_ACTION_BATCH_STEPS {
            return Err(DeviceError::InvalidRequest {
                message: format!(
                    "act steps count {} must be in 1..={MAX_ACTION_BATCH_STEPS}",
                    envelope.steps.len()
                ),
            });
        }
        ActionKernel::act(DeviceAction(runtime), envelope, caller_cancel, actor_origin).await
    }

    /// Surface 2 (H1): Real human input preempt begin (pointer DOWN / key DOWN / touch DOWN).
    /// Immediately revokes any in-flight agent write grants on the target's physical domains,
    /// flushes those revoked agents' held keys/buttons concurrently with a bounded timeout,
    /// preserves any pre-existing `ManualLock` without downgrading it, and pins an active
    /// human gesture session (`human_gesture_active`) with NO artificial 10s expiry.
    pub async fn human_preempt_begin(
        &self,
        target_key: &str,
        session_id: &str,
        owner_id: &str,
        cause: Option<String>,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        self.begin_gesture(target_key, session_id, owner_id, cause, None, None).await
    }

    pub(crate) async fn begin_gesture(
        &self,
        target_key: &str,
        session_id: &str,
        owner_id: &str,
        cause: Option<String>,
        connection: Option<u64>,
        #[cfg_attr(not(feature = "ipc"), allow(unused_variables))] subscription: Option<Uuid>,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        let domains = self.resolve_domains_for_target(&canonical);
        let (control, revoked_epoch, revoked_grants) = {
            #[cfg(feature = "ipc")]
            let mut screens = self.gesture_screens.lock();
            #[cfg(feature = "ipc")]
            let screen = {
                let group = screens.get_mut(&(canonical.clone(), session_id.trim().into()));
                match subscription {
                    Some(sub) => Some(group.and_then(|g| g.iter_mut().find(|s| s.subscription == sub))
                        .ok_or_else(|| DeviceError::StaleObservation { reason: "gesture subscription expired".into() })?),
                    None => group.and_then(|g| g.last_mut()),
                }
            };
            let result = self
                .actions
                .arbiter
                .as_contract()
                .begin_gesture_on_connection(&domains, session_id, owner_id, cause, connection)?;
            #[cfg(feature = "ipc")]
            if let (Some(id), Some(screen)) = (connection, screen) {
                screen.controls.insert(id);
            }
            result
        };
        let mut receipt = self
            .finish_preemption(canonical, domains, control, revoked_epoch, revoked_grants)
            .await;
        receipt.gesture_connection = connection;
        Ok(receipt)
    }

    /// Called by an adapter only after a user-configured handoff has matched.
    /// Preserve a stronger manual lock, and stop the old task without creating a gesture.
    pub async fn trigger_soft_handoff(
        &self,
        target_key: &str,
        reason: impl Into<String>,
    ) -> Option<ControlTransitionReceipt> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key).unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        let domains = self.resolve_domains_for_target(&canonical);
        let (control, epoch, grants) =
            self.actions.arbiter
                .engage_host_soft_pause(&domains, "explicit_handoff", Some(reason.into()))?;
        Some(self.finish_preemption(canonical, domains, control, epoch, grants).await)
    }

    async fn finish_preemption(
        &self,
        canonical: String,
        domains: Vec<PhysicalDomainKey>,
        control: ControlState,
        revoked_epoch: u64,
        revoked_grants: Vec<divekit_contract::RevokedGrantSummary>,
    ) -> ControlTransitionReceipt {
        let (released_adapters, unconfirmed) = if revoked_grants.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let mut affected_domains = domains.clone();
            for grant in &revoked_grants {
                for k in &grant.write_keys {
                    if !affected_domains.contains(k) {
                        affected_domains.push(k.clone());
                    }
                }
            }
            let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
            let mut target_keys: Vec<String> = vec![canonical.clone()];
            for d in &affected_domains {
                let tk = domain_to_target_key(d);
                if !target_keys.contains(&tk) {
                    target_keys.push(tk);
                }
            }
            {
                let cat = self.catalog.lock();
                for (k, rec) in &cat.records {
                    if rec
                        .input_domains
                        .iter()
                        .any(|d| affected_domains.contains(d))
                        && !target_keys.contains(k)
                    {
                        target_keys.push(k.clone());
                    }
                }
            }
            let mut jobs = Vec::new();
            let mut seen: HashSet<(String, String, Option<String>)> = HashSet::new();
            for grant in &revoked_grants {
                for tkey in &target_keys {
                    for adapter in &adapters {
                        if !adapter.owns_target(tkey) {
                            continue;
                        }
                        let key = (
                            adapter.adapter_id().to_owned(),
                            tkey.clone(),
                            Some(grant.owner_id.clone()),
                        );
                        if seen.insert(key) {
                            jobs.push((
                                Arc::clone(adapter),
                                tkey.clone(),
                                Some(grant.owner_id.clone()),
                            ));
                        }
                    }
                }
            }
            self.flush_targets_concurrently(jobs).await
        };

        self.screen_hub.publish_takeover(&canonical, control.clone());
        self.sync_control_into_catalog(&domains);

        ControlTransitionReceipt {
            target_key: Some(canonical),
            domains,
            control: Some(control),
            emergency_latched: self.actions.arbiter.is_emergency_latched(),
            emergency_epoch: self.actions.arbiter.emergency_epoch(),
            revoked_epoch,
            revoked_owners: revoked_grants
                .into_iter()
                .map(|grant| grant.owner_id)
                .collect(),
            gesture_connection: None,
            released_adapters,
            cleanup_unconfirmed: unconfirmed
                .into_iter()
                .map(|u| format!("{} ({}): {}", u.target_key, u.adapter_id, u.reason))
                .collect(),
        }
    }

    /// Surface 2 (H1): Real human gesture end (pointer UP / key UP / touch UP).
    /// Removes `session_id` from active gestures; once all active human gestures on a
    /// domain finish, the domain rests in `Soft` (naturally reclaimable by the next
    /// agent intent under `last_actor_wins = true`) or preserves `ManualLock` if locked.
    pub async fn human_gesture_end(
        &self,
        target_key: &str,
        session_id: &str,
        cause: Option<String>,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        Ok(self.end_gesture(target_key, session_id, cause, None).await)
    }

    pub(crate) async fn end_gesture(
        &self,
        target_key: &str,
        session_id: &str,
        cause: Option<String>,
        connection: Option<u64>,
    ) -> ControlTransitionReceipt {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        let domains = self.resolve_domains_for_target(&canonical);
        let (control, epoch, ended, release_owner) = {
            #[cfg(feature = "ipc")]
            let mut screens = self.gesture_screens.lock();
            let (control, epoch, ended, release_owner) = self
                .actions
                .arbiter
                .as_contract()
                .end_gesture_with_owner(&domains, session_id, cause, connection);
            #[cfg(feature = "ipc")]
            if let Some(group) = screens.get_mut(&(canonical.clone(), session_id.trim().into())) {
                for screen in group {
                    if let Some(id) = connection {
                        screen.controls.remove(&id);
                    } else if ended {
                        // An unqualified UP succeeds only for the sole remaining DOWN.
                        // Keep the screen lock through removal so a new DOWN cannot race it.
                        screen.controls.clear();
                    }
                }
            }
            (control, epoch, ended, release_owner)
        };
        let mut jobs = Vec::new();
        let revoked_owners = release_owner.iter().cloned().collect();
        if let Some(owner) = release_owner {
            let mut pending = self.actions.human_lock_cancels.lock();
            for key in &domains {
                if let Some(token) = pending.remove(&(key.clone(), owner.clone())) {
                    token.cancel();
                }
            }
            if let Some(adapter) = self.find_adapter(&canonical) {
                jobs.push((adapter, canonical.clone(), Some(owner)));
            }
        }
        if ended {
            self.screen_hub.publish_takeover(&canonical, control.clone());
            self.sync_control_into_catalog(&domains);
        }
        let (released_adapters, unconfirmed) = self.flush_targets_concurrently(jobs).await;
        ControlTransitionReceipt {
            target_key: Some(canonical),
            domains,
            control: Some(control),
            emergency_latched: self.actions.arbiter.is_emergency_latched(),
            emergency_epoch: self.actions.arbiter.emergency_epoch(),
            revoked_epoch: epoch,
            revoked_owners,
            gesture_connection: connection,
            released_adapters,
            cleanup_unconfirmed: unconfirmed
                .into_iter()
                .map(|u| format!("{} ({}): {}", u.target_key, u.adapter_id, u.reason))
                .collect(),
        }
    }

    /// Surface 2 (High-Priority): Engage human takeover (ManualLock or Soft) or
    /// agent pause, immediately revoking active epochs and releasing held inputs
    /// concurrently with a bounded timeout (H3). Runtime locks are strictly in-memory (H7).
    pub async fn takeover(
        &self,
        target_key: &str,
        actor: ActorOrigin,
        kind: ControlKind,
        owner_id: &str,
        cause: Option<String>,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        let domains = self.resolve_domains_for_target(&canonical);
        let (control, revoked_epoch, revoked_grants) =
            self.actions.arbiter
                .engage_takeover_detailed(&domains, actor, kind, owner_id, cause)?;

        // F02/H3: Release held inputs concurrently across ALL adapters covering ANY
        // affected domain with bounded timeout.
        let mut affected_domains = domains.clone();
        for grant in &revoked_grants {
            for k in &grant.write_keys {
                if !affected_domains.contains(k) {
                    affected_domains.push(k.clone());
                }
            }
        }
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        let mut target_keys: Vec<String> = vec![canonical.clone()];
        for d in &affected_domains {
            let tk = domain_to_target_key(d);
            if !target_keys.contains(&tk) {
                target_keys.push(tk);
            }
        }
        {
            let cat = self.catalog.lock();
            for (k, rec) in &cat.records {
                if rec
                    .input_domains
                    .iter()
                    .any(|d| affected_domains.contains(d))
                    && !target_keys.contains(k)
                {
                    target_keys.push(k.clone());
                }
            }
        }
        let mut jobs = Vec::new();
        let mut seen: HashSet<(String, String)> = HashSet::new();
        for tkey in &target_keys {
            for adapter in &adapters {
                if !adapter.owns_target(tkey) {
                    continue;
                }
                if seen.insert((adapter.adapter_id().to_owned(), tkey.clone())) {
                    jobs.push((Arc::clone(adapter), tkey.clone(), None));
                }
            }
        }
        let (released_adapters, unconfirmed) = self.flush_targets_concurrently(jobs).await;

        self.screen_hub.publish_takeover(&canonical, control.clone());
        self.sync_control_into_catalog(&domains);

        Ok(ControlTransitionReceipt {
            target_key: Some(canonical),
            domains,
            control: Some(control),
            emergency_latched: self.actions.arbiter.is_emergency_latched(),
            emergency_epoch: self.actions.arbiter.emergency_epoch(),
            revoked_epoch,
            revoked_owners: revoked_grants
                .into_iter()
                .map(|grant| grant.owner_id)
                .collect(),
            gesture_connection: None,
            released_adapters,
            cleanup_unconfirmed: unconfirmed
                .into_iter()
                .map(|u| format!("{} ({}): {}", u.target_key, u.adapter_id, u.reason))
                .collect(),
        })
    }

    /// Surface 2 (High-Priority): Release takeover / pause on `target_key`.
    pub async fn release_takeover(
        &self,
        target_key: &str,
        actor: ActorOrigin,
        cause: Option<String>,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        self.release_takeover_for_owner(target_key, actor, None, cause)
            .await
    }

    /// Owner-checked release of takeover / agent pause (F03/H3/H7).
    pub async fn release_takeover_for_owner(
        &self,
        target_key: &str,
        actor: ActorOrigin,
        owner_id: Option<&str>,
        cause: Option<String>,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        let canonical = {
            let cat = self.catalog.lock();
            Self::resolve_target_key_locked(&cat, target_key)
                .unwrap_or_else(|| canonicalize_target_key(target_key))
        };
        let domains = self.resolve_domains_for_target(&canonical);

        // B09/F01/H3: When releasing a Human takeover lock, abort any in-flight trusted
        // human passthrough action and flush held inputs concurrently BEFORE freeing
        // the domain back to agents.
        let releasing_human_lock = actor == ActorOrigin::Human
            && domains.iter().any(|d| {
                let cs = self.actions.arbiter.control_state(d);
                self.actions.arbiter.has_active_human_gesture(d)
                    || (cs.holder == divekit_contract::ControlHolder::Human
                        && owner_id
                            .map(|expected| cs.owner_id.as_deref() == Some(expected))
                            .unwrap_or(true))
            });
        let mut revoked_owners = Vec::new();
        let (released_adapters, unconfirmed) = if releasing_human_lock {
            {
                let mut hmap = self.actions.human_lock_cancels.lock();
                hmap.retain(|(domain, owner), token| {
                    if domains.contains(domain) && owner_id.is_none_or(|expected| expected == owner)
                    {
                        revoked_owners.push(owner.clone());
                        token.cancel();
                        false
                    } else {
                        true
                    }
                });
            }
            let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
            let mut target_keys: Vec<String> = vec![canonical.clone()];
            for d in &domains {
                let tk = domain_to_target_key(d);
                if !target_keys.contains(&tk) {
                    target_keys.push(tk);
                }
            }
            {
                let cat = self.catalog.lock();
                for (k, rec) in &cat.records {
                    if rec.input_domains.iter().any(|d| domains.contains(d))
                        && !target_keys.contains(k)
                    {
                        target_keys.push(k.clone());
                    }
                }
            }
            let mut jobs = Vec::new();
            let mut seen: HashSet<(String, String)> = HashSet::new();
            for tkey in &target_keys {
                for adapter in &adapters {
                    if !adapter.owns_target(tkey) {
                        continue;
                    }
                    if seen.insert((adapter.adapter_id().to_owned(), tkey.clone())) {
                        jobs.push((
                            Arc::clone(adapter),
                            tkey.clone(),
                            owner_id.map(str::to_owned),
                        ));
                    }
                }
            }
            self.flush_targets_concurrently(jobs).await
        } else {
            (Vec::new(), Vec::new())
        };
        revoked_owners.sort();
        revoked_owners.dedup();

        let (control, revoked_epoch) =
            self.actions.arbiter
                .release_takeover_for_owner(&domains, actor, owner_id, cause)?;
        self.screen_hub.publish_takeover(&canonical, control.clone());
        self.sync_control_into_catalog(&domains);

        Ok(ControlTransitionReceipt {
            target_key: Some(canonical),
            domains,
            control: Some(control),
            emergency_latched: self.actions.arbiter.is_emergency_latched(),
            emergency_epoch: self.actions.arbiter.emergency_epoch(),
            revoked_epoch,
            revoked_owners,
            gesture_connection: None,
            released_adapters,
            cleanup_unconfirmed: unconfirmed
                .into_iter()
                .map(|u| format!("{} ({}): {}", u.target_key, u.adapter_id, u.reason))
                .collect(),
        })
    }

    /// Surface 2: Configure per-domain coexistence policy (`auto_yield`, `deadband_px`,
    /// `last_actor_wins`), forwarding local changes to the host callback when wired (F03).
    pub fn set_control_policy(&self, target_key: &str, policy: ControlPolicy) -> ControlState {
        let domains = self.resolve_domains_for_target(target_key);
        let mut last = ControlState::default();
        for d in &domains {
            last = self.actions.arbiter.set_policy(d.clone(), policy);
        }
        self.sync_control_into_catalog(&domains);
        if domains.contains(&PhysicalDomainKey::Local) {
            if let Some(cb) = self.on_local_policy_changed.read().clone() {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(cb(policy));
                }
            }
        }
        last
    }

    /// Async variant of [`Self::set_control_policy`] that awaits the host-side sync
    /// callback before returning (used by IPC so Core reads the updated policy immediately).
    pub async fn set_control_policy_and_sync(
        &self,
        target_key: &str,
        policy: ControlPolicy,
    ) -> ControlState {
        let domains = self.resolve_domains_for_target(target_key);
        let mut last = ControlState::default();
        for d in &domains {
            last = self.actions.arbiter.set_policy(d.clone(), policy);
        }
        self.sync_control_into_catalog(&domains);
        if domains.contains(&PhysicalDomainKey::Local) {
            let cb = self.on_local_policy_changed.read().clone();
            if let Some(cb) = cb {
                cb(policy).await;
            }
        }
        last
    }

    /// Non-emergency local revocation for routine host `Stop` / `Shutdown`:
    /// cancels active local write grants and releases local held inputs WITHOUT
    /// latching `emergency_latched` or persisting any emergency stop state to disk.
    pub async fn revoke_local_without_estop(&self, reason: impl Into<String>) {
        let domains = vec![PhysicalDomainKey::Local];
        let (_epoch, _revoked) = self.actions.arbiter.revoke_domains_detailed(&domains, reason);
        self.sync_control_into_catalog(&domains);
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        for adapter in adapters {
            if adapter.owns_target("local:primary") {
                let _ = adapter.release_all_inputs().await;
            }
        }
    }

    /// Synchronously engage a host-owned soft pause on `target_key` (used by
    /// host `SessionState::Paused` so callers see the lock immediately before
    /// the IPC reply returns; async input flush can run concurrently).
    pub fn engage_host_soft_pause_sync(
        &self,
        target_key: &str,
        owner_id: &str,
        cause: Option<String>,
    ) {
        let canonical = canonicalize_target_key(target_key);
        let domains = self.resolve_domains_for_target(&canonical);
        // F03: Never overwrite a pre-existing Human/ManualLock with a host soft pause.
        if let Some((control, _epoch, _revoked)) = self
            .actions.arbiter
            .engage_host_soft_pause(&domains, owner_id, cause)
        {
            self.screen_hub.publish_takeover(&canonical, control);
            self.sync_control_into_catalog(&domains);
        }
    }

    /// Synchronously clear a host-owned soft pause ONLY when the current lock
    /// is still a `Soft` lock owned by `expected_owner_id` (never disturbs a
    /// real `Human / ManualLock` or another owner's lock).
    pub fn release_host_soft_pause_sync(
        &self,
        target_key: &str,
        expected_owner_id: &str,
        cause: Option<String>,
    ) -> bool {
        let canonical = canonicalize_target_key(target_key);
        let domains = self.resolve_domains_for_target(&canonical);
        if let Some((control, _epoch)) =
            self.actions.arbiter
                .release_soft_takeover_if_owner(&domains, expected_owner_id, cause)
        {
            self.screen_hub.publish_takeover(&canonical, control);
            self.sync_control_into_catalog(&domains);
            true
        } else {
            false
        }
    }

    /// Flush held inputs on adapters covering `Local` (non-blocking helper for
    /// synchronous host pause hooks).
    pub async fn release_local_inputs(&self) {
        let adapters: Vec<Arc<dyn DeviceAdapter>> = self.adapters.read().clone();
        for adapter in adapters {
            if adapter.owns_target("local:primary") {
                let _ = adapter.release_all_inputs().await;
            }
        }
    }

    /// Surface 2 (High-Priority Global Estop): Latch `emergency_latched` in-memory (H7),
    /// revoke all active leases/epochs immediately, concurrently release all held inputs
    /// on every registered adapter with a bounded timeout (H3), notify host, and broadcast
    /// `WatchEvent::Emergency`.
    pub async fn emergency_stop(&self, reason: impl Into<String>) -> ControlTransitionReceipt {
        let reason = reason.into();
        self.actions.estop_cancel.lock().cancel();
        let (estop_epoch, affected_domains, revoked_owners) = self
            .actions
            .arbiter
            .engage_emergency_stop_detailed(reason.clone());

        // F03/H3: Release held physical keys/buttons CONCURRENTLY with bounded timeout
        // so a hung remote never delays local desktop or phone key release!
        let (released_adapters, unconfirmed) = self.flush_all_adapters_concurrently().await;

        if let Some(cb) = self.on_emergency_stop.read().clone() {
            cb(reason.clone());
        }

        {
            let mut cat = self.catalog.lock();
            cat.rev = cat.rev.saturating_add(1);
            let ev = WatchEvent::Emergency {
                rev: cat.rev,
                latched: true,
                epoch: estop_epoch,
                reason,
            };
            Self::push_history(&mut cat, ev.clone());
            drop(cat);
            let _ = self.watch_tx.send(ev);
        }

        ControlTransitionReceipt {
            target_key: None,
            domains: affected_domains,
            control: None,
            emergency_latched: true,
            emergency_epoch: estop_epoch,
            revoked_epoch: estop_epoch,
            revoked_owners,
            gesture_connection: None,
            released_adapters,
            cleanup_unconfirmed: unconfirmed
                .into_iter()
                .map(|u| format!("{}: {}", u.adapter_id, u.reason))
                .collect(),
        }
    }

    /// Explicitly clear latched global emergency stop (Human / System origin only).
    pub fn clear_emergency_stop(
        &self,
        actor: ActorOrigin,
    ) -> Result<ControlTransitionReceipt, DeviceError> {
        let estop_epoch = self.actions.arbiter.clear_emergency_stop(actor)?;
        *self.actions.estop_cancel.lock() = CancellationToken::new();
        {
            let mut cat = self.catalog.lock();
            cat.rev = cat.rev.saturating_add(1);
            let ev = WatchEvent::Emergency {
                rev: cat.rev,
                latched: false,
                epoch: estop_epoch,
                reason: "cleared".to_owned(),
            };
            Self::push_history(&mut cat, ev.clone());
            drop(cat);
            let _ = self.watch_tx.send(ev);
        }
        Ok(ControlTransitionReceipt {
            target_key: None,
            domains: Vec::new(),
            control: None,
            emergency_latched: false,
            emergency_epoch: estop_epoch,
            revoked_epoch: estop_epoch,
            revoked_owners: Vec::new(),
            gesture_connection: None,
            released_adapters: Vec::new(),
            cleanup_unconfirmed: Vec::new(),
        })
    }

    fn sync_control_into_catalog(&self, domains: &[PhysicalDomainKey]) {
        let mut events = Vec::new();
        {
            let mut cat = self.catalog.lock();
            let matching_keys: Vec<String> = cat
                .records
                .iter()
                .filter(|(_, r)| r.input_domains.iter().any(|d| domains.contains(d)))
                .map(|(k, _)| k.clone())
                .collect();
            for key in matching_keys {
                cat.rev = cat.rev.saturating_add(1);
                let rev = cat.rev;
                let cloned = if let Some(rec) = cat.records.get_mut(&key) {
                    rec.control = self.actions.arbiter.effective_control_state(&rec.input_domains);
                    rec.revision = rev;
                    Some(rec.clone())
                } else {
                    None
                };
                if let Some(record) = cloned {
                    let ev = WatchEvent::Upsert { rev, record };
                    Self::push_history(&mut cat, ev.clone());
                    events.push(ev);
                }
            }
        }
        for ev in events {
            let _ = self.watch_tx.send(ev);
        }
    }

    /// Enumerate visible local windows across registered adapters.
    pub async fn list_windows(
        &self,
        target_key: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<LocalWindowEntry>, DeviceError> {
        let target = target_key.unwrap_or("local:primary");
        let key = Self::resolve_target_key_locked(&self.catalog.lock(), target)
            .unwrap_or_else(|| canonicalize_target_key(target));
        let adapter = self
            .find_adapter(&key)
            .ok_or_else(|| DeviceError::TargetNotFound { target: key.clone() })?;
        adapter.list_windows(&key, query).await
    }

    /// Perform a window action (`focus` / `restore` / `rescue`) under the shared
    /// physical input-domain write arbiter (F01).
    pub async fn window_action(
        &self,
        target_key: Option<&str>,
        action: &str,
        window_id: &str,
    ) -> Result<bool, DeviceError> {
        let _op = self.enter_operation()?;
        let key = target_key.unwrap_or("local:primary");
        let adapter = self
            .find_adapter(key)
            .ok_or_else(|| DeviceError::TargetNotFound {
                target: key.to_owned(),
            })?;
        let domains = self.resolve_domains_for_target(key);
        let reservations: Vec<DomainReservation> = domains
            .iter()
            .cloned()
            .map(DomainReservation::write)
            .collect();
        let acquired = self.actions
            .acquire_ephemeral_lease_with_reclaim(
                "window_action",
                &reservations,
                None,
                &self.actions.arbiter.domain_epochs(&domains),
            )
            .await
            .map_err(|conflicts| self.map_conflicts_to_error(&conflicts))?;
        let res = adapter.window_action(action, window_id).await;
        self.actions.arbiter.release(acquired.receipt.grant_id);
        res
    }
}

// Keep the directory's operation guard and wire batch limit on every public action path.
#[derive(Clone)]
struct DeviceAction(Arc<DeviceRuntime>);

impl ActionTarget for DeviceAction {
    type Receiver = Arc<dyn DeviceAdapter>;

    fn kernel(&self) -> &ActionKernel {
        &self.0.actions
    }

    fn target_view(&self, env: &ActionEnvelope) -> Result<TargetView, DeviceError> {
        let cat = self.0.catalog.lock();
        let rec = cat.records.get(&env.binding.key).ok_or_else(|| DeviceError::TargetNotFound {
            target: env.binding.key.clone(),
        })?;
        let lost = self.0.screen_hub.is_target_lost(&rec.key);
        Ok(TargetView {
            generation: rec.connection.generation,
            geometry: rec.geometry.clone(),
            unavailable: (rec.connection.phase != ConnectionPhase::Ready || lost).then(|| {
                format!("target '{}' is not ready (phase={:?}, lost={lost})", rec.key, rec.connection.phase)
            }),
            caps: rec.caps.clone(),
            kind: Some(rec.kind),
            writer: TargetView::writer_for(cat.captures.get(&rec.key), env),
        })
    }

    fn domains(&self, key: &str) -> Vec<PhysicalDomainKey> {
        self.0.resolve_domains_for_target(key)
    }

    fn prepare(&self, key: &str, _: &[crate::ActionStep]) -> Result<Self::Receiver, DeviceError> {
        self.0.find_adapter(key).ok_or_else(|| DeviceError::TargetNotFound { target: key.into() })
    }

    fn baseline(&self, binding: &Binding) -> Option<u64> {
        let cat = self.0.catalog.lock();
        let live = cat.records.get(&binding.key)?;
        (live.connection.phase == ConnectionPhase::Ready
            && live.connection.generation == binding.connection_generation
            && live.geometry.as_ref()?.rev == binding.geometry_rev
            && !self.0.screen_hub.is_target_lost(&binding.key))
            .then(|| cat.captures.get(&binding.key).map_or(0, CaptureHistory::source_seq))
    }

    async fn dispatch(
        &self,
        adapter: &Self::Receiver,
        batch: Dispatch<'_>,
    ) -> divekit_core::execution::DispatchOutcome {
        use divekit_core::execution::DispatchOutcome::{Remote, Steps};
        let envelope = batch.envelope;
        if batch.remote_batch {
            let capture_seq = envelope
                .observe_after
                .then(|| self.0.screen_hub.begin_capture(&envelope.binding.key));
            let (mut receipt, observation) = match adapter.execute_batch(batch).await {
                Ok(settled) => settled,
                Err(outcome) => return Steps(outcome),
            };
            let mut after = None;
            if let Some(seq) = capture_seq {
                if let Some(output) = observation {
                    let options = ObserveOptions {
                        include_accessibility: true,
                        ..Default::default()
                    };
                    match self.0.commit_capture(
                        adapter.as_ref(),
                        envelope.binding.clone(),
                        seq,
                        output,
                        options,
                        CapturePurpose::Observe,
                    ) {
                        Ok((frame, _)) => {
                            receipt.evidence_ref = Some(frame.frame_ref.clone());
                            after = Some(frame);
                        }
                        Err(err) => receipt.observe_after_error = Some(err.to_string()),
                    }
                } else if receipt.observe_after_error.is_none() {
                    receipt.observe_after_error =
                        Some("remote action returned no observation".into());
                }
            }
            return Remote(Box::new((receipt, after)));
        }
        Steps(adapter.execute_steps(
            &envelope.binding.key,
            batch.geometry,
            batch.observation_id,
            envelope.frame_ref.as_ref().map(|f| &f.transform),
            Some(batch.fence),
            envelope.coordinate_mode,
            &envelope.steps,
            batch.cancel,
        ).await)
    }

    fn settled(&self, env: &ActionEnvelope, geometry: &crate::TargetGeometry, actor: ActorOrigin, receipt: &ActionReceipt) {
        use crate::{ActionStep as S, ActionTraceStep as T, DeliveryStatus};
        if self.0.trace_tx.receiver_count() == 0
            || !matches!(
                receipt.delivery_status,
                DeliveryStatus::Accepted | DeliveryStatus::ExecutedWithEvidence
            )
            || receipt.completed_steps != env.steps.len()
        {
            return;
        }
        let transform = env.frame_ref.as_ref().map(|frame| &frame.transform);
        let Ok(coords) = crate::model::ActionCoordinates::for_steps(
            env.coordinate_mode,
            geometry,
            transform,
            &env.steps,
        ) else {
            return;
        };
        let point = |x: &f64, y: &f64| coords.point(*x, *y).ok();
        let steps = env
            .steps
            .iter()
            .filter_map(|step| {
                Some(match step {
                    S::Move { x, y } => T::Move {
                        point: point(x, y)?,
                    },
                    S::Click { x, y, .. } => T::Click {
                        point: point(x, y)?,
                    },
                    S::Drag {
                        start_x,
                        start_y,
                        end_x,
                        end_y,
                        ..
                    } => T::Drag {
                        from: point(start_x, start_y)?,
                        to: point(end_x, end_y)?,
                    },
                    S::Scroll {
                        x: Some(x),
                        y: Some(y),
                        ..
                    } => T::Scroll {
                        point: point(x, y)?,
                    },
                    S::LongPress { x, y, .. } => T::LongPress {
                        point: point(x, y)?,
                    },
                    S::MouseDown { x, y, .. } => T::Down {
                        point: x.as_ref().zip(y.as_ref()).and_then(|(x, y)| point(x, y)),
                    },
                    S::MouseUp { x, y, .. } => T::Up {
                        point: x.as_ref().zip(y.as_ref()).and_then(|(x, y)| point(x, y)),
                    },
                    S::Key { .. }
                    | S::KeyDown { .. }
                    | S::KeyUp { .. }
                    | S::Type { .. }
                    | S::HoldKey { .. } => T::Keyboard,
                    _ => T::Other,
                })
            })
            .collect();
        let _ = self.0.trace_tx.send(crate::ActionTraceEvent {
            binding: env.binding.clone(),
            actor,
            at_ms: now_unix_ms(),
            steps,
            cleanup_unconfirmed: receipt.cleanup_unconfirmed.is_some(),
        });
    }

    async fn pending_paste(&self, adapter: &Self::Receiver, key: &str) -> Option<crate::model::PasteReference> {
        adapter.pending_paste(key).await
    }

    async fn capture_after(&self, evidence: EvidenceBaseline<'_>, cancel: CancellationToken) -> Result<ObservedFrame, DeviceError> {
        self.0
            .capture_frame(&evidence.binding.key, ObserveOptions::default(), cancel, CapturePurpose::After(evidence))
            .await
            .map(|(frame, _)| frame)
    }

    async fn release_owner(&self, binding: Binding, owner: String, quarantine: Option<u64>) -> Option<String> {
        self.0.finish_action_cleanup(binding, owner, quarantine).await
    }
}
