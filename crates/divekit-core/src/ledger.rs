use crate::{CancellationToken, DeviceError};
use std::collections::{HashMap, VecDeque};
use tokio::sync::watch;

enum DedupSlot<R: Clone> {
    InFlight {
        fingerprint: u64,
        done_tx: watch::Sender<Option<Result<R, DeviceError>>>,
        waiters: usize,
        op_cancel: CancellationToken,
    },
    /// Lifecycle `Pending` reservation: prevents a different payload from reusing
    /// `(owner, call_id)` while the async connect is still in flight, and is
    /// automatically upgraded to `Completed` once the background connect settles.
    Pending {
        fingerprint: u64,
        receipt: R,
    },
    Completed {
        fingerprint: u64,
        receipt: R,
    },
}

pub struct DedupLedger<R: Clone> {
    capacity: Option<usize>,
    entries: HashMap<(String, String), DedupSlot<R>>,
    completed_order: VecDeque<(String, String)>,
}

pub enum DedupAcquire<R: Clone> {
    Leader {
        done_tx: watch::Sender<Option<Result<R, DeviceError>>>,
        op_cancel: CancellationToken,
    },
    WaitInFlight {
        done_rx: watch::Receiver<Option<Result<R, DeviceError>>>,
    },
    Cached(R),
}

impl<R: Clone> DedupLedger<R> {
    pub fn new(capacity: usize) -> Self {
        Self::with_limit((capacity != 0).then_some(capacity))
    }

    /// None is unlimited, Some(0) coalesces in-flight callers but stores no receipts.
    pub fn with_limit(capacity: Option<usize>) -> Self {
        Self {
            capacity,
            entries: HashMap::new(),
            completed_order: VecDeque::new(),
        }
    }

    pub fn try_reserve(
        &mut self,
        key: (String, String),
        fingerprint: u64,
        call_id: &str,
    ) -> Result<DedupAcquire<R>, DeviceError> {
        if let Some(slot) = self.entries.get_mut(&key) {
            match slot {
                DedupSlot::Completed {
                    fingerprint: fp,
                    receipt,
                } => {
                    if *fp != fingerprint {
                        return Err(DeviceError::CallIdPayloadMismatch {
                            call_id: call_id.to_owned(),
                        });
                    }
                    return Ok(DedupAcquire::Cached(receipt.clone()));
                }
                DedupSlot::InFlight {
                    fingerprint: fp,
                    done_tx,
                    waiters,
                    ..
                } => {
                    if *fp != fingerprint {
                        return Err(DeviceError::CallIdPayloadMismatch {
                            call_id: call_id.to_owned(),
                        });
                    }
                    *waiters = waiters.saturating_add(1);
                    return Ok(DedupAcquire::WaitInFlight {
                        done_rx: done_tx.subscribe(),
                    });
                }
                DedupSlot::Pending {
                    fingerprint: fp,
                    receipt,
                } => {
                    if *fp != fingerprint {
                        return Err(DeviceError::CallIdPayloadMismatch {
                            call_id: call_id.to_owned(),
                        });
                    }
                    return Ok(DedupAcquire::Cached(receipt.clone()));
                }
            }
        }
        let (done_tx, _) = watch::channel(None);
        let op_cancel = CancellationToken::new();
        self.entries.insert(
            key,
            DedupSlot::InFlight {
                fingerprint,
                done_tx: done_tx.clone(),
                waiters: 1,
                op_cancel: op_cancel.clone(),
            },
        );
        Ok(DedupAcquire::Leader { done_tx, op_cancel })
    }

    pub fn release_in_flight_waiter(
        &mut self,
        key: &(String, String),
    ) -> Option<CancellationToken> {
        if let Some(DedupSlot::InFlight {
            waiters, op_cancel, ..
        }) = self.entries.get_mut(key)
        {
            *waiters = waiters.saturating_sub(1);
            if *waiters == 0 {
                return Some(op_cancel.clone());
            }
        }
        None
    }

    pub fn commit_completed(&mut self, key: (String, String), fingerprint: u64, receipt: R) {
        self.entries.insert(
            key.clone(),
            DedupSlot::Completed {
                fingerprint,
                receipt,
            },
        );
        self.completed_order.push_back(key);
        if let Some(limit) = self.capacity {
            while self.completed_order.len() > limit {
                if let Some(oldest) = self.completed_order.pop_front() {
                    if matches!(self.entries.get(&oldest), Some(DedupSlot::Completed { .. })) {
                        self.entries.remove(&oldest);
                    }
                }
            }
        }
    }

    pub fn commit_pending(&mut self, key: (String, String), fingerprint: u64, receipt: R) {
        self.entries.insert(
            key,
            DedupSlot::Pending {
                fingerprint,
                receipt,
            },
        );
    }

    /// Upgrade a `Pending` lifecycle slot to its final `Completed` receipt when
    /// the background connect settles (only if still holding the same fingerprint).
    pub fn upgrade_pending_to_completed(
        &mut self,
        key: (String, String),
        fingerprint: u64,
        receipt: R,
    ) {
        let should_upgrade = matches!(
            self.entries.get(&key),
            Some(DedupSlot::Pending { fingerprint: fp, .. }) if *fp == fingerprint
        );
        if should_upgrade {
            self.commit_completed(key, fingerprint, receipt);
        }
    }

    pub(crate) fn completed_mut(&mut self, key: &(String, String)) -> Option<&mut R> {
        match self.entries.get_mut(key) {
            Some(DedupSlot::Completed { receipt, .. }) => Some(receipt),
            _ => None,
        }
    }

    pub fn abort_in_flight(&mut self, key: &(String, String)) {
        if matches!(self.entries.get(key), Some(DedupSlot::InFlight { .. })) {
            self.entries.remove(key);
        }
    }
}
