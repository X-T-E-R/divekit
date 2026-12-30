//! Single-target observation and action semantics. No discovery, IPC or device drivers.
pub mod arbiter;
pub mod capture;
mod delivery;
pub mod execution;
pub mod ledger;
pub mod model;
#[cfg(feature = "pixels")]
pub mod pixels;
mod session;

pub use arbiter::{AcquiredLease, UnifiedDomainArbiter};
pub use divekit_contract::{AxStatus, AxSummary, DomainArbiter};
pub use delivery::{AdapterObserveOutput, AdapterStepOutcome, WriteFence};
pub use model::ActionReceipt as ActReceipt;
pub use model::*;
pub use session::{ActResult, Action, Active, Host, Passive, Session, SessionCapacity, Shot};
pub use tokio_util::sync::CancellationToken;
