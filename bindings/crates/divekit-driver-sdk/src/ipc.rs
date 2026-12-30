// Client-only IPC wrapper for the RustCUA driver SDK.
// Delegates platform endpoint connection, peer-owner checks, and big-endian
// MessagePack framing to `divekit-local-ipc` while preserving the SDK's error stage
// distinctions and historical default endpoint priority.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use divekit_contract::{CoreIpcRequest, CoreIpcResponse, IpcWireEnvelope};
pub use divekit_local_ipc::IPC_CLIENT_TIMEOUT;

use crate::DriverError;

/// Local endpoint used by the RustCUA E1 service, preserving the SDK's
/// historical default endpoint priority while delegating platform details to
/// `divekit-local-ipc`.
pub fn default_ipc_endpoint() -> PathBuf {
    #[cfg(unix)]
    {
        if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
            let preferred = home.join(".config").join("deskdive").join("run").join("deskdive.sock");
            if divekit_local_ipc::resolve_endpoint(preferred.clone()) == preferred {
                return preferred;
            }
        }
        divekit_local_ipc::default_ipc_endpoint()
    }
    #[cfg(windows)]
    {
        divekit_local_ipc::default_ipc_endpoint()
    }
}

/// Loopback IPC client for `IpcWireEnvelope<CoreIpcRequest>` /
/// `CoreIpcResponse`. One connection carries one request and one response.
#[derive(Clone, Debug)]
pub struct CoreIpcClient {
    endpoint: PathBuf,
    timeout: Duration,
}

impl CoreIpcClient {
    pub fn new(endpoint: impl Into<PathBuf>) -> Self {
        Self {
            endpoint: endpoint.into(),
            timeout: IPC_CLIENT_TIMEOUT,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn connect_default() -> Self {
        Self::new(default_ipc_endpoint())
    }

    pub fn endpoint(&self) -> &Path {
        &self.endpoint
    }

    pub fn endpoint_display(&self) -> String {
        self.endpoint.display().to_string()
    }

    /// Send one core request to the E1 service and wait for one response.
    pub async fn request(&self, request: CoreIpcRequest) -> Result<CoreIpcResponse, DriverError> {
        let endpoint = self.endpoint_display();
        let exchange = self.exchange(request);
        match tokio::time::timeout(self.timeout, exchange).await {
            Ok(result) => result,
            Err(_) => Err(DriverError::RuntimeUnavailable {
                endpoint,
                reason: format!("IPC request timed out after {} ms", self.timeout.as_millis()),
            }),
        }
    }

    async fn exchange(&self, request: CoreIpcRequest) -> Result<CoreIpcResponse, DriverError> {
        let endpoint = self.endpoint_display();
        let unavailable = |reason: String| DriverError::RuntimeUnavailable {
            endpoint: endpoint.clone(),
            reason,
        };
        let mut stream = divekit_local_ipc::connect(&self.endpoint)
            .await
            .map_err(|error| unavailable(error.to_string()))?;
        let wire = IpcWireEnvelope::new(request);
        divekit_local_ipc::send_msgpack(&mut stream, &wire, divekit_local_ipc::MAX_REQUEST)
            .await
            .map_err(|error| {
                if error.kind() == io::ErrorKind::InvalidInput {
                    DriverError::Protocol {
                        reason: error.to_string(),
                    }
                } else {
                    unavailable(error.to_string())
                }
            })?;
        let bytes = divekit_local_ipc::receive_raw(&mut stream, divekit_local_ipc::MAX_RESPONSE)
            .await
            .map_err(|error| {
                if error.kind() == io::ErrorKind::InvalidData {
                    DriverError::Protocol {
                        reason: error.to_string(),
                    }
                } else {
                    unavailable(error.to_string())
                }
            })?;
        rmp_serde::from_slice::<CoreIpcResponse>(&bytes).map_err(|error| DriverError::Protocol {
            reason: format!("decode CoreIpcResponse: {error}"),
        })
    }
}

/// Compatibility alias used by hosts that treat the SDK client as the local
/// transport client.
pub type LocalIpcClient = CoreIpcClient;
