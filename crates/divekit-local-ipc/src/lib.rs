//! Same-user local transport, bounded big-endian frames and the E1 client.
use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use divekit_contract::{CoreIpcRequest, CoreIpcResponse, IPC_PROTOCOL_VERSION, InstanceMetadata};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

#[cfg(unix)]
#[path = "unix.rs"]
mod transport;
#[cfg(windows)]
#[path = "windows.rs"]
mod transport;

#[cfg(windows)]
pub use transport::user_sid;
pub use transport::{Listener as LocalListener, connect, peer_pid};
#[cfg(unix)]
pub use transport::{resolve_endpoint, uid};

pub const IPC_CLIENT_TIMEOUT: Duration = Duration::from_secs(15);

pub fn default_ipc_endpoint() -> PathBuf {
    #[cfg(unix)]
    {
        PathBuf::from(format!("/tmp/deskdive-{}/deskdive.sock", transport::uid()))
    }
    #[cfg(windows)]
    {
        let user = transport::user_sid().unwrap_or_default();
        PathBuf::from(format!(r"\\.\pipe\deskdive-ipc-{user}"))
    }
}

pub const MAX_REQUEST: usize = 1024 * 1024;
pub const MAX_RESPONSE: usize = 64 * 1024 * 1024;

pub async fn send_msgpack(
    stream: &mut (impl AsyncWrite + Unpin),
    value: &impl Serialize,
    limit: usize,
) -> io::Result<()> {
    let bytes = rmp_serde::to_vec_named(value).map_err(io::Error::other)?;
    send_raw(stream, &bytes, limit).await
}

pub async fn send_raw(
    stream: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
    limit: usize,
) -> io::Result<()> {
    if bytes.len() > limit || bytes.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "IPC frame too large",
        ));
    }
    stream.write_u32(bytes.len() as u32).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

pub async fn receive_raw(
    stream: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> io::Result<Vec<u8>> {
    let len = stream.read_u32().await? as usize;
    if len > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "IPC frame too large",
        ));
    }
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

pub async fn receive_msgpack<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> io::Result<T> {
    let bytes = receive_raw(stream, limit).await?;
    rmp_serde::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

#[cfg(unix)]
pub type ServerStream = tokio::net::UnixStream;
#[cfg(unix)]
pub type ClientStream = tokio::net::UnixStream;

#[cfg(windows)]
pub type ServerStream = tokio::net::windows::named_pipe::NamedPipeServer;
#[cfg(windows)]
pub type ClientStream = tokio::net::windows::named_pipe::NamedPipeClient;

/// Derive a sibling sub-endpoint address from a main daemon IPC endpoint
/// (e.g., `\\.\pipe\deskdive-ipc-S-1-...` -> `\\.\pipe\deskdive-ipc-S-1-...-devices`).
#[must_use]
pub fn derive_sub_endpoint(main_endpoint: &Path, suffix: &str) -> PathBuf {
    let clean_suffix = suffix.trim().trim_start_matches(['-', '.', '_', '/']);
    #[cfg(windows)]
    {
        let base = main_endpoint.to_string_lossy();
        PathBuf::from(format!("{base}-{clean_suffix}"))
    }
    #[cfg(unix)]
    {
        let parent = main_endpoint.parent().unwrap_or_else(|| Path::new("/tmp"));
        let stem = main_endpoint
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("deskdive");
        let ext = main_endpoint
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or("sock");
        transport::resolve_endpoint(parent.join(format!("{stem}-{clean_suffix}.{ext}")))
    }
}

/// Default device sub-endpoint path matching [`default_ipc_endpoint`].
#[must_use]
pub fn default_device_ipc_endpoint() -> PathBuf {
    derive_sub_endpoint(&default_ipc_endpoint(), "devices")
}

/// Optional wire-surface discriminator sent by [`CoreLocalIpcClient`] so a
/// unified Form B server routes shared variant names (`status`, `stop`,
/// `reset_session`) to the `CoreIpcResponse` surface while raw v2 clients
/// omitting `surface` continue to work on both Form A and Form B.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoreWireSurface {
    Core,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CoreClientWireRequest {
    pub protocol_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface: Option<CoreWireSurface>,
    pub request: CoreIpcRequest,
}

pub trait Accept {
    type Stream;
    fn accept(&mut self) -> impl Future<Output = io::Result<Self::Stream>> + Send;
}

impl Accept for transport::Listener {
    type Stream = ServerStream;

    fn accept(&mut self) -> impl Future<Output = io::Result<Self::Stream>> + Send {
        transport::Listener::accept(self)
    }
}

const ACCEPT_RETRY_MIN: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_MAX: Duration = Duration::from_secs(1);

/// Serve every connection until `cancel`. A failed accept says something about
/// one connection or about momentary resource pressure, never that the service
/// is finished, so it is retried with a growing pause.
pub async fn serve_until_cancelled<L, F>(
    listener: &mut L,
    cancel: &CancellationToken,
    serve: impl Fn(L::Stream) -> F,
) where
    L: Accept,
    F: Future<Output = io::Result<()>> + Send + 'static,
{
    let mut clients = JoinSet::new();
    let mut failures = 0u32;
    let mut resume_at = tokio::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                clients.abort_all();
                while clients.join_next().await.is_some() {}
                return;
            }
            Some(_) = clients.join_next() => {},
            stream = async {
                if failures > 0 {
                    tokio::time::sleep_until(resume_at).await;
                }
                listener.accept().await
            } => match stream {
                Ok(stream) => {
                    failures = 0;
                    clients.spawn(serve(stream));
                }
                Err(error) => {
                    failures = failures.saturating_add(1);
                    if failures.is_power_of_two() {
                        tracing::warn!(
                            kind = ?error.kind(),
                            os_error = error.raw_os_error(),
                            failures,
                            "IPC accept failed; retrying"
                        );
                    }
                    let pause = ACCEPT_RETRY_MIN
                        .saturating_mul(1 << (failures - 1).min(10))
                        .min(ACCEPT_RETRY_MAX);
                    resume_at = tokio::time::Instant::now() + pause;
                }
            }
        }
    }
}

/// Awaits a core IPC response while watching the one-request stream for peer
/// disconnect. Dropping the request future when the client drops its
/// connection cancels in-flight browser commands via `CommandGuard::drop`.
pub async fn request_or_disconnect<F, S>(request: F, stream: &mut S) -> Option<CoreIpcResponse>
where
    F: std::future::Future<Output = CoreIpcResponse>,
    S: AsyncRead + Unpin,
{
    let mut probe = [0u8; 16];
    let mut request = std::pin::pin!(request);
    loop {
        tokio::select! {
            biased;
            response = &mut request => return Some(response),
            read = stream.read(&mut probe) => match read {
                Ok(0) | Err(_) => return None,
                Ok(_) => continue,
            },
        }
    }
}

pub fn is_browser_request(request: &CoreIpcRequest) -> bool {
    matches!(request, CoreIpcRequest::Browser(_))
}

/// Client for a model-free E1 service.
#[derive(Clone, Debug)]
pub struct CoreLocalIpcClient {
    endpoint: PathBuf,
    timeout: Duration,
    explicit_timeout: bool,
}

impl CoreLocalIpcClient {
    pub fn new(endpoint: impl Into<PathBuf>) -> Self {
        Self {
            endpoint: endpoint.into(),
            timeout: IPC_CLIENT_TIMEOUT,
            explicit_timeout: false,
        }
    }

    pub fn connect_default() -> Self {
        Self::new(default_ipc_endpoint())
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self.explicit_timeout = true;
        self
    }

    pub fn endpoint(&self) -> &std::path::Path {
        &self.endpoint
    }

    /// Effective timeout for a single request: fast control RPCs keep the default
    /// 15 s bound, whereas `Submit` actions (which may execute valid slow custom
    /// pointer moves or multi-step waits) use a generous execution budget unless
    /// the caller explicitly pinned a custom timeout (H04).
    pub fn effective_timeout_for(&self, request: &CoreIpcRequest) -> Duration {
        if self.explicit_timeout {
            return self.timeout;
        }
        match request {
            CoreIpcRequest::Submit { .. } => self.timeout.max(Duration::from_secs(300)),
            _ => self.timeout,
        }
    }

    pub async fn request(&self, request: CoreIpcRequest) -> io::Result<CoreIpcResponse> {
        self.request_with_version(IPC_PROTOCOL_VERSION, request)
            .await
    }

    pub async fn request_with_version(
        &self,
        protocol_version: u32,
        request: CoreIpcRequest,
    ) -> io::Result<CoreIpcResponse> {
        let timeout = self.effective_timeout_for(&request);
        let wire = CoreClientWireRequest {
            protocol_version,
            surface: Some(CoreWireSurface::Core),
            request,
        };
        tokio::time::timeout(timeout, async {
            let mut stream = transport::connect(&self.endpoint).await?;
            send_msgpack(&mut stream, &wire, MAX_REQUEST).await?;
            receive_msgpack(&mut stream, MAX_RESPONSE).await
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC request timed out"))?
    }

    /// Sends one raw length-prefixed frame to verify rejection of legacy or
    /// malformed protocol payloads.
    pub async fn send_raw_bytes(&self, payload: &[u8]) -> io::Result<CoreIpcResponse> {
        tokio::time::timeout(self.timeout, async {
            let mut stream = transport::connect(&self.endpoint).await?;
            send_raw(&mut stream, payload, u32::MAX as usize).await?;
            receive_msgpack(&mut stream, MAX_RESPONSE).await
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC request timed out"))?
    }
}

#[cfg(test)]
mod accept_tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::Arc,
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct Scripted(VecDeque<io::Result<u32>>);

    impl Accept for Scripted {
        type Stream = u32;
        async fn accept(&mut self) -> io::Result<u32> {
            match self.0.pop_front() {
                Some(next) => next,
                None => std::future::pending().await,
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn accept_errors_do_not_end_the_service() {
        let mut script: VecDeque<_> = (0..40)
            .map(|_| Err(io::ErrorKind::ConnectionAborted.into()))
            .collect();
        script.push_front(Ok(1));
        script.push_back(Ok(2));
        let served = Arc::new(AtomicUsize::new(0));
        let cancel = CancellationToken::new();
        let task = tokio::spawn({
            let (served, cancel) = (served.clone(), cancel.clone());
            async move {
                serve_until_cancelled(&mut Scripted(script), &cancel, |id| {
                    let served = served.clone();
                    async move {
                        served.fetch_add(id as usize, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .await;
            }
        });
        let started = tokio::time::Instant::now();
        while served.load(Ordering::SeqCst) < 3 {
            assert!(!task.is_finished(), "one accept error ended the service");
            assert!(started.elapsed() < Duration::from_secs(120));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Paused between attempts instead of spinning on a persistent error.
        assert!(started.elapsed() > Duration::from_secs(20));
        cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_ends_the_service_even_while_backing_off() {
        let script = (0..1000)
            .map(|_| Err(io::ErrorKind::OutOfMemory.into()))
            .collect();
        let cancel = CancellationToken::new();
        let task = tokio::spawn({
            let cancel = cancel.clone();
            async move {
                serve_until_cancelled(&mut Scripted(script), &cancel, |_| async { Ok(()) }).await;
            }
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        cancel.cancel();
        tokio::time::timeout(Duration::from_millis(100), task)
            .await
            .expect("cancellation must not wait for the retry pause")
            .unwrap();
    }
}

#[cfg(test)]
mod client_tests {
    use super::*;
    use divekit_contract::{ClientIdentity, CoreAction, Envelope, GrantOwner, InputDomain};
    use uuid::Uuid;

    #[test]
    fn r2_h04_submit_ipc_timeout_exceeds_15s_for_slow_moves() {
        let client = CoreLocalIpcClient::new(PathBuf::from("dummy.sock"));
        assert_eq!(
            client.effective_timeout_for(&CoreIpcRequest::Status),
            IPC_CLIENT_TIMEOUT
        );
        let submit_req = CoreIpcRequest::Submit {
            lease: divekit_contract::LeaseToken {
                lease_id: divekit_contract::GrantId(1),
                holder: ClientIdentity::new("test", GrantOwner::Cli, None),
                domain: InputDomain::local_desktop(),
                service_instance_id: Uuid::new_v4(),
                epoch: divekit_contract::ExecutionEpoch::default(),
                ttl_ms: Some(30_000),
            },
            envelope: Envelope {
                session_id: "s".into(),
                generation_id: 1,
                seq: 1,
                command_id: "slow".into(),
                observation_id: None,
                scene_revision: 0,
            },
            action: CoreAction::Move {
                target: divekit_contract::Target::Point(divekit_contract::NormPoint { x: 0.5, y: 0.5 }),
            },
        };
        assert!(
            client.effective_timeout_for(&submit_req) >= Duration::from_secs(60),
            "Submit IPC timeout must allow legitimate slow custom moves > 15s"
        );
    }

    #[tokio::test]
    async fn split_frame_limits_preserve_boundaries_and_fail_on_truncation() {
        let mut sent = Vec::new();
        assert_eq!(
            send_raw(&mut sent, b"abc", 2).await.unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert!(sent.is_empty());
        send_raw(&mut sent, b"abc", 3).await.unwrap();
        assert_eq!(sent, b"\0\0\0\x03abc");
        assert_eq!(receive_raw(&mut &sent[..], 3).await.unwrap(), b"abc");
        let mut input = &sent[..];
        assert_eq!(
            receive_raw(&mut input, 2).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(input, b"abc");
        assert_eq!(
            receive_raw(&mut &sent[..6], 3).await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn core_wire_request_tolerates_unknown_fields() {
        let wire: CoreClientWireRequest = serde_json::from_str(
            r#"{"protocol_version": 2, "future_field": "tolerated", "request": "status"}"#,
        )
        .expect("core wire request tolerates unknown fields");
        assert_eq!(wire.protocol_version, 2);
        assert!(wire.surface.is_none());
        assert_eq!(wire.request, CoreIpcRequest::Status);
    }
}
