//! Persistent NDJSON `v42 desktop control` session.
//!
//! Mirrors the official protocol (`desktop-session.mjs:13-30,138-280`,
//! `desktop_cmd.rs:1310-1571`):
//! - startup handshake waits for the first `{"event":"status",...}` line;
//! - requests correlate by monotonic JSON `id`;
//! - only allowlisted control ops/fields are serialized;
//! - `scroll` emits integer `i32` `dx`/`dy` and requires paired `x`/`y`;
//! - `409` / `human_controlling` external locks surface as
//!   [`RemoteDriverError::HumanTakeoverActive`] with `external: true` and are
//!   never silently cleared;
//! - once a side-effect op has been written to stdin, EOF / peer `bye` / local
//!   disconnect / timeout before its explicit JSON reply returns
//!   [`RemoteDriverError::UnknownDelivery`] with `replay_suppressed: true`;
//! - all secrets passed via `unlock` are zeroized on drop and every stderr
//!   capture, closed reason, and error is redacted immediately;
//! - [`V42ControlSession::disconnect`] closes ONLY the local child/stdin
//!   (`{"op":"close"}`) and never invokes any remote seat-closing command.

use std::collections::HashMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use super::cua;
use divekit_contract::InputDomain;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;

use crate::error::{RemoteDriverError, redact_diagnostic_text};
use crate::types::{InputDomainRequirement, RemoteTargetKey, SecretString};
use crate::v42::cli::{
    V42CliInfo, V42GlobalOptions, apply_no_window, build_program_and_args,
};

/// Default timeout waiting for the startup `{"event":"status"}` handshake line.
///
/// Official `v42-cli` waits up to 30 s for open/unlock and 2 s for status; 45 s
/// leaves headroom and is fully configurable per session (pass `0` for default).
pub const DEFAULT_CONTROL_OPEN_TIMEOUT_MS: u64 = 45_000;
/// Default timeout waiting for an individual control op response.
pub const DEFAULT_CONTROL_COMMAND_TIMEOUT_MS: u64 = 45_000;

/// Graceful wait for a locally-closed child before killing it.
const CLOSE_GRACE_WAIT: Duration = Duration::from_millis(800);

/// Exact allowlisted desktop control ops (`desktop-session.mjs:15-30`).
pub const ALLOWED_CONTROL_OPS: &[&str] = &[
    "screenshot",
    "move",
    "click",
    "drag",
    "scroll",
    "key",
    "type",
    "clipboard_set",
    "clipboard_watch",
    "select_display",
    "select_window",
    "unlock",
    "status",
    "close",
];

/// True for ops that mutate remote input/display/clipboard state once written.
///
/// After these bytes hit stdin without an explicit JSON reply, any EOF / `bye`
/// / disconnect / timeout MUST be reported as [`RemoteDriverError::UnknownDelivery`].
fn is_side_effect_op(op: &str) -> bool {
    matches!(
        op,
        "act"
            | "handoff"
            | "move"
            | "click"
            | "drag"
            | "scroll"
            | "key"
            | "type"
            | "clipboard_set"
            | "select_display"
            | "select_window"
            | "unlock"
    )
}

/// Returns the exact allowlisted parameter keys for `op`, or `None` if the op is unsupported.
#[must_use]
pub fn allowed_control_fields(op: &str) -> Option<&'static [&'static str]> {
    match op {
        "screenshot" => Some(&["path"]),
        "move" => Some(&["x", "y"]),
        "click" => Some(&["x", "y", "button", "count"]),
        "drag" => Some(&["x1", "y1", "x2", "y2", "button", "steps"]),
        "scroll" => Some(&["x", "y", "dx", "dy"]),
        "key" => Some(&["keys"]),
        "type" => Some(&["text"]),
        "clipboard_set" => Some(&["text"]),
        "clipboard_watch" => Some(&[]),
        "select_display" => Some(&["display"]),
        "select_window" => Some(&["window"]),
        "unlock" => Some(&["password"]),
        "status" | "close" => Some(&[]),
        _ => None,
    }
}

/// True when `op` is on the exact desktop control allowlist.
#[must_use]
pub fn is_allowed_control_op(op: &str) -> bool {
    allowed_control_fields(op).is_some()
}

fn validate_scroll_int(params: &Map<String, Value>, field: &str) -> Result<(), RemoteDriverError> {
    let Some(value) = params.get(field) else {
        return Ok(());
    };
    let Some(number) = value.as_number() else {
        return Err(RemoteDriverError::InvalidArguments(format!(
            "scroll {field} must be an integer i32"
        )));
    };
    if number.is_f64() {
        return Err(RemoteDriverError::InvalidArguments(format!(
            "scroll {field} must be an integer i32, got floating point {value}"
        )));
    }
    let fits = number
        .as_i64()
        .is_some_and(|v| i32::try_from(v).is_ok())
        || number
            .as_u64()
            .is_some_and(|v| i32::try_from(v).is_ok());
    if !fits {
        return Err(RemoteDriverError::InvalidArguments(format!(
            "scroll {field} must fit in i32, got {value}"
        )));
    }
    Ok(())
}

/// Projects raw parameters onto the allowlisted fields for `op`.
///
/// Unknown ops are rejected with [`RemoteDriverError::Unsupported`]. Unknown
/// parameter keys are dropped and never serialized. For `scroll`, `x`/`y` must
/// both be present or both omitted (a lone coordinate returns
/// [`RemoteDriverError::InvalidArguments`]), and `dx`/`dy` must be integers
/// fitting `i32` matching the official CLI's `serde_json::from_value::<i32>`.
pub fn sanitize_control_op(
    op: &str,
    raw_params: &Value,
) -> Result<Map<String, Value>, RemoteDriverError> {
    let allowed = allowed_control_fields(op).ok_or_else(|| {
        RemoteDriverError::Unsupported(format!("Unsupported desktop control op: {op}"))
    })?;
    let mut clean = Map::new();
    clean.insert("op".to_owned(), Value::String(op.to_owned()));
    match raw_params {
        Value::Null => {}
        Value::Object(params) => {
            // The current desktop control handshake offers no modified-click capability.
            // Silently projecting the key away would turn Ctrl+click into a plain click.
            if op == "click"
                && let Some(modifiers) = params.get("modifiers")
                && !modifiers.is_null()
                && !modifiers.as_array().is_some_and(Vec::is_empty)
            {
                return Err(RemoteDriverError::Unsupported(
                    "V42 click modifiers not negotiated".into(),
                ));
            }
            for key in allowed {
                if let Some(value) = params.get(*key)
                    && !value.is_null()
                {
                    clean.insert((*key).to_owned(), value.clone());
                }
            }
        }
        _ => {
            return Err(RemoteDriverError::InvalidArguments(
                "desktop control params must be a JSON object".to_owned(),
            ));
        }
    }
    if op == "scroll" {
        let has_x = clean.contains_key("x");
        let has_y = clean.contains_key("y");
        if has_x != has_y {
            return Err(RemoteDriverError::InvalidArguments(
                "scroll takes both x and y, or neither".to_owned(),
            ));
        }
        validate_scroll_int(&clean, "dx")?;
        validate_scroll_int(&clean, "dy")?;
    }
    Ok(clean)
}

/// Configuration for opening a `v42 desktop control` session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct V42ControlConfig {
    /// Single unified V42 context (namespace + CLI global options).
    pub context: V42GlobalOptions,
    pub computer_id: String,
    pub quality: String,
    pub display_id: Option<u32>,
    /// `0` omits `--max-width` (CLI quality default).
    pub max_width: u32,
    /// `0` omits `--max-height` (CLI quality default).
    pub max_height: u32,
    /// None inherits the default; Some(0) waits for the handshake or disconnect.
    pub open_timeout_ms: Option<u64>,
    /// None inherits the default; Some(0) waits for a receipt or disconnect.
    pub command_timeout_ms: Option<u64>,
}

impl V42ControlConfig {
    #[must_use]
    pub fn new(computer_id: impl Into<String>) -> Self {
        Self {
            context: V42GlobalOptions::default(),
            computer_id: computer_id.into(),
            quality: "high".to_owned(),
            display_id: None,
            max_width: 0,
            max_height: 0,
            open_timeout_ms: None,
            command_timeout_ms: None,
        }
    }

    #[must_use]
    pub fn target_key(&self) -> RemoteTargetKey {
        self.context.canonical_target_key(&self.computer_id)
    }

    #[must_use]
    pub fn target_id(&self) -> String {
        self.target_key().canonical_id()
    }

    #[must_use]
    pub fn input_domain(&self) -> InputDomain {
        self.context.input_domain(&self.computer_id)
    }

    #[must_use]
    pub fn input_domain_requirement(&self) -> InputDomainRequirement {
        self.context.input_domain_requirement(&self.computer_id)
    }

    #[must_use]
    pub fn effective_open_timeout_ms(&self) -> u64 {
        self.open_timeout_ms
            .unwrap_or(DEFAULT_CONTROL_OPEN_TIMEOUT_MS)
    }

    #[must_use]
    pub fn effective_command_timeout_ms(&self) -> u64 {
        self.command_timeout_ms
            .unwrap_or(DEFAULT_CONTROL_COMMAND_TIMEOUT_MS)
    }
}

/// Builds the full argv for `v42 [context global args...] desktop control
/// --quality <q> [--display <d>] [--max-width <w>] [--max-height <h>] <computer_id>`.
///
/// Global args, canonical target key, and input domain all come from
/// `config.context` — the single context source.
#[must_use]
pub fn build_control_args(config: &V42ControlConfig) -> Vec<String> {
    let mut argv = config.context.to_cli_args();
    argv.push("desktop".to_owned());
    argv.push("control".to_owned());
    argv.push("--quality".to_owned());
    let quality = config.quality.trim();
    argv.push(if quality.is_empty() {
        "high".to_owned()
    } else {
        quality.to_owned()
    });
    if let Some(display_id) = config.display_id {
        argv.push("--display".to_owned());
        argv.push(display_id.to_string());
    }
    if config.max_width > 0 {
        argv.push("--max-width".to_owned());
        argv.push(config.max_width.to_string());
    }
    if config.max_height > 0 {
        argv.push("--max-height".to_owned());
        argv.push(config.max_height.to_string());
    }
    argv.push(config.computer_id.trim().to_owned());
    argv
}

#[derive(Clone, Debug)]
struct WireError {
    code: String,
    message: String,
    status: Option<u16>,
    details: Option<Value>,
    retryable: bool,
}

impl WireError {
    fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            message: message.into(),
            status: None,
            details: None,
            retryable: false,
        }
    }

    fn from_cua_error(value: &Value) -> Result<Self, serde_json::Error> {
        let error = cua::CuaError::deserialize(value)?;
        Ok(Self {
            code: error.code,
            message: error.message,
            status: wire_status(value),
            details: error.detail,
            retryable: error.retryable,
        })
    }

    fn from_error_value(error: Option<&Value>, fallback_message: &str) -> Self {
        let value = error.cloned().unwrap_or(Value::Null);
        if let Some(obj) = value.as_object() {
            let code = obj
                .get("code")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .unwrap_or("desktop_op_failed")
                .to_owned();
            let message = obj
                .get("message")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .unwrap_or(fallback_message)
                .to_owned();
            let details = obj.get("details").filter(|value| !value.is_null()).cloned();
            return Self {
                code,
                message,
                status: wire_status(&value),
                details,
                retryable: false,
            };
        }
        if let Some(text) = value.as_str()
            && !text.trim().is_empty()
        {
            return Self::new("desktop_op_failed", text.to_owned());
        }
        Self::new("desktop_op_failed", fallback_message)
    }

    /// Detects external human-control locks signalled via explicit structured error codes or
    /// `details` (`controlledBy="human"` + active / explicit reason), WITHOUT misclassifying
    /// generic HTTP `409` conflicts (even if the free-form message happens to contain `"human"`)
    /// as human takeover.
    fn is_external_human_lock(&self) -> bool {
        let code = self.code.trim().to_ascii_lowercase();
        if code.contains("human_controlling")
            || code.contains("human-controlling")
            || code.contains("human_takeover")
        {
            return true;
        }
        if let Some(details) = self.details.as_ref().and_then(Value::as_object) {
            let human_holder = details
                .get("controlledBy")
                .or_else(|| details.get("controlled_by"))
                .and_then(Value::as_str)
                .is_some_and(|holder| holder.eq_ignore_ascii_case("human"));
            let active = details
                .get("takeoverActive")
                .or_else(|| details.get("takeover_active"))
                .or_else(|| details.get("active"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if human_holder && active {
                return true;
            }
            if details
                .get("reason")
                .or_else(|| details.get("code"))
                .and_then(Value::as_str)
                .is_some_and(|s| {
                    let lc = s.to_ascii_lowercase();
                    lc.contains("human_controlling")
                        || lc.contains("human-controlling")
                        || lc.contains("human_takeover")
                })
            {
                return true;
            }
        }
        let msg_lc = self.message.to_ascii_lowercase();
        msg_lc.contains("human_controlling")
            || msg_lc.contains("human-controlling")
            || msg_lc.contains("human_takeover")
    }

    fn effective_status(&self) -> Option<u16> {
        self.status
            .or_else(|| self.details.as_ref().and_then(wire_status))
    }
}

fn wire_status(value: &Value) -> Option<u16> {
    ["status", "httpStatus", "http_status"]
        .into_iter()
        .find_map(|key| u16::try_from(value.get(key)?.as_u64()?).ok())
}

fn map_wire_error<F>(target_id: &str, op: &str, error: &WireError, redact: &F) -> RemoteDriverError
where
    F: Fn(&str) -> String,
{
    let message = redact(&error.message);
    if error.is_external_human_lock() {
        return RemoteDriverError::HumanTakeoverActive {
            target_id: target_id.to_owned(),
            external: true,
            reason: message,
        };
    }
    if error.effective_status() == Some(409) {
        return RemoteDriverError::NotDispatched {
            reason: format!(
                "v42_conflict (status=409, code={}): {message}",
                redact(&error.code)
            ),
        };
    }
    match error.code.as_str() {
        "cli_upgrade_required" => RemoteDriverError::CliUpgradeRequired {
            message,
            bin_path: None,
        },
        "invalid_argument" => RemoteDriverError::InvalidArguments(message),
        "not_logged_in" | "unauthorized" | "auth_required" | "login_required" => {
            RemoteDriverError::AuthRequired {
                target_id: target_id.to_owned(),
                message,
            }
        }
        "permission_denied" | "forbidden" | "capability_denied" => {
            RemoteDriverError::AuthFailed {
                target_id: target_id.to_owned(),
                message,
            }
        }
        "desktop_session_ended" | "desktop_session_closed" => RemoteDriverError::TargetStopped {
            target_id: target_id.to_owned(),
            reason: message,
        },
        _ => RemoteDriverError::ExecutionFailed(format!(
            "v42 desktop control `{op}` failed ({}{}): {message}",
            redact(&error.code),
            if error.retryable {
                ", retryable=true"
            } else {
                ""
            }
        )),
    }
}

/// Codes that are an explicit, deterministic rejection (the input itself was
/// refused before/without ambiguity), NOT an uncertain session termination.
fn is_explicit_control_rejection_code(code_lower: &str) -> bool {
    matches!(
        code_lower,
        "invalid_argument"
            | "invalid_arguments"
            | "usage"
            | "usage_error"
            | "permission_denied"
            | "forbidden"
            | "unauthorized"
            | "not_logged_in"
            | "auth_required"
            | "login_required"
            | "capability_denied"
            | "unsupported"
            | "cli_upgrade_required"
            | "desktop_unsupported"
            | "desktop_feature_unsupported"
            | "desktop_view_only"
            | "desktop_disabled"
            | "desktop_permission_screen"
            | "route_denied"
            | "policy_blocked"
            | "display_not_found"
            | "window_not_found"
            | "bad_request"
            | "not_found"
            | "unsupported_version"
            | "unlock_wrong_password"
            | "unlock_not_on_console"
            | "unlock_untypable"
            | "unlock_failed"
            | "human_controlling"
            | "human-controlling"
            | "human_takeover"
    )
}

/// True when a wire error reply for an already-written side-effect op signals
/// an uncertain remote session termination (remote EOF / transport closed /
/// timeout) rather than an explicit refusal.
///
/// Official `v42-cli` (`desktop_cmd.rs:1369-1379`) writes the failed line for
/// the in-flight op FIRST (e.g. `desktop_session_ended` after the remote desktop
/// ended mid-wait) and only then notices the session ended, so such a reply is
/// NOT proof that the input was never delivered.
fn is_post_write_uncertain_session_error(wire: &WireError) -> bool {
    if wire.is_external_human_lock() || wire.effective_status() == Some(409) {
        return false;
    }
    let code = wire.code.trim().to_ascii_lowercase();
    if is_explicit_control_rejection_code(&code) {
        return false;
    }
    if matches!(
        code.as_str(),
        "desktop_session_ended"
            | "desktop_session_closed"
            | "session_ended"
            | "session_closed"
            | "connection_closed"
            | "transport_closed"
            | "channel_closed"
            | "stream_closed"
            | "socket_closed"
            | "disconnected"
            | "disconnect"
            | "eof"
            | "unexpected_eof"
            | "broken_pipe"
            | "timeout"
            | "desktop_timeout"
            | "connect_timeout"
            | "transport_error"
            | "connection_reset"
            | "network_error"
            | "unreachable"
    ) {
        return true;
    }
    if code.contains("session_ended")
        || code.contains("session_closed")
        || code.contains("connection_closed")
        || code.contains("transport_closed")
        || code.contains("broken_pipe")
        || code.contains("disconnected")
        || code.contains("timeout")
        || code.contains("eof")
    {
        return true;
    }
    if wire
        .effective_status()
        .is_some_and(|status| (500..600).contains(&status))
    {
        return true;
    }
    let message = wire.message.to_ascii_lowercase();
    message.contains("session ended")
        || message.contains("session closed")
        || message.contains("connection closed")
        || message.contains("connection reset")
        || message.contains("broken pipe")
        || message.contains("disconnected")
        || message.contains("timed out")
        || message.contains("timeout")
        || message.contains("unexpected eof")
}

/// Zeroizing registry of secrets sent through this session.
#[derive(Default)]
struct SecretRegistry {
    secrets: Vec<SecretString>,
}

impl SecretRegistry {
    fn register(&mut self, secret: &str) {
        if !secret.is_empty() && !self.secrets.iter().any(|existing| existing.expose() == secret) {
            self.secrets.push(SecretString::new(secret));
        }
    }

    fn redact(&self, text: &str) -> String {
        redact_diagnostic_text(text, self.secrets.iter().map(SecretString::expose))
    }
}

enum PendingReply {
    WireOk(Value),
    WireErr(WireError),
    Malformed,
    /// Session ended (EOF / `bye` / local disconnect) before an explicit reply
    /// arrived for this request id.
    Terminated { code: String, message: String },
}

/// Native input surface shared by desktop status, selection and screenshot replies.
/// The selected window's native dimensions are distinct from its capture rect in points.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct V42NativeTarget {
    pub display_id: u32,
    pub window_id: Option<u32>,
    pub width: u32,
    pub height: u32,
}

impl V42NativeTarget {
    pub fn from_payload(data: &Value) -> Option<Self> {
        #[derive(Deserialize)]
        struct Surface {
            id: u32,
            display_id: Option<u32>,
            width: u32,
            height: u32,
        }
        let window = data.get("window").filter(|v| !v.is_null());
        let surface = Surface::deserialize(window.or_else(|| data.get("display"))?).ok()?;
        let (display_id, window_id) = if window.is_some() {
            (surface.display_id?, Some(surface.id))
        } else {
            (surface.id, None)
        };
        (surface.width > 0 && surface.height > 0).then_some(Self {
            display_id,
            window_id,
            width: surface.width,
            height: surface.height,
        })
    }
}

struct PendingCommand {
    tx: oneshot::Sender<PendingReply>,
    reports_target: bool,
    cua: bool,
}

struct ControlShared {
    pending: HashMap<u64, PendingCommand>,
    handshake: Option<oneshot::Sender<Result<Value, WireError>>>,
    last_status: Option<Value>,
    last_clipboard: Option<String>,
    closed_reason: Option<String>,
    closed_code: Option<String>,
}

/// Persistent NDJSON `v42 desktop control` session.
///
/// Constructed either from a real child process via [`V42ControlSession::connect`]
/// or from any in-memory duplex stream via [`V42ControlSession::from_stdio`].
pub struct V42ControlSession {
    computer_id: String,
    target_id: String,
    shared: Arc<Mutex<ControlShared>>,
    writer: Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    reader_task: Mutex<Option<JoinHandle<()>>>,
    child: Mutex<Option<tokio::process::Child>>,
    stderr_tail: Arc<Mutex<String>>,
    secrets: Arc<StdMutex<SecretRegistry>>,
    next_id: AtomicU64,
    default_timeout_ms: u64,
}

impl V42ControlSession {
    /// Opens a real `v42 desktop control` child process.
    ///
    /// Returns [`RemoteDriverError::CliUpgradeRequired`] when the probed CLI
    /// does not advertise the `desktop control` subcommand.
    pub async fn connect(
        info: &V42CliInfo,
        config: &V42ControlConfig,
    ) -> Result<Self, RemoteDriverError> {
        if !info.has_desktop_control {
            return Err(RemoteDriverError::CliUpgradeRequired {
                message: format!(
                    "The installed v42 CLI ({}) does not support \"v42 desktop control\". Upgrade Vibe42 Companion or configure a newer v42 binary.",
                    info.path
                ),
                bin_path: Some(info.path.clone()),
            });
        }
        let computer_id = config.computer_id.trim();
        if computer_id.is_empty() {
            return Err(RemoteDriverError::InvalidArguments(
                "v42 desktop control requires a non-empty computer_id".to_owned(),
            ));
        }
        let argv = build_control_args(config);
        let target_id = config.target_id();
        let (program, full_args) =
            build_program_and_args(Path::new(&info.path), info.binary_kind, &argv);
        let mut cmd = tokio::process::Command::new(&program);
        cmd.args(&full_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if std::env::var_os("V42_AGENT_NAME").is_none() {
            cmd.env("V42_AGENT_NAME", "kiki");
        }
        apply_no_window(&mut cmd);
        let mut child = cmd.spawn().map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                RemoteDriverError::NotFound(format!(
                    "failed to spawn v42 CLI ({}): {err}",
                    info.path
                ))
            } else {
                RemoteDriverError::ExecutionFailed(format!(
                    "failed to spawn v42 CLI ({}): {err}",
                    info.path
                ))
            }
        })?;
        let stdin = child.stdin.take().ok_or_else(|| {
            RemoteDriverError::Transport("v42 desktop control child has no stdin".to_owned())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            RemoteDriverError::Transport("v42 desktop control child has no stdout".to_owned())
        })?;
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let secrets: Arc<StdMutex<SecretRegistry>> =
            Arc::new(StdMutex::new(SecretRegistry::default()));
        if let Some(stderr) = child.stderr.take() {
            let tail = Arc::clone(&stderr_tail);
            let registry = Arc::clone(&secrets);
            tokio::spawn(drain_stderr(stderr, tail, registry));
        }
        Self::build_session(
            computer_id.to_owned(),
            target_id,
            stdout,
            stdin,
            Some(child),
            stderr_tail,
            secrets,
            config.effective_open_timeout_ms(),
            config.effective_command_timeout_ms(),
        )
        .await
    }

    /// Wraps any `AsyncRead + AsyncWrite` pair (e.g. `tokio::io::duplex`) as a
    /// desktop control session and waits for the startup `status` event with the
    /// default open timeout.
    pub async fn from_stdio<R, W>(
        computer_id: impl Into<String>,
        target_id: impl Into<String>,
        reader: R,
        writer: W,
    ) -> Result<Self, RemoteDriverError>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        Self::from_stdio_with_timeout(
            computer_id,
            target_id,
            reader,
            writer,
            DEFAULT_CONTROL_OPEN_TIMEOUT_MS,
            DEFAULT_CONTROL_COMMAND_TIMEOUT_MS,
        )
        .await
    }

    /// Like [`V42ControlSession::from_stdio`] with explicit handshake / command
    /// timeouts. Passing `0` disables the corresponding deadline.
    pub async fn from_stdio_with_timeout<R, W>(
        computer_id: impl Into<String>,
        target_id: impl Into<String>,
        reader: R,
        writer: W,
        open_timeout_ms: u64,
        command_timeout_ms: u64,
    ) -> Result<Self, RemoteDriverError>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let secrets: Arc<StdMutex<SecretRegistry>> =
            Arc::new(StdMutex::new(SecretRegistry::default()));
        Self::build_session(
            computer_id.into(),
            target_id.into(),
            reader,
            writer,
            None,
            Arc::new(Mutex::new(String::new())),
            secrets,
            open_timeout_ms,
            command_timeout_ms,
        )
        .await
    }

    async fn build_session<R, W>(
        computer_id: String,
        target_id: String,
        reader: R,
        writer: W,
        mut child: Option<tokio::process::Child>,
        stderr_tail: Arc<Mutex<String>>,
        secrets: Arc<StdMutex<SecretRegistry>>,
        open_timeout_ms: u64,
        command_timeout_ms: u64,
    ) -> Result<Self, RemoteDriverError>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let open_ms = open_timeout_ms;
        let shared = Arc::new(Mutex::new(ControlShared {
            pending: HashMap::new(),
            handshake: None,
            last_status: None,
            last_clipboard: None,
            closed_reason: None,
            closed_code: None,
        }));
        let (handshake_tx, handshake_rx) = oneshot::channel();
        shared.lock().await.handshake = Some(handshake_tx);
        let task = tokio::spawn(control_reader_loop(
            reader,
            Arc::clone(&shared),
            Arc::clone(&stderr_tail),
            Arc::clone(&secrets),
        ));
        let redact = |text: &str| redact_with(&secrets, text);
        let handshake = if open_ms == 0 {
            Ok(handshake_rx.await)
        } else {
            tokio::time::timeout(Duration::from_millis(open_ms), handshake_rx).await
        };
        match handshake {
            Err(_) => {
                task.abort();
                if let Some(mut child) = child.take() {
                    let _ = child.start_kill();
                    let _ = tokio::time::timeout(CLOSE_GRACE_WAIT, child.wait()).await;
                }
                Err(RemoteDriverError::Timeout {
                    operation: format!("v42_desktop_control_open:{computer_id}"),
                    timeout_ms: open_ms,
                })
            }
            Ok(Err(_)) => {
                task.abort();
                if let Some(mut child) = child.take() {
                    let _ = child.start_kill();
                    let _ = tokio::time::timeout(CLOSE_GRACE_WAIT, child.wait()).await;
                }
                Err(RemoteDriverError::Transport(format!(
                    "v42 desktop control reader stopped before handshake on {computer_id}"
                )))
            }
            Ok(Ok(Err(wire))) => {
                task.abort();
                if let Some(mut child) = child.take() {
                    let _ = child.start_kill();
                    let _ = tokio::time::timeout(CLOSE_GRACE_WAIT, child.wait()).await;
                }
                Err(map_wire_error(&target_id, "open", &wire, &redact))
            }
            Ok(Ok(Ok(_status))) => Ok(Self {
                computer_id,
                target_id,
                shared,
                writer: Mutex::new(Box::new(writer)),
                reader_task: Mutex::new(Some(task)),
                child: Mutex::new(child),
                stderr_tail,
                secrets,
                next_id: AtomicU64::new(0),
                default_timeout_ms: command_timeout_ms,
            }),
        }
    }

    fn redact_text(&self, text: &str) -> String {
        redact_with(&self.secrets, text)
    }

    fn register_secret(&self, secret: &str) {
        if let Ok(mut guard) = self.secrets.lock() {
            guard.register(secret);
        }
    }

    #[must_use]
    pub fn computer_id(&self) -> &str {
        &self.computer_id
    }

    #[must_use]
    pub fn target_id(&self) -> &str {
        &self.target_id
    }

    /// Latest `{"event":"status",...}` payload received from the CLI.
    pub async fn last_status(&self) -> Option<Value> {
        self.shared.lock().await.last_status.clone()
    }

    /// Latest surface in wire order, including unsolicited status changes.
    pub async fn native_target(&self) -> Option<V42NativeTarget> {
        self.shared
            .lock()
            .await
            .last_status
            .as_ref()
            .and_then(V42NativeTarget::from_payload)
    }

    /// True/false when `control` is explicitly present in the last status;
    /// `None` when unknown. `control == false` is preserved honestly.
    pub async fn is_control_enabled(&self) -> Option<bool> {
        self.shared
            .lock()
            .await
            .last_status
            .as_ref()
            .and_then(|status| status.get("control"))
            .and_then(Value::as_bool)
    }

    /// Latest clipboard text received via a `{"event":"clipboard","text":...}` event.
    pub async fn last_clipboard(&self) -> Option<String> {
        self.shared.lock().await.last_clipboard.clone()
    }

    /// Bounded tail of child stderr for diagnostics; always redacted.
    pub async fn stderr_tail(&self) -> String {
        let raw = self.stderr_tail.lock().await.clone();
        self.redact_text(&raw)
    }

    /// Session termination reason; always redacted.
    pub async fn closed_reason(&self) -> Option<String> {
        self.shared
            .lock()
            .await
            .closed_reason
            .as_deref()
            .map(|reason| self.redact_text(reason))
    }

    /// Machine-readable terminal code (e.g. peer `bye` code or `desktop_session_ended`).
    pub async fn closed_code(&self) -> Option<String> {
        self.shared
            .lock()
            .await
            .closed_code
            .as_deref()
            .map(|code| self.redact_text(code))
    }

    pub async fn is_closed(&self) -> bool {
        self.shared.lock().await.closed_reason.is_some()
    }

    /// Sends an allowlisted control op with default command timeout.
    pub async fn command(&self, op: &str, params: Value) -> Result<Value, RemoteDriverError> {
        self.command_with_deadline_ms(op, params, None).await
    }

    /// Sends an allowlisted control op with an explicit response timeout in ms.
    ///
    /// Passing `0` disables the deadline.
    pub async fn command_with_timeout(
        &self,
        op: &str,
        params: Value,
        timeout_ms: u64,
    ) -> Result<Value, RemoteDriverError> {
        self.command_with_deadline_ms(op, params, Some(timeout_ms)).await
    }

    /// Same units and policy as `V42ControlConfig::command_timeout_ms`:
    /// `None` inherits the session, `Some(0)` waits indefinitely, otherwise milliseconds.
    /// For `act`, explicit waits and drag durations are added to any finite budget.
    pub async fn command_with_deadline_ms(
        &self,
        op: &str,
        params: Value,
        timeout_ms: Option<u64>,
    ) -> Result<Value, RemoteDriverError> {
        let timeout = match timeout_ms {
            None => Some(Duration::ZERO),
            Some(0) => None,
            Some(ms) => Some(Duration::from_millis(ms)),
        };
        self.command_with_optional_timeout(op, params, timeout).await
    }

    /// Sends an allowlisted control op with an optional response timeout.
    ///
    /// Legacy duration API: `None` waits indefinitely; `Some(Duration::ZERO)`
    /// inherits the session deadline. Positive durations override the session.
    /// Extended ops require `status.control_ops` mapping each op to an array
    /// of supported top-level fields. Never drop a field or replay via legacy ops.
    pub async fn command_with_optional_timeout(
        &self,
        op: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, RemoteDriverError> {
        self.command_checked(
            op,
            params,
            timeout,
            || Ok(()),
            |req, data| {
                cua::validate(op, req, &data)?;
                Ok(data)
            },
        )
        .await
    }

    /// Reports the current handshake only; a later request rechecks every field.
    pub async fn negotiated(&self, op: &str, required: &[&str]) -> bool {
        let state = self.shared.lock().await;
        state
            .last_status
            .as_ref()
            .and_then(|s| s["control_ops"][op].as_array())
            .is_some_and(|keys| {
                required
                    .iter()
                    .all(|name| keys.iter().any(|key| key == name))
            })
    }

    /// Run the host's lease check after waiting for the serialized writer.
    pub async fn cua_act(
        &self,
        params: Value,
        authorize: impl FnOnce() -> Result<(), RemoteDriverError>,
    ) -> Result<cua::Receipt, RemoteDriverError> {
        self.command_checked(
            "act",
            params,
            Some(Duration::ZERO),
            authorize,
            |req, data| cua::Receipt::parse(req, &data),
        )
        .await
    }

    pub async fn cua_observe(&self, params: Value) -> Result<cua::Observation, RemoteDriverError> {
        self.command_checked(
            "observe",
            params,
            Some(Duration::ZERO),
            || Ok(()),
            |req, data| cua::Observation::parse(req, &data),
        )
        .await
    }

    async fn command_checked<T>(
        &self,
        op: &str,
        params: Value,
        timeout: Option<Duration>,
        authorize: impl FnOnce() -> Result<(), RemoteDriverError>,
        decode: impl FnOnce(&Map<String, Value>, Value) -> Result<T, String>,
    ) -> Result<T, RemoteDriverError> {
        let mut clean = if cua::fields(op).is_some() {
            let Value::Object(mut fields) = params else {
                return Err(RemoteDriverError::InvalidArguments(
                    "expected an object".into(),
                ));
            };
            if fields.contains_key("op") || fields.contains_key("id") {
                return Err(RemoteDriverError::Unsupported(
                    "reserved control field".into(),
                ));
            }
            fields.insert("op".into(), Value::String(op.into()));
            fields
        } else {
            sanitize_control_op(op, &params)?
        };
        let deadline = match timeout {
            Some(Duration::ZERO) => (self.default_timeout_ms != 0)
                .then(|| Duration::from_millis(self.default_timeout_ms)),
            explicit => explicit,
        };
        let deadline = match (op, deadline, clean.get("steps").and_then(Value::as_array)) {
            ("act", Some(base), Some(steps)) => Some(steps.iter().fold(base, |budget, step| {
                let duration = match step["op"].as_str() {
                    Some("wait") => step["ms"].as_u64(),
                    Some("drag") => step["duration_ms"].as_u64(),
                    _ => None,
                };
                budget.saturating_add(Duration::from_millis(duration.unwrap_or_default()))
            })),
            _ => deadline,
        };
        let data = self
            .execute_command(op, &mut clean, deadline, authorize)
            .await?;
        decode(&clean, data).map_err(|err| {
            let reason = self.redact_text(&format!("invalid {op} reply: {err}"));
            if is_side_effect_op(op) {
                RemoteDriverError::UnknownDelivery {
                    reason,
                    completed_steps: 0,
                    replay_suppressed: true,
                }
            } else {
                RemoteDriverError::Protocol(reason)
            }
        })
    }

    async fn execute_command(
        &self,
        op: &str,
        clean: &mut Map<String, Value>,
        timeout: Option<Duration>,
        authorize: impl FnOnce() -> Result<(), RemoteDriverError>,
    ) -> Result<Value, RemoteDriverError> {
        let side_effect = is_side_effect_op(op);
        if op == "unlock"
            && let Some(password) = clean.get("password").and_then(Value::as_str)
        {
            // Register BEFORE writing so any stderr echo or reply is redacted.
            self.register_secret(password);
        }
        let (tx, rx) = oneshot::channel();
        let mut writer = self.writer.lock().await;
        let id;
        let mut line;
        {
            let mut state = self.shared.lock().await;
            if let Some(reason) = state.closed_reason.as_deref() {
                return Err(RemoteDriverError::TargetStopped {
                    target_id: self.target_id.clone(),
                    reason: self.redact_text(reason),
                });
            }
            if let Some(known) = cua::fields(op) {
                let status = state.last_status.as_ref();
                let supported = status
                    .and_then(|s| s["control_ops"][op].as_array())
                    .ok_or_else(|| {
                        RemoteDriverError::Unsupported(format!("{op} not negotiated"))
                    })?;
                for key in clean.keys().filter(|k| !matches!(k.as_str(), "id" | "op")) {
                    if !known.contains(&key.as_str()) || !supported.iter().any(|k| k == key) {
                        return Err(RemoteDriverError::Unsupported(format!(
                            "{op}.{key} not negotiated"
                        )));
                    }
                }
                if op == "act" && status.is_some_and(|s| s["control"] == false) {
                    return Err(RemoteDriverError::NotDispatched {
                        reason: "remote control disabled".into(),
                    });
                }
            }
            id = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
            clean.insert("id".into(), Value::from(id));
            line = serde_json::to_string(clean).map_err(|err| {
                RemoteDriverError::Protocol(format!(
                    "failed to serialize desktop control op: {err}"
                ))
            })?;
            line.push('\n');
            authorize()?;
            let reports_target = matches!(op, "status" | "screenshot" | "select_display" | "select_window");
            state.pending.insert(id, PendingCommand { tx, reports_target, cua: cua::fields(op).is_some() });
        }
        let bytes = line.as_bytes();
        let mut written = 0usize;
        let mut write_error: Option<std::io::Error> = None;
        {
            while written < bytes.len() {
                match writer.write(&bytes[written..]).await {
                    Ok(0) => {
                        write_error = Some(std::io::Error::new(
                            std::io::ErrorKind::WriteZero,
                            "desktop control stdin closed before write completed",
                        ));
                        break;
                    }
                    Ok(n) => written += n,
                    Err(err) => {
                        write_error = Some(err);
                        break;
                    }
                }
            }
            if write_error.is_none()
                && let Err(err) = writer.flush().await
            {
                write_error = Some(err);
            }
        }
        drop(writer);
        if let Some(err) = write_error {
            {
                let mut state = self.shared.lock().await;
                state.pending.remove(&id);
            }
            let reason = self.redact_text(&format!(
                "failed to write desktop control op `{op}` after {written} bytes: {err}"
            ));
            if written == 0 || !side_effect {
                return Err(RemoteDriverError::NotDispatched { reason });
            }
            return Err(RemoteDriverError::UnknownDelivery {
                reason,
                completed_steps: usize::from(op != "act"),
                replay_suppressed: true,
            });
        }
        let reply = match timeout {
            Some(duration) => match tokio::time::timeout(duration, rx).await {
                Ok(reply) => reply,
                Err(_) => {
                    {
                        let mut state = self.shared.lock().await;
                        state.pending.remove(&id);
                    }
                    let _ = self.disconnect().await;
                    let timeout_ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
                    let reason = self.redact_text(&format!(
                        "v42 desktop control op `{op}` timed out after {timeout_ms}ms before explicit receipt"
                    ));
                    if side_effect {
                        return Err(RemoteDriverError::UnknownDelivery {
                            reason,
                            completed_steps: usize::from(op != "act"),
                            replay_suppressed: true,
                        });
                    }
                    return Err(RemoteDriverError::Timeout {
                        operation: format!("v42_desktop_control:{op}"),
                        timeout_ms,
                    });
                }
            },
            None => rx.await,
        };
        let redact = |text: &str| self.redact_text(text);
        match reply {
            Ok(PendingReply::WireOk(data)) => Ok(data),
            Ok(PendingReply::Malformed) if side_effect => Err(RemoteDriverError::UnknownDelivery {
                reason: format!("malformed V42 {op} acknowledgement"),
                completed_steps: 0,
                replay_suppressed: true,
            }),
            Ok(PendingReply::Malformed) => Err(RemoteDriverError::Protocol(format!(
                "malformed V42 {op} acknowledgement"
            ))),
            Ok(PendingReply::WireErr(wire)) => {
                if side_effect && is_post_write_uncertain_session_error(&wire) {
                    let reason = self.redact_text(&format!(
                        "v42 desktop control op `{op}` was written but the remote session ended before confirmation ({}): {}",
                        wire.code, wire.message
                    ));
                    return Err(RemoteDriverError::UnknownDelivery {
                        reason,
                        completed_steps: usize::from(op != "act"),
                        replay_suppressed: true,
                    });
                }
                Err(map_wire_error(&self.target_id, op, &wire, &redact))
            }
            Ok(PendingReply::Terminated { code, message }) => {
                let reason = self.redact_text(&message);
                if side_effect {
                    return Err(RemoteDriverError::UnknownDelivery {
                        reason: format!(
                            "v42 desktop control op `{op}` was written but the session ended before explicit receipt: {reason}"
                        ),
                        completed_steps: usize::from(op != "act"),
                        replay_suppressed: true,
                    });
                }
                match code.as_str() {
                    "cli_upgrade_required" | "not_logged_in" | "unauthorized"
                    | "auth_required" | "login_required" | "permission_denied" | "forbidden"
                    | "capability_denied" => Err(map_wire_error(
                        &self.target_id,
                        op,
                        &WireError::new(&code, reason),
                        &redact,
                    )),
                    _ => Err(RemoteDriverError::TargetStopped {
                        target_id: self.target_id.clone(),
                        reason,
                    }),
                }
            }
            Err(_) => {
                let reason = self
                    .redact_text("desktop control session reader stopped before explicit receipt");
                if side_effect {
                    Err(RemoteDriverError::UnknownDelivery {
                        reason,
                        completed_steps: usize::from(op != "act"),
                        replay_suppressed: true,
                    })
                } else {
                    Err(RemoteDriverError::Transport(reason))
                }
            }
        }
    }

    /// Closes ONLY the local control child / stdio: writes `{"op":"close"}`,
    /// shuts down the local stdin pipe, drops/kills the local child process, and
    /// stops the local reader task. Never invokes any remote seat-closing command.
    pub async fn disconnect(&self) -> Result<(), RemoteDriverError> {
        let should_send_close = {
            let mut state = self.shared.lock().await;
            let was_open = state.closed_reason.is_none();
            if was_open {
                state.closed_reason = Some("local_disconnect".to_owned());
                state.closed_code = Some("local_disconnect".to_owned());
            }
            if was_open {
                if let Some(handshake) = state.handshake.take() {
                    let _ = handshake.send(Err(WireError::new(
                        "desktop_session_closed",
                        "Desktop control session closed locally",
                    )));
                }
                let pending: Vec<_> = state.pending.drain().map(|(_, cmd)| cmd.tx).collect();
                drop(state);
                for tx in pending {
                    let _ = tx.send(PendingReply::Terminated {
                        code: "desktop_session_closed".to_owned(),
                        message: "Desktop control session closed locally".to_owned(),
                    });
                }
            }
            was_open
        };
        if should_send_close {
            let close_id = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
            let close_line = format!("{{\"id\":{close_id},\"op\":\"close\"}}\n");
            let mut writer = self.writer.lock().await;
            let _ = writer.write_all(close_line.as_bytes()).await;
            let _ = writer.flush().await;
            let _ = writer.shutdown().await;
        }
        if let Some(mut child) = self.child.lock().await.take() {
            if tokio::time::timeout(CLOSE_GRACE_WAIT, child.wait())
                .await
                .is_err()
            {
                let _ = child.start_kill();
                let _ = tokio::time::timeout(CLOSE_GRACE_WAIT, child.wait()).await;
            }
        }
        if let Some(task) = self.reader_task.lock().await.take() {
            task.abort();
        }
        Ok(())
    }

    pub async fn screenshot(&self) -> Result<Value, RemoteDriverError> {
        self.command("screenshot", Value::Object(Map::new())).await
    }

    pub async fn screenshot_to_path(&self, path: &str) -> Result<Value, RemoteDriverError> {
        self.command("screenshot", json!({ "path": path })).await
    }

    pub async fn move_pointer(&self, x: f64, y: f64) -> Result<Value, RemoteDriverError> {
        self.command("move", json!({ "x": x, "y": y })).await
    }

    pub async fn click(&self, x: f64, y: f64) -> Result<Value, RemoteDriverError> {
        self.command("click", json!({ "x": x, "y": y })).await
    }

    pub async fn click_with(
        &self,
        x: f64,
        y: f64,
        button: &str,
        count: u8,
    ) -> Result<Value, RemoteDriverError> {
        self.click_with_modifiers(x, y, button, count, &[]).await
    }

    pub async fn click_with_modifiers(
        &self,
        x: f64,
        y: f64,
        button: &str,
        count: u8,
        modifiers: &[String],
    ) -> Result<Value, RemoteDriverError> {
        let mut params = Map::new();
        params.insert("x".to_owned(), json!(x));
        params.insert("y".to_owned(), json!(y));
        params.insert("button".to_owned(), json!(button));
        params.insert("count".to_owned(), json!(count));
        if !modifiers.is_empty() {
            params.insert("modifiers".to_owned(), json!(modifiers));
        }
        self.command("click", Value::Object(params)).await
    }

    pub async fn drag(
        &self,
        x1: f64,
        y1: f64,
        x2: f64,
        y2: f64,
        button: &str,
        steps: u32,
    ) -> Result<Value, RemoteDriverError> {
        self.command(
            "drag",
            json!({ "x1": x1, "y1": y1, "x2": x2, "y2": y2, "button": button, "steps": steps }),
        )
        .await
    }

    /// Sends a scroll op with official integer `i32` `dx`/`dy`.
    pub async fn scroll(
        &self,
        dx: i32,
        dy: i32,
        at: Option<(f64, f64)>,
    ) -> Result<Value, RemoteDriverError> {
        let mut params = Map::new();
        params.insert("dx".to_owned(), json!(dx));
        params.insert("dy".to_owned(), json!(dy));
        if let Some((x, y)) = at {
            params.insert("x".to_owned(), json!(x));
            params.insert("y".to_owned(), json!(y));
        }
        self.command("scroll", Value::Object(params)).await
    }

    pub async fn key(&self, keys: Value) -> Result<Value, RemoteDriverError> {
        self.command("key", json!({ "keys": keys })).await
    }

    pub async fn type_text(&self, text: &str) -> Result<Value, RemoteDriverError> {
        self.command("type", json!({ "text": text })).await
    }

    pub async fn clipboard_set(&self, text: &str) -> Result<Value, RemoteDriverError> {
        self.command("clipboard_set", json!({ "text": text }))
            .await
    }

    pub async fn clipboard_watch(&self) -> Result<Value, RemoteDriverError> {
        self.command("clipboard_watch", Value::Object(Map::new()))
            .await
    }

    pub async fn select_display(&self, display: u32) -> Result<Value, RemoteDriverError> {
        self.command("select_display", json!({ "display": display }))
            .await
    }

    pub async fn select_window(&self, window: u32) -> Result<Value, RemoteDriverError> {
        self.command("select_window", json!({ "window": window }))
            .await
    }

    /// Sends the `unlock` op. The submitted password is registered in the
    /// session's zeroizing secret registry so it can never leak through errors,
    /// stderr tails, or closed reasons on this or subsequent calls.
    pub async fn unlock(&self, password: &str) -> Result<Value, RemoteDriverError> {
        self.command("unlock", json!({ "password": password })).await
    }

    pub async fn status(&self) -> Result<Value, RemoteDriverError> {
        self.command("status", Value::Object(Map::new())).await
    }
}

fn redact_with(secrets: &Arc<StdMutex<SecretRegistry>>, text: &str) -> String {
    match secrets.lock() {
        Ok(guard) => guard.redact(text),
        Err(poisoned) => poisoned.into_inner().redact(text),
    }
}

async fn control_reader_loop<R>(
    reader: R,
    shared: Arc<Mutex<ControlShared>>,
    stderr_tail: Arc<Mutex<String>>,
    secrets: Arc<StdMutex<SecretRegistry>>,
) where
    R: AsyncRead + Send + Unpin + 'static,
{
    let mut reader = BufReader::new(reader);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) => {
                terminate_session(
                    &shared,
                    &stderr_tail,
                    &secrets,
                    "desktop_session_ended",
                    None,
                )
                .await;
                break;
            }
            Ok(_) => {
                let line = String::from_utf8_lossy(&buf);
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                if let Some(event) = msg.get("event").and_then(Value::as_str) {
                    match event {
                        "status" => {
                            let mut state = shared.lock().await;
                            state.last_status = Some(msg.clone());
                            if let Some(handshake) = state.handshake.take() {
                                let _ = handshake.send(Ok(msg));
                            }
                        }
                        "clipboard" => {
                            if let Some(text) = msg.get("text").and_then(Value::as_str) {
                                let mut state = shared.lock().await;
                                state.last_clipboard = Some(text.to_owned());
                            }
                        }
                        "bye" => {
                            let code = msg
                                .get("code")
                                .and_then(Value::as_str)
                                .filter(|value| !value.trim().is_empty())
                                .unwrap_or("desktop_session_ended")
                                .to_owned();
                            let message = msg
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("desktop session ended by peer")
                                .to_owned();
                            terminate_session(&shared, &stderr_tail, &secrets, &code, Some(&message))
                                .await;
                            break;
                        }
                        _ => {}
                    }
                    continue;
                }
                if let Some(id) = msg.get("id").and_then(Value::as_u64) {
                    let mut state = shared.lock().await;
                    if let Some(PendingCommand {
                        tx,
                        reports_target,
                        cua,
                    }) = state.pending.remove(&id)
                    {
                        if cua && !msg["ok"].is_boolean() {
                            let _ = tx.send(PendingReply::Malformed);
                        } else if msg.get("ok").and_then(Value::as_bool) == Some(true) {
                            let mut msg = msg;
                            let data = msg["data"].take();
                            if reports_target && let Some(status) = state.last_status.as_mut() {
                                // Replace both together, even on missing/null geometry. A screenshot's
                                // top-level width/height and image bytes are not status fields.
                                status["display"] = data["display"].clone();
                                status["window"] = data["window"].clone();
                                for field in [
                                    "control",
                                    "control_ops",
                                    "displays",
                                    "picture",
                                    "locked",
                                    "codec",
                                    "quality",
                                    "fps",
                                    "bitrate_kbps",
                                ] {
                                    if let Some(value) = data.get(field) {
                                        status[field] = value.clone();
                                    }
                                }
                            }
                            let _ = tx.send(PendingReply::WireOk(data));
                        } else if cua {
                            let reply = WireError::from_cua_error(&msg["error"])
                                .map_or(PendingReply::Malformed, PendingReply::WireErr);
                            let _ = tx.send(reply);
                        } else {
                            let wire = WireError::from_error_value(
                                msg.get("error"),
                                "desktop control op failed",
                            );
                            let _ = tx.send(PendingReply::WireErr(wire));
                        }
                    }
                    continue;
                }
                if msg.get("ok").and_then(Value::as_bool) == Some(false) {
                    let mut state = shared.lock().await;
                    if let Some(handshake) = state.handshake.take() {
                        let wire = WireError::from_error_value(
                            msg.get("error"),
                            "desktop control session failed",
                        );
                        let _ = handshake.send(Err(wire));
                    }
                }
            }
            Err(_) => {
                terminate_session(
                    &shared,
                    &stderr_tail,
                    &secrets,
                    "desktop_session_ended",
                    None,
                )
                .await;
                break;
            }
        }
    }
}

async fn terminate_session(
    shared: &Arc<Mutex<ControlShared>>,
    stderr_tail: &Arc<Mutex<String>>,
    secrets: &Arc<StdMutex<SecretRegistry>>,
    code: &str,
    explicit_message: Option<&str>,
) {
    let message = if let Some(message) = explicit_message {
        redact_with(secrets, message)
    } else {
        let tail = stderr_tail.lock().await.trim().to_owned();
        if tail.is_empty() {
            "Desktop control session ended".to_owned()
        } else {
            redact_with(secrets, &tail)
        }
    };
    let mut state = shared.lock().await;
    if state.closed_reason.is_some() {
        return;
    }
    state.closed_reason = Some(message.clone());
    state.closed_code = Some(code.to_owned());
    if let Some(handshake) = state.handshake.take() {
        let _ = handshake.send(Err(WireError::new(code, message.clone())));
    }
    let pending: Vec<_> = state.pending.drain().map(|(_, cmd)| cmd.tx).collect();
    drop(state);
    for tx in pending {
        let _ = tx.send(PendingReply::Terminated {
            code: code.to_owned(),
            message: message.clone(),
        });
    }
}

async fn drain_stderr(
    mut stderr: tokio::process::ChildStderr,
    tail: Arc<Mutex<String>>,
    secrets: Arc<StdMutex<SecretRegistry>>,
) {
    use tokio::io::AsyncReadExt;

    let mut buf = [0u8; 1024];
    let mut pending = String::new();
    loop {
        match stderr.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                let chunk = String::from_utf8_lossy(buf.get(..n).unwrap_or(&[])).into_owned();
                pending.push_str(&chunk);
                while let Some(pos) = pending.find('\n') {
                    let line = pending.get(..pos).unwrap_or("").to_owned();
                    pending = pending.get(pos + 1..).unwrap_or("").to_owned();
                    push_redacted_line(&tail, &secrets, &line).await;
                }
            }
            Err(_) => break,
        }
    }
    let remainder = pending.trim().to_owned();
    if !remainder.is_empty() {
        push_redacted_line(&tail, &secrets, &remainder).await;
    }
}

async fn push_redacted_line(
    tail: &Arc<Mutex<String>>,
    secrets: &Arc<StdMutex<SecretRegistry>>,
    line: &str,
) {
    let safe = redact_with(secrets, line);
    let mut guard = tail.lock().await;
    guard.push_str(&safe);
    guard.push('\n');
    trim_tail(&mut guard, 4096);
}

fn trim_tail(text: &mut String, max_bytes: usize) {
    if text.len() <= max_bytes {
        return;
    }
    let mut cut = text.len() - max_bytes;
    while cut < text.len() && !text.is_char_boundary(cut) {
        cut += 1;
    }
    let tail = text.get(cut..).unwrap_or("").to_owned();
    *text = tail;
}

#[cfg(test)]
mod r3_10_v42_conflict_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn cua_errors_preserve_step_and_cli_metadata_on_the_control_stream() {
        let cli = json!({"code":"desktop_cua_busy","message":"busy",
            "details":{"retryable":true,"detail":{"epoch":7}}});
        let flat = json!({"code":"desktop_cua_busy","message":"busy",
            "retryable":true,"detail":{"epoch":7}});
        for raw in [&cli, &flat] {
            let parsed = cua::CuaError::deserialize(raw).unwrap();
            assert!(parsed.retryable);
            assert_eq!(parsed.detail, Some(json!({"epoch":7})));
        }
        let mut mixed = cli.clone();
        mixed["retryable"] = json!(false);
        let parsed = cua::CuaError::deserialize(&mixed).unwrap();
        assert!(!parsed.retryable);
        assert_eq!(parsed.detail, Some(json!({"epoch":7})));
        mixed["detail"] = json!({"epoch":8});
        assert_eq!(
            cua::CuaError::deserialize(&mixed).unwrap().detail,
            Some(json!({"epoch":8}))
        );
        for details in [json!({"status":409}), json!([1,2]), json!("reason")] {
            let raw = json!({"code":"conflict","message":"busy","details":details});
            assert_eq!(cua::CuaError::deserialize(raw).unwrap().detail, Some(details));
        }
        let missing = json!({"message":"busy"});
        for raw in [
            missing.clone(),
            json!({"code":4,"message":"busy"}),
            json!({"code":"busy","message":{}}),
            json!({"code":"busy","message":"busy","details":{"retryable":"yes"}}),
        ] {
            assert!(cua::CuaError::deserialize(raw).is_err());
        }

        let (client, mut peer) = tokio::io::duplex(4096);
        let (read, write) = tokio::io::split(client);
        peer.write_all(b"{\"event\":\"status\",\"control_ops\":{\"control_state\":[]}}\n")
            .await
            .unwrap();
        let session = V42ControlSession::from_stdio("h", "v42:h:desktop", read, write)
            .await
            .unwrap();
        let mut peer = BufReader::new(peer);
        let lock = json!({"code":"conflict","message":"busy","details":{"retryable":false,
            "detail":{"status":409,"controlledBy":"human","takeoverActive":true}}});
        for (id, error) in [(1, cli), (2, flat), (3, missing), (4, lock)] {
            let respond = async {
                let mut line = String::new();
                peer.read_line(&mut line).await.unwrap();
                let req: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(req, json!({"id":id,"op":"control_state"}));
                let reply = json!({"id":id,"ok":false,"error":error});
                peer.get_mut()
                    .write_all(format!("{reply}\n").as_bytes())
                    .await
                    .unwrap();
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(session.command("control_state", json!({})), respond)
            })
            .await
            .unwrap();
            match id {
                3 => assert!(matches!(result, Err(RemoteDriverError::Protocol(_)))),
                4 => assert!(matches!(result, Err(RemoteDriverError::HumanTakeoverActive { .. }))),
                _ => assert!(matches!(result, Err(RemoteDriverError::ExecutionFailed(message))
                    if message.contains("desktop_cua_busy, retryable=true): busy"))),
            }
        }
    }

    #[test]
    fn r3_10_distinguishes_human_controlling_from_generic_409_conflict_and_transport_drop() {
        let no_redact = |s: &str| s.to_owned();

        // 1. Explicit 409 + human_controlling -> HumanTakeoverActive (external=true).
        let human_wire = WireError::from_error_value(
            Some(&json!({
                "code": "human_controlling",
                "status": 409,
                "message": "human operator holds desktop control"
            })),
            "fallback",
        );
        assert!(human_wire.is_external_human_lock());
        assert!(!is_post_write_uncertain_session_error(&human_wire));
        let mapped_human = map_wire_error("v42:lab:desk", "click", &human_wire, &no_redact);
        assert!(
            matches!(
                mapped_human,
                RemoteDriverError::HumanTakeoverActive {
                    external: true,
                    ..
                }
            ),
            "expected HumanTakeoverActive, got {mapped_human:?}"
        );

        // 2. Generic HTTP 409 conflict (NOT human_controlling) -> NotDispatched("v42_conflict ..."),
        // MUST NOT be misclassified as HumanTakeoverActive.
        let generic_409 = WireError::from_error_value(
            Some(&json!({
                "code": "resource_conflict",
                "status": 409,
                "message": "concurrent workspace snapshot lock"
            })),
            "fallback",
        );
        assert!(
            !generic_409.is_external_human_lock(),
            "generic 409 resource_conflict must NOT be treated as external human lock"
        );
        assert!(!is_post_write_uncertain_session_error(&generic_409));
        let mapped_conflict = map_wire_error("v42:lab:desk", "click", &generic_409, &no_redact);
        assert!(
            matches!(
                mapped_conflict,
                RemoteDriverError::NotDispatched { ref reason }
                    if reason.starts_with("v42_conflict") && reason.contains("resource_conflict")
            ),
            "generic 409 must map to NotDispatched(v42_conflict), got {mapped_conflict:?}"
        );

        // 2b. Generic HTTP 409 conflict whose free-form body happens to contain `"human"`
        // (e.g. `"conflict"`, empty code, or `"desktop_op_failed"`) MUST NOT be guessed as
        // human takeover!
        for code in ["conflict", "desktop_op_failed", ""] {
            let human_word_409 = WireError::from_error_value(
                Some(&json!({
                    "code": code,
                    "status": 409,
                    "message": "cannot overwrite human-resources document while locked by sync"
                })),
                "fallback",
            );
            assert!(
                !human_word_409.is_external_human_lock(),
                "generic 409 (code={code:?}) containing 'human' in body must NOT be guessed as human takeover"
            );
            let mapped = map_wire_error("v42:lab:desk", "click", &human_word_409, &no_redact);
            assert!(
                matches!(
                    mapped,
                    RemoteDriverError::NotDispatched { ref reason }
                        if reason.starts_with("v42_conflict")
                ),
                "generic 409 with 'human' in body must stay v42_conflict, got {mapped:?}"
            );
        }

        // 3. Structured details with controlledBy=human + active=true -> HumanTakeoverActive.
        let structured_human = WireError::from_error_value(
            Some(&json!({
                "code": "conflict",
                "status": 409,
                "message": "locked",
                "details": { "controlledBy": "human", "takeoverActive": true }
            })),
            "fallback",
        );
        assert!(structured_human.is_external_human_lock());

        // 4. Transport/session termination -> uncertain post-write session error (NOT human lock).
        let drop_wire = WireError::from_error_value(
            Some(&json!({
                "code": "desktop_session_ended",
                "message": "EOF from peer"
            })),
            "fallback",
        );
        assert!(!drop_wire.is_external_human_lock());
        assert!(is_post_write_uncertain_session_error(&drop_wire));
    }
}
