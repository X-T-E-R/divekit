//! Keyless `--mode mcp` end-to-end tests over the embedded model-free owner
//! and a `FakeDesktop`: initialize, ping, tools/list, and tools/call for all
//! five tools without any API key or BYOK module.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use divekit_contract::{CaptureRequest, CoreAction, Envelope, MouseButton};
use divekit_bridge::backend::{BridgeBackend, EmbeddedBackend, EmbeddedOptions};
use divekit_bridge::protocol::{ProtocolError, serve_mcp};
use divekit_desktop::desktop::{DesktopBackend, DesktopError, FakeDesktop, Primitive};
use image::{Rgba, RgbaImage};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};

struct McpHarness {
    input: DuplexStream,
    output: BufReader<DuplexStream>,
    _task: tokio::task::JoinHandle<Result<(), ProtocolError>>,
    next_id: u64,
}

impl McpHarness {
    async fn start(backend: Arc<dyn divekit_bridge::backend::BridgeBackend>) -> Self {
        let (client_writer, server_reader) = tokio::io::duplex(1 << 20);
        let (server_writer, client_reader) = tokio::io::duplex(1 << 20);
        let task = tokio::spawn(serve_mcp(backend, BufReader::new(server_reader), server_writer));
        Self {
            input: client_writer,
            output: BufReader::new(client_reader),
            _task: task,
            next_id: 0,
        }
    }

    async fn read_line(&mut self) -> Value {
        let mut line = String::new();
        let read = self.output.read_line(&mut line).await.expect("read reply");
        assert!(read > 0, "bridge closed the MCP stream unexpectedly");
        assert!(line.ends_with('\n'), "reply must be newline framed");
        serde_json::from_str(&line).expect("stdout lines must be pure JSON-RPC")
    }

    async fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        let mut encoded = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .expect("encode request");
        encoded.push(b'\n');
        self.input.write_all(&encoded).await.expect("write request");
        self.input.flush().await.expect("flush request");
        let reply = self.read_line().await;
        assert_eq!(reply["id"], id, "reply id mismatch for {method}: {reply}");
        reply
    }

    async fn result(&mut self, method: &str, params: Value) -> Value {
        let reply = self.request(method, params).await;
        assert!(reply.get("error").is_none(), "{method} failed: {reply}");
        reply["result"].clone()
    }

    async fn call(&mut self, name: &str, arguments: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": arguments}))
            .await
    }
}

fn test_frame() -> RgbaImage {
    let mut frame = RgbaImage::new(1280, 720);
    for (x, y, pixel) in frame.enumerate_pixels_mut() {
        *pixel = Rgba([(x % 233) as u8, (y % 211) as u8, ((x * y) % 197) as u8, 255]);
    }
    frame
}

async fn embedded_mcp() -> (McpHarness, FakeDesktop) {
    let fake = FakeDesktop::new();
    fake.set_frame(test_frame()).expect("set fake frame");
    let backend = EmbeddedBackend::start_with_desktop(Arc::new(fake.clone()), EmbeddedOptions::default())
        .await
        .expect("start embedded owner");
    let harness = McpHarness::start(Arc::new(backend)).await;
    (harness, fake)
}

#[tokio::test(flavor = "multi_thread")]
async fn keyless_mcp_mode_serves_all_five_tools_over_the_embedded_backend() {
    let (mut mcp, fake) = embedded_mcp().await;

    // initialize / ping
    let init = mcp
        .result(
            "initialize",
            json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}),
        )
        .await;
    assert_eq!(init["protocolVersion"], "2025-06-18");
    assert_eq!(init["capabilities"]["tools"]["listChanged"], false);
    assert_eq!(init["serverInfo"]["name"], "divekit-bridge");
    assert_eq!(init["serverInfo"]["version"], "0.1.0");
    let pong = mcp.result("ping", json!({})).await;
    assert_eq!(pong, json!({}));

    // tools/list exposes exactly the five keyless tools.
    let list = mcp.result("tools/list", json!({})).await;
    let names: Vec<&str> = list["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert_eq!(
        names,
        vec![
            "desktop_observe",
            "desktop_act",
            "session_status",
            "session_resume",
            "session_stop"
        ]
    );
    assert!(
        !list.to_string().contains("oneOf"),
        "schemas must stay oneOf-free for strict hosts"
    );
    for tool in list["tools"].as_array().expect("tools array") {
        assert!(
            tool["inputSchema"]["type"] == "object",
            "every tool needs an object schema: {tool}"
        );
    }

    // session_status
    let status = mcp.call("session_status", json!({})).await;
    assert_eq!(status["result"]["isError"], false);
    assert_eq!(status["result"]["structuredContent"]["state"], "ready");

    // desktop_observe returns text metadata + JPEG image, no structuredContent.
    let observe = mcp.call("desktop_observe", json!({})).await;
    assert_eq!(observe["result"]["isError"], false);
    assert!(
        observe["result"].get("structuredContent").is_none(),
        "Codex CLI drops the sibling image when structuredContent is present: {observe}"
    );
    let content = observe["result"]["content"].as_array().expect("content array");
    assert_eq!(content.len(), 2);
    assert_eq!(content[0]["type"], "text");
    assert_eq!(content[1]["type"], "image");
    assert_eq!(content[1]["mimeType"], "image/jpeg");
    let meta: Value =
        serde_json::from_str(content[0]["text"].as_str().expect("metadata text block")).expect("metadata must be JSON");
    assert_eq!(meta["bounds"]["width"], 1280);
    assert_eq!(meta["bounds"]["height"], 720);
    assert_eq!(meta["width"], 1280);
    assert_eq!(meta["height"], 720);
    assert!(meta["observation_id"].as_u64().is_some());
    assert_eq!(meta["monitor_id"], "primary");
    let image_bytes = STANDARD
        .decode(content[1]["data"].as_str().expect("image base64"))
        .expect("decode image base64");
    let decoded = image::load_from_memory(&image_bytes).expect("decode JPEG");
    assert_eq!((decoded.width(), decoded.height()), (1280, 720));

    // roi + max_size are applied by the bridge before JPEG encoding.
    let cropped = mcp
        .call(
            "desktop_observe",
            json!({"max_size": [320, 240], "roi": {"x": 100, "y": 50, "width": 640, "height": 480}}),
        )
        .await;
    let cropped_content = cropped["result"]["content"].as_array().expect("content array");
    let cropped_meta: Value = serde_json::from_str(cropped_content[0]["text"].as_str().expect("metadata text block"))
        .expect("metadata must be JSON");
    assert_eq!(cropped_meta["width"], 320);
    assert_eq!(cropped_meta["height"], 240);
    assert_eq!(cropped_meta["roi"]["x"], 100);
    let cropped_bytes = STANDARD
        .decode(cropped_content[1]["data"].as_str().expect("image base64"))
        .expect("decode cropped base64");
    let cropped_image = image::load_from_memory(&cropped_bytes).expect("decode cropped JPEG");
    assert_eq!((cropped_image.width(), cropped_image.height()), (320, 240));

    // Out-of-bounds roi is rejected with display bounds in error data.
    let bad_roi = mcp
        .call(
            "desktop_observe",
            json!({"roi": {"x": 1200, "y": 600, "width": 300, "height": 300}}),
        )
        .await;
    assert_eq!(bad_roi["error"]["code"], -32602);
    assert_eq!(bad_roi["error"]["data"]["bounds"]["width"], 1280);

    // Explicit null capture options are rejected rather than widening the capture.
    let null_option = mcp.call("desktop_observe", json!({"monitor_id": null})).await;
    assert_eq!(null_option["error"]["code"], -32602);
    assert!(
        null_option["error"]["message"]
            .as_str()
            .expect("error message")
            .contains("Omit unused capture options")
    );

    // desktop_act executes through the owner and reaches the fake desktop.
    let acted = mcp.call("desktop_act", json!({"action": {"text": "hello"}})).await;
    assert_eq!(acted["result"]["isError"], false);
    let act_payload = &acted["result"]["structuredContent"];
    assert_eq!(act_payload["status"], "executed");
    assert!(act_payload["timings"]["execution_ms"].is_u64());
    assert!(
        fake.recorded()
            .iter()
            .any(|p| matches!(p, Primitive::Text(text) if text == "hello")),
        "desktop_act text must reach the desktop driver: {:?}",
        fake.recorded()
    );
    let bad_action = mcp
        .call(
            "desktop_act",
            json!({"action": {"text": "a", "key": {"chord": ["Enter"]}}}),
        )
        .await;
    assert_eq!(bad_action["error"]["code"], -32602);
    let unknown_field = mcp
        .call("desktop_act", json!({"action": {"text": "a"}, "confirm": true}))
        .await;
    assert_eq!(unknown_field["error"]["code"], -32602);
    let semantic_only = mcp
        .call(
            "desktop_act",
            json!({"update": {"semantic_action": {"intent": "focus_window", "target": "Notes", "expected_effect": "Notes focused"}}}),
        )
        .await;
    assert_eq!(semantic_only["error"]["code"], -32004);
    let unknown_tool = mcp.call("overlay_annotate", json!({"shapes": []})).await;
    assert_eq!(unknown_tool["error"]["code"], -32602);

    // session_stop terminates; blocked tools and session_resume report the state.
    let stopped = mcp.call("session_stop", json!({})).await;
    assert_eq!(stopped["result"]["isError"], false);
    assert_eq!(stopped["result"]["structuredContent"]["state"], "terminated");
    let resumed = mcp.call("session_resume", json!({})).await;
    assert_eq!(resumed["error"]["code"], -32001);
    assert_eq!(resumed["error"]["data"]["state"], "terminated");
    let blocked_act = mcp.call("desktop_act", json!({"action": {"text": "x"}})).await;
    assert_eq!(blocked_act["error"]["code"], -32001);
    assert_eq!(blocked_act["error"]["data"]["state"], "terminated");
    let blocked_observe = mcp.call("desktop_observe", json!({})).await;
    assert_eq!(blocked_observe["error"]["code"], -32001);
    assert_eq!(blocked_observe["error"]["data"]["state"], "terminated");
    let args_rejected = mcp.call("session_status", json!({"unexpected": 1})).await;
    assert_eq!(args_rejected["error"]["code"], -32602);
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_mode_framing_validation_errors() {
    let (mut mcp, _fake) = embedded_mcp().await;
    let unknown_method = mcp.request("resources/list", json!({})).await;
    assert_eq!(unknown_method["error"]["code"], -32601);
    let invalid_params = mcp.request("tools/call", json!({"arguments": {}})).await;
    assert_eq!(invalid_params["error"]["code"], -32602);
    let invalid_arguments = mcp
        .request("tools/call", json!({"name": "session_status", "arguments": []}))
        .await;
    assert_eq!(invalid_arguments["error"]["code"], -32602);
    // Valid notification must not be answered or executed.
    let mut notification = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": {"name": "session_stop", "arguments": {}},
    }))
    .expect("encode notification");
    notification.push(b'\n');
    mcp.input.write_all(&notification).await.expect("write notification");
    mcp.input.flush().await.expect("flush notification");
    let pong = mcp.result("ping", json!({})).await;
    assert_eq!(pong, json!({}));
    let status = mcp.call("session_status", json!({})).await;
    assert_eq!(status["result"]["structuredContent"]["state"], "ready");
}

struct FlakyReleaseDesktop {
    inner: FakeDesktop,
    fail_next_release_all: AtomicUsize,
}

impl FlakyReleaseDesktop {
    fn new(fail_next_release_all: usize) -> Arc<Self> {
        let inner = FakeDesktop::new();
        inner.set_frame(test_frame()).expect("set fake frame");
        Arc::new(Self {
            inner,
            fail_next_release_all: AtomicUsize::new(fail_next_release_all),
        })
    }

    fn held_buttons(&self) -> Vec<MouseButton> {
        self.inner.held_buttons()
    }
}

impl DesktopBackend for FlakyReleaseDesktop {
    fn observe(
        &self,
        request: CaptureRequest,
    ) -> futures::future::BoxFuture<'_, Result<divekit_desktop::desktop::Observation, DesktopError>> {
        self.inner.observe(request)
    }

    fn observe_passive(
        &self,
        request: CaptureRequest,
    ) -> futures::future::BoxFuture<'_, Result<divekit_desktop::desktop::Observation, DesktopError>> {
        self.inner.observe_passive(request)
    }

    fn apply(
        &self,
        observation_id: u64,
        primitive: Primitive,
        cancellation_token: tokio_util::sync::CancellationToken,
    ) -> futures::future::BoxFuture<'_, Result<divekit_desktop::desktop::Receipt, DesktopError>> {
        self.inner.apply(observation_id, primitive, cancellation_token)
    }

    fn events(&self) -> futures::stream::BoxStream<'static, Result<divekit_desktop::desktop::InputEvent, DesktopError>> {
        self.inner.events()
    }

    fn release_all_inputs(&self) -> futures::future::BoxFuture<'_, Result<(), DesktopError>> {
        Box::pin(async move {
            let mut remaining = self.fail_next_release_all.load(Ordering::SeqCst);
            while remaining > 0 {
                match self.fail_next_release_all.compare_exchange(
                    remaining,
                    remaining - 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        return Err(DesktopError::Backend("simulated release_all failure".into()));
                    }
                    Err(observed) => remaining = observed,
                }
            }
            self.inner.release_all_inputs().await
        })
    }

    fn capabilities(&self) -> divekit_desktop::desktop::Capabilities {
        self.inner.capabilities()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_session_stop_surfaces_unconfirmed_cleanup_and_recovers_on_retry() {
    let desktop = FlakyReleaseDesktop::new(1);
    let backend = Arc::new(
        EmbeddedBackend::start_with_desktop(
            Arc::clone(&desktop) as Arc<dyn DesktopBackend>,
            EmbeddedOptions::default(),
        )
        .await
        .expect("start embedded owner"),
    );
    let mut mcp = McpHarness::start(Arc::clone(&backend) as Arc<dyn BridgeBackend>).await;

    // Observe once and hold the left mouse button on the desktop receiver.
    let observe = mcp.call("desktop_observe", json!({})).await;
    assert_eq!(observe["result"]["isError"], false);
    let snap = backend.status().await.expect("status after observe");
    let envelope = Envelope {
        session_id: snap.session.session_id.clone(),
        generation_id: snap.session.generation_id,
        scene_revision: snap.session.scene_revision,
        command_id: "hold-left".into(),
        seq: snap.session.next_seq,
        observation_id: snap.session.observation_id,
    };
    let press_outcome = backend
        .submit(
            None,
            envelope,
            CoreAction::MouseDown {
                target: None,
                button: MouseButton::Left,
            },
        )
        .await
        .expect("mouse down submitted");
    assert!(!press_outcome.is_error(), "unexpected mouse down error: {press_outcome:?}");
    assert_eq!(desktop.held_buttons(), vec![MouseButton::Left]);

    // First session_stop latches termination, but release_all_inputs fails:
    // MCP must return JSON-RPC -32000 with data.code=control, Input cleanup pending,
    // and the real cleanup error rather than reporting isError=false.
    let first_stop = mcp.call("session_stop", json!({})).await;
    assert!(
        first_stop.get("result").is_none(),
        "unconfirmed cleanup must not return a success result: {first_stop}"
    );
    assert_eq!(first_stop["error"]["code"], -32000, "reply: {first_stop}");
    assert_eq!(first_stop["error"]["data"]["code"], "control", "reply: {first_stop}");
    let err_msg = first_stop["error"]["message"]
        .as_str()
        .expect("error message string");
    assert!(
        err_msg.contains("Input cleanup pending"),
        "missing Input cleanup pending detail: {err_msg}"
    );
    assert!(
        err_msg.contains("simulated release_all failure"),
        "missing real cleanup error: {err_msg}"
    );
    assert_eq!(
        desktop.held_buttons(),
        vec![MouseButton::Left],
        "receiver still holds Left after failed release_all"
    );
    let status_after_first = mcp.call("session_status", json!({})).await;
    assert_eq!(status_after_first["result"]["isError"], false);
    assert_eq!(status_after_first["result"]["structuredContent"]["state"], "terminated");
    let epoch_after_first = status_after_first["result"]["structuredContent"]["execution_epoch"]
        .as_u64()
        .expect("epoch u64");

    // Retrying session_stop succeeds once release_all_inputs succeeds and clears held inputs.
    let retry_stop = mcp.call("session_stop", json!({})).await;
    assert!(retry_stop.get("error").is_none(), "retry stop failed: {retry_stop}");
    assert_eq!(retry_stop["result"]["isError"], false);
    assert_eq!(retry_stop["result"]["structuredContent"]["state"], "terminated");
    let epoch_after_retry = retry_stop["result"]["structuredContent"]["execution_epoch"]
        .as_u64()
        .expect("retry epoch u64");
    assert!(
        epoch_after_retry > epoch_after_first,
        "retry stop must advance execution_epoch ({epoch_after_first} -> {epoch_after_retry})"
    );
    assert!(
        desktop.held_buttons().is_empty(),
        "receiver must have cleared held buttons after retry stop: {:?}",
        desktop.held_buttons()
    );
}
