use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use divekit_contract::ArbiterError;
pub use divekit_contract::arbiter::{
    ActorOrigin, ControlHolder, ControlKind, ControlPolicy, ControlState,
};
pub use divekit_contract::{MouseButton, PhysicalDomainKey, Rect};
use serde::{Deserialize, Serialize};

/// Device wire limit only. Embedded sessions have no batch length limit.
pub const MAX_ACTION_BATCH_STEPS: usize = 128;

/// Device target class (strictly physical/virtualized screen devices; browsers,
/// shells, and external MCP remain software capabilities outside the device tree).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceKind {
    LocalDisplay,
    LocalWindow,
    UuRemote,
    PveVm,
    VncDesktop,
    V42Desktop,
    AndroidPhone,
}

/// Structured capability inventory separating static support, currently usable
/// operations, and explicit block reasons (never inferred solely from `online`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityState {
    #[serde(default)]
    pub supported: Vec<String>,
    #[serde(default)]
    pub usable: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub blocked_by: BTreeMap<String, String>,
}

impl CapabilityState {
    /// Device resolves opaque references at dispatch. This never implies input permission.
    pub const SEMANTIC_REFS: &'static str = "semantic_refs";
    /// Adapter forwards the original batch to the target action kernel.
    pub const REMOTE_BATCH: &'static str = "remote_batch";

    pub fn remote_batch(&self) -> bool {
        self.usable.iter().any(|op| op == Self::REMOTE_BATCH)
            && !self.blocked_by.contains_key(Self::REMOTE_BATCH)
    }

    pub fn semantic_refs(&self) -> bool {
        self.usable.iter().any(|op| op == Self::SEMANTIC_REFS)
            && !self.blocked_by.contains_key(Self::SEMANTIC_REFS)
    }
}

/// Physical and logical screen geometry versioned monotonically by `rev`.
pub type TargetGeometry = divekit_screen_wire::TargetGeometry<Rect>;

/// Target binding pinning an operation to a specific runtime instance, target key,
/// connection generation, and geometry revision (63A §4.2).
pub use divekit_screen_wire::Binding;

/// Frame coordinate transform metadata attached to a [`FrameRef`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FrameTransform {
    pub delivered_px: (u32, u32),
    pub source_px: (u32, u32),
    pub content_rect: Rect,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crop_bounds: Option<Rect>,
    pub rotation: u16,
}

impl FrameTransform {
    /// Compare the observed source, not the ROI or scaled delivery raster, with live video.
    pub fn verify_source_geometry(
        &self,
        width: u32,
        height: u32,
        rotation: u16,
    ) -> Result<(), DeviceError> {
        if self.source_px != (width, height)
            || self.rotation != rotation
            || width == 0
            || height == 0
        {
            return Err(DeviceError::StaleObservation {
                reason: format!(
                    "frame source {}x{} @ {}°, live source {width}x{height} @ {rotation}°",
                    self.source_px.0, self.source_px.1, self.rotation
                ),
            });
        }
        Ok(())
    }
}

/// Identity issued by a remote action kernel. Stored with the exact local writer
/// ticket so concurrent observations never substitute the most recent shot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteFrame {
    pub shot_id: Option<String>,
    pub context_id: String,
    pub target_generation: u64,
    pub geometry_rev: u64,
}

/// Authoritative reference to an observed frame used as an anti-stale geometry guard.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FrameRef {
    pub binding: Binding,
    /// `0` for passive observations (which must NEVER advance writer `observation_id`);
    /// monotonically increasing `>= 1` for active writer observations.
    pub observation_id: u64,
    pub source_seq: u64,
    pub captured_at_ms: u64,
    pub passive: bool,
    pub transform: FrameTransform,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteFrame>,
}

/// Encoded image format for single-frame observations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameEncoding {
    #[default]
    Png,
    Jpeg,
    RgbaRaw,
}

/// Optional server-side visual overlay painted onto the final observed raster
/// before encoding. Omitted / `None` preserves zero-decode PNG passthrough.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObserveOverlay {
    #[default]
    None,
    Grid,
    Numbered,
}

/// Options controlling `observe(binding, options)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ObserveOptions {
    /// When `true`, strictly read-only passive observation that NEVER steals focus
    /// and NEVER advances the writer `observation_id`.
    #[serde(default)]
    pub passive: bool,
    #[serde(default)]
    pub encoding: FrameEncoding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_size: Option<(u32, u32)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roi: Option<Rect>,
    /// Explicit opt-in accessibility query (never implicitly enabled).
    #[serde(default)]
    pub include_accessibility: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<ObserveOverlay>,
}

impl Default for ObserveOptions {
    fn default() -> Self {
        Self {
            passive: false,
            encoding: FrameEncoding::Png,
            quality: None,
            max_size: None,
            roi: None,
            include_accessibility: false,
            overlay: None,
        }
    }
}

/// Result of `observe(binding, options)` carrying zero-copy `Arc<[u8]>` frame payload.
#[derive(Clone, Debug)]
pub struct ObservedFrame {
    pub frame_ref: FrameRef,
    pub encoding: FrameEncoding,
    pub width: u32,
    pub height: u32,
    pub bytes: Arc<[u8]>,
    pub pointer: Option<(i32, i32)>,
    pub active_window_title: Option<String>,
    pub accessibility: divekit_contract::AxSummary,
}

/// Wire-serializable form of [`ObservedFrame`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireObservedFrame {
    pub frame_ref: FrameRef,
    pub encoding: FrameEncoding,
    pub width: u32,
    pub height: u32,
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer: Option<(i32, i32)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_window_title: Option<String>,
    #[serde(default)]
    pub accessibility: divekit_contract::AxSummary,
    /// Visual overlay already painted server-side onto `bytes` before encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_overlay: Option<ObserveOverlay>,
}

impl From<ObservedFrame> for WireObservedFrame {
    fn from(frame: ObservedFrame) -> Self {
        Self {
            frame_ref: frame.frame_ref,
            encoding: frame.encoding,
            width: frame.width,
            height: frame.height,
            bytes: frame.bytes.to_vec(),
            pointer: frame.pointer,
            active_window_title: frame.active_window_title,
            accessibility: frame.accessibility,
            applied_overlay: None,
        }
    }
}

impl From<WireObservedFrame> for ObservedFrame {
    fn from(frame: WireObservedFrame) -> Self {
        Self {
            frame_ref: frame.frame_ref,
            encoding: frame.encoding,
            width: frame.width,
            height: frame.height,
            bytes: Arc::from(frame.bytes.into_boxed_slice()),
            pointer: frame.pointer,
            active_window_title: frame.active_window_title,
            accessibility: frame.accessibility,
        }
    }
}

/// Coordinate space used for pointer actions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinateMode {
    #[default]
    Normalized1000,
    Normalized01,
    TargetPixels,
    ImagePixels,
    /// Physical pixels measured from the issued crop, not the full target.
    CropPixels,
    /// Keep an explicit screenshot guard, but address the full target.
    TargetNormalized1000,
    TargetNormalized01,
}

/// One target-local physical view per batch. The desktop driver adds the signed
/// display origin; the UU driver adds the stage offset to content-local points.
#[derive(Clone, Copy)]
pub struct ActionCoordinates {
    mode: CoordinateMode,
    view: divekit_contract::CoordMapper,
    content: Rect,
}

impl ActionCoordinates {
    pub fn new(
        mode: CoordinateMode,
        geometry: &TargetGeometry,
        transform: Option<&FrameTransform>,
    ) -> Result<Self, String> {
        let source = Rect {
            x: 0,
            y: 0,
            width: geometry.source_px.0,
            height: geometry.source_px.1,
        };
        let content = geometry.content_rect;
        let crop = transform.and_then(|tf| tf.crop_bounds);
        let roi = match mode {
            CoordinateMode::ImagePixels => crop.unwrap_or(source),
            CoordinateMode::CropPixels => {
                crop.ok_or("crop_pixels requires a cropped writer frame")?
            }
            CoordinateMode::Normalized01 | CoordinateMode::Normalized1000 => {
                crop.unwrap_or(content)
            }
            CoordinateMode::TargetPixels
            | CoordinateMode::TargetNormalized01
            | CoordinateMode::TargetNormalized1000 => content,
        };
        let delivered = transform.map_or(geometry.source_px, |tf| tf.delivered_px);
        let view = divekit_contract::CoordMapper::new(source, roi, delivered, None)
            .map_err(|e| e.to_string())?;
        Ok(Self {
            mode,
            view,
            content,
        })
    }

    pub fn point(&self, x: f64, y: f64) -> Result<(i32, i32), String> {
        let (px, py) = match self.mode {
            CoordinateMode::ImagePixels => self.view.image_pixel_to_physical(x, y),
            CoordinateMode::TargetPixels | CoordinateMode::CropPixels => {
                if !x.is_finite() || !y.is_finite() || x < 0. || y < 0. {
                    return Err(format!("invalid target pixels ({x}, {y})"));
                }
                self.view
                    .target_pixel_to_physical(x.round() as i32, y.round() as i32)
            }
            CoordinateMode::Normalized01 | CoordinateMode::TargetNormalized01 => {
                self.view.unit_to_physical(x, y)
            }
            CoordinateMode::Normalized1000 | CoordinateMode::TargetNormalized1000 => {
                self.view.norm1000_to_physical(x, y)
            }
        }
        .map_err(|e| e.to_string())?;
        if !self.content.contains(px, py) {
            return Err(format!(
                "point ({px}, {py}) outside active content {:?}",
                self.content
            ));
        }
        Ok((px, py))
    }

    pub fn for_steps(
        mode: CoordinateMode,
        geometry: &TargetGeometry,
        transform: Option<&FrameTransform>,
        steps: &[ActionStep],
    ) -> Result<Self, (&'static str, String)> {
        let needs_point = steps.iter().any(ActionStep::has_point);
        if needs_point
            && matches!(
                mode,
                CoordinateMode::ImagePixels | CoordinateMode::CropPixels
            )
            && transform.is_none()
        {
            return Err((
                "stale_observation",
                "image-space actions require a writer frame".into(),
            ));
        }
        let mode = if needs_point {
            mode
        } else {
            CoordinateMode::TargetPixels
        };
        Self::new(mode, geometry, transform).map_err(|message| ("invalid_coordinates", message))
    }

    fn map_step<'a>(
        &self,
        index: usize,
        step: &'a ActionStep,
    ) -> Result<Cow<'a, ActionStep>, (&'static str, String)> {
        step.validate_and_map(self)
            .map_err(|e| ("invalid_input", format!("step {index}: {e}")))
    }

    pub fn prepare_step<'a>(
        &self,
        kind: DeviceKind,
        index: usize,
        step: &'a ActionStep,
    ) -> Result<Cow<'a, ActionStep>, (&'static str, String)> {
        self.prepare_step_with_capabilities(kind, index, step, &CapabilityState::default())
    }

    pub fn prepare_step_with_capabilities<'a>(
        &self,
        kind: DeviceKind,
        index: usize,
        step: &'a ActionStep,
        caps: &CapabilityState,
    ) -> Result<Cow<'a, ActionStep>, (&'static str, String)> {
        let projected = self.map_step(index, step)?;
        step.check_device_support(kind, caps)?;
        Ok(projected)
    }
}

/// Identifies a Type step within a phone session using the action dedup key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PasteReference {
    pub owner_id: String,
    pub call_id: String,
    #[serde(default)]
    pub step_index: usize,
}

/// One deterministic micro-action step inside [`ActionEnvelope`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActionStep {
    /// An opaque host-issued object reference, not a cached screen position.
    ClickRef {
        ref_id: String,
        #[serde(default = "default_left_button")]
        button: MouseButton,
        #[serde(default = "default_click_count")]
        count: u8,
        #[serde(default)]
        modifiers: Vec<String>,
    },
    TypeRef {
        ref_id: String,
        text: String,
        #[serde(default)]
        submit: bool,
    },
    Click {
        x: f64,
        y: f64,
        #[serde(default = "default_left_button")]
        button: MouseButton,
        #[serde(default = "default_click_count")]
        count: u8,
        #[serde(default)]
        modifiers: Vec<String>,
    },
    Move {
        x: f64,
        y: f64,
    },
    MouseDown {
        #[serde(default)]
        x: Option<f64>,
        #[serde(default)]
        y: Option<f64>,
        #[serde(default = "default_left_button")]
        button: MouseButton,
    },
    MouseUp {
        #[serde(default)]
        x: Option<f64>,
        #[serde(default)]
        y: Option<f64>,
        #[serde(default = "default_left_button")]
        button: MouseButton,
    },
    Drag {
        #[serde(alias = "startX")]
        start_x: f64,
        #[serde(alias = "startY")]
        start_y: f64,
        #[serde(alias = "endX")]
        end_x: f64,
        #[serde(alias = "endY")]
        end_y: f64,
        #[serde(default = "default_left_button")]
        button: MouseButton,
        #[serde(default, alias = "durationMs")]
        duration_ms: Option<u64>,
        /// Explicit interpolation count, independent of duration and adapter defaults.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        steps: Option<u32>,
    },
    /// Omit both coordinates to scroll at the current pointer without moving it.
    Scroll {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        x: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        y: Option<f64>,
        #[serde(default, alias = "deltaX")]
        delta_x: f64,
        #[serde(default, alias = "deltaY")]
        delta_y: f64,
    },
    Type {
        text: String,
        #[serde(default)]
        submit: bool,
    },
    /// Independent receiver readback for a prior Android Type step (zero-based).
    ConfirmPaste {
        paste: PasteReference,
        consumed: bool,
    },
    Key {
        keys: Vec<String>,
    },
    KeyDown {
        key: String,
    },
    KeyUp {
        key: String,
    },
    HoldKey {
        key: String,
        #[serde(alias = "durationMs")]
        duration_ms: u64,
    },
    Wait {
        #[serde(alias = "durationMs")]
        duration_ms: u64,
    },
    ReleaseAll,
    /// Extended cross-device steps (Wave 1/2 adapters execute; local desktop reports unsupported).
    LongPress {
        x: f64,
        y: f64,
        #[serde(alias = "durationMs")]
        duration_ms: u64,
    },
    Wake,
    Sleep,
    Launch {
        value: String,
    },
    OpenUrl {
        value: String,
    },
    Shell {
        argv: Vec<String>,
        #[serde(default)]
        root: bool,
    },
}

impl ActionStep {
    pub fn ref_id(&self) -> Option<&str> {
        match self {
            Self::ClickRef { ref_id, .. } | Self::TypeRef { ref_id, .. } => Some(ref_id),
            _ => None,
        }
    }

    fn check_device_support(
        &self,
        kind: DeviceKind,
        caps: &CapabilityState,
    ) -> Result<(), (&'static str, String)> {
        use ActionStep::*;
        if self.ref_id().is_some() && !caps.semantic_refs() {
            return Err((
                "unsupported_step",
                "device adapter has no usable semantic resolver".into(),
            ));
        }
        if matches!(self, Click { count: 0, .. } | ClickRef { count: 0, .. })
            && kind != DeviceKind::LocalDisplay
        {
            return Err((
                "invalid_input",
                "remote click count must be positive".into(),
            ));
        }
        if kind == DeviceKind::V42Desktop && !caps.remote_batch() {
            match self {
                Click { modifiers, .. } if !modifiers.is_empty() => {
                    return Err((
                        "unsupported_modifier",
                        "V42 click modifiers not negotiated".into(),
                    ));
                }
                ClickRef { .. }
                | TypeRef { .. }
                | Move { .. }
                | Click { .. }
                | Drag { .. }
                | Scroll { .. }
                | Key { .. }
                | Type { .. }
                | Wait { .. }
                | ReleaseAll => {}
                _ => return Err(("unsupported_step", "V42 requires atomic actions".into())),
            }
        }
        Ok(())
    }

    pub fn has_point(&self) -> bool {
        matches!(
            self,
            Self::Move { .. }
                | Self::Click { .. }
                | Self::Scroll { x: Some(_), .. }
                | Self::Drag { .. }
                | Self::LongPress { .. }
                | Self::MouseDown { x: Some(_), .. }
                | Self::MouseUp { x: Some(_), .. }
        )
    }

    fn validate_and_map(&self, coords: &ActionCoordinates) -> Result<Cow<'_, Self>, String> {
        let map = |x: &mut f64, y: &mut f64| -> Result<(), String> {
            let (px, py) = coords.point(*x, *y)?;
            *x = f64::from(px - coords.content.x);
            *y = f64::from(py - coords.content.y);
            Ok(())
        };
        self.validate()?;
        if !self.has_point() {
            return Ok(Cow::Borrowed(self));
        }
        let mut mapped = self.clone();
        mapped.map_coordinates(map)?;
        Ok(Cow::Owned(mapped))
    }

    fn validate(&self) -> Result<(), String> {
        match self {
            Self::ClickRef { ref_id, .. } | Self::TypeRef { ref_id, .. }
                if ref_id.trim().is_empty() =>
            {
                return Err("empty ref_id".into());
            }
            Self::Click { modifiers, .. } | Self::ClickRef { modifiers, .. }
                if modifiers.iter().any(|key| key.trim().is_empty()) =>
            {
                return Err("empty click modifier".into());
            }
            Self::Scroll {
                delta_x, delta_y, ..
            } if !delta_x.is_finite() || !delta_y.is_finite() => {
                return Err("non-finite scroll delta".into());
            }
            Self::Key { keys } if keys.is_empty() || keys.iter().any(|k| k.trim().is_empty()) => {
                return Err("empty key or chord".into());
            }
            Self::KeyDown { key } | Self::KeyUp { key } | Self::HoldKey { key, .. }
                if key.trim().is_empty() =>
            {
                return Err("empty key".into());
            }
            Self::Launch { value } | Self::OpenUrl { value } if value.trim().is_empty() => {
                return Err("empty application or URL".into());
            }
            Self::Shell { argv, .. } if argv.first().is_none_or(|arg| arg.trim().is_empty()) => {
                return Err("empty shell command".into());
            }
            Self::Scroll { x, y, .. }
            | Self::MouseDown { x, y, .. }
            | Self::MouseUp { x, y, .. }
                if x.is_some() != y.is_some() =>
            {
                return Err("pointer coordinates require both x and y".into());
            }
            _ => {}
        }
        Ok(())
    }

    fn map_coordinates(
        &mut self,
        map: impl Fn(&mut f64, &mut f64) -> Result<(), String>,
    ) -> Result<(), String> {
        match self {
            Self::Click { x, y, .. }
            | Self::Move { x, y }
            | Self::Scroll {
                x: Some(x),
                y: Some(y),
                ..
            }
            | Self::LongPress { x, y, .. }
            | Self::MouseDown {
                x: Some(x),
                y: Some(y),
                ..
            }
            | Self::MouseUp {
                x: Some(x),
                y: Some(y),
                ..
            } => map(x, y)?,
            Self::Drag {
                start_x,
                start_y,
                end_x,
                end_y,
                ..
            } => {
                map(start_x, start_y)?;
                map(end_x, end_y)?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn default_click_count() -> u8 {
    1
}

fn default_left_button() -> MouseButton {
    MouseButton::Left
}

/// Envelope for executing micro-actions on a bound target.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionEnvelope {
    pub binding: Binding,
    pub lease_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<u64>,
    pub owner_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frame_ref: Option<FrameRef>,
    pub call_id: String,
    #[serde(default)]
    pub coordinate_mode: CoordinateMode,
    pub steps: Vec<ActionStep>,
    #[serde(default = "default_true")]
    pub observe_after: bool,
    /// None follows the target policy. Explicit false yields even with last-actor-wins.
    #[serde(default, alias = "override_soft_takeover")]
    pub override_human_takeover: Option<bool>,
}

impl ActionEnvelope {
    /// Validate before acquiring a lease. Adapters receive the caller's original coordinate space.
    pub(crate) fn preflight(
        &self,
        caps: &CapabilityState,
        kind: Option<DeviceKind>,
        geometry: &TargetGeometry,
    ) -> Result<Vec<ActionStep>, (&'static str, String)> {
        if self
            .steps
            .iter()
            .any(|s| !matches!(s, ActionStep::Wait { .. } | ActionStep::ReleaseAll))
        {
            for cap in ["input", "act"] {
                if let Some(reason) = caps.blocked_by.get(cap) {
                    let code = match reason.as_str() {
                        "window_observe_only" => "window_observe_only",
                        "dry_run_mode" => "dry_run_mode",
                        "guide_mode" => "guide_mode",
                        "step_confirm_requires_approval" => "step_confirm_requires_approval",
                        _ => "unsupported_capability",
                    };
                    return Err((code, reason.clone()));
                }
            }
            let is_write = |s: &String| matches!(s.as_str(), "input" | "act");
            if (!caps.supported.is_empty() || !caps.usable.is_empty())
                && !caps.usable.iter().any(is_write)
            {
                return Err((
                    "unsupported_capability",
                    "input is not currently usable".into(),
                ));
            }
        }
        for step in &self.steps {
            if let ActionStep::Shell { .. } = step
                && (caps.blocked_by.contains_key("shell")
                    || !caps.usable.iter().any(|s| s == "shell"))
            {
                return Err((
                    "unsupported_capability",
                    "shell is not currently usable".into(),
                ));
            }
            if let ActionStep::Type { text, .. } | ActionStep::TypeRef { text, .. } = step
                && !text.is_ascii()
                && let Some(reason) = caps.blocked_by.get("text_unicode")
            {
                return Err(("unicode_input_unsupported", reason.clone()));
            }
            if let ActionStep::ConfirmPaste { paste, .. } = step
                && paste.owner_id == self.owner_id
                && paste.call_id == self.call_id
            {
                return Err((
                    "stale_paste",
                    "confirmation must reference a prior paste".into(),
                ));
            }
        }
        if let Some(kind) = kind
            && caps.remote_batch()
        {
            for (index, step) in self.steps.iter().enumerate() {
                step.validate()
                    .map_err(|msg| ("invalid_input", format!("step {index}: {msg}")))?;
                step.check_device_support(kind, caps)?;
            }
            // The target owns the shot transform and resolves semantic refs at write time.
            return Ok(Vec::new());
        }
        let tf = self.frame_ref.as_ref().map(|f| &f.transform);
        let coords = ActionCoordinates::for_steps(self.coordinate_mode, geometry, tf, &self.steps)?;
        let mut native = Vec::new();
        for (index, step) in self.steps.iter().enumerate() {
            if let Some(kind) = kind {
                coords.prepare_step_with_capabilities(kind, index, step, caps)?;
            } else {
                native.push(coords.map_step(index, step)?.into_owned());
            }
        }
        Ok(native)
    }
}

fn default_true() -> bool {
    true
}

/// Exact delivery semantics distinguishing pre-dispatch refusal, accepted,
/// verified execution, and post-dispatch uncertainty (never auto-replayed).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    NotDispatched,
    Accepted,
    ExecutedWithEvidence,
    Unknown,
}

/// Receipt returned by `DeviceRuntime::act`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionReceipt {
    pub call_id: String,
    /// A clipboard restore actually pending for this action, including on partial delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paste: Option<PasteReference>,
    pub delivery_status: DeliveryStatus,
    pub outcome: String,
    pub completed_steps: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_unknown_step: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_ref: Option<FrameRef>,
    pub deduplicated: bool,
    /// Diagnostic reason when `observe_after = true` failed or returned a stale pre-action frame (F4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe_after_error: Option<String>,
    /// Diagnostic reason when ephemeral post-action held-input release failed on a live session (H3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup_unconfirmed: Option<String>,
}

/// Structured machine-readable error surface for `divekit-devices`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum DeviceError {
    #[error("protocol version mismatch: client={client_version}, server={server_version}")]
    ProtocolVersionMismatch {
        client_version: u32,
        server_version: u32,
    },
    #[error("missing capability: {capability}")]
    UnsupportedCapability { capability: String },
    #[error("target not found: {target}")]
    TargetNotFound { target: String },
    #[error("invalid request: {message}")]
    InvalidRequest { message: String },
    #[error("duplicate call_id '{call_id}' with mismatched payload")]
    CallIdPayloadMismatch { call_id: String },
    #[error("stale observation: {reason}")]
    StaleObservation { reason: String },
    #[error("epoch revoked (expected >= {current_epoch}, got {supplied_epoch})")]
    EpochRevoked {
        current_epoch: u64,
        supplied_epoch: u64,
    },
    #[error("human takeover active on {domain}: {reason}")]
    HumanTakeoverActive { domain: String, reason: String },
    #[error("emergency stop is latched (epoch {epoch})")]
    EmergencyStopLatched { epoch: u64 },
    #[error("resource busy: {detail}")]
    ResourceBusy { detail: String },
    #[error("not permitted: {reason}")]
    NotPermitted { reason: String },
    #[error("target unavailable ({target}): {reason}")]
    TargetUnavailable { target: String, reason: String },
    #[error("uipi elevated window blocked: {detail}")]
    UipiElevatedWindow { detail: String },
    #[error("operation cancelled: {reason}")]
    Cancelled { reason: String },
    #[error("persistence rejected: {reason}")]
    PersistenceRejected { reason: String },
    #[error("transport failed before dispatch: {message}")]
    TransportBeforeDispatch { message: String },
    #[error("delivery unknown after write send: {message}")]
    DeliveryUnknownAfterSend { message: String },
    #[error("adapter failure: {message}")]
    AdapterFailure { message: String },
}

impl DeviceError {
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::ProtocolVersionMismatch { .. } => "protocol_version_mismatch",
            Self::UnsupportedCapability { .. } => "unsupported_capability",
            Self::TargetNotFound { .. } => "target_not_found",
            Self::InvalidRequest { .. } => "invalid_request",
            Self::CallIdPayloadMismatch { .. } => "call_id_payload_mismatch",
            Self::StaleObservation { .. } => "stale_observation",
            Self::EpochRevoked { .. } => "epoch_revoked",
            Self::HumanTakeoverActive { .. } => "human_takeover_active",
            Self::EmergencyStopLatched { .. } => "emergency_stop_latched",
            Self::ResourceBusy { .. } => "resource_busy",
            Self::NotPermitted { .. } => "not_permitted",
            Self::TargetUnavailable { .. } => "target_unavailable",
            Self::UipiElevatedWindow { .. } => "uipi_elevated_window",
            Self::Cancelled { .. } => "cancelled",
            Self::PersistenceRejected { .. } => "persistence_rejected",
            Self::TransportBeforeDispatch { .. } => "transport_before_dispatch",
            Self::DeliveryUnknownAfterSend { .. } => "delivery_unknown_after_send",
            Self::AdapterFailure { .. } => "adapter_failure",
        }
    }
}

impl From<ArbiterError> for DeviceError {
    fn from(err: ArbiterError) -> Self {
        match err {
            ArbiterError::EmergencyStopLatched { epoch } => Self::EmergencyStopLatched { epoch },
            ArbiterError::EpochRevoked {
                current_epoch,
                supplied_epoch,
            } => Self::EpochRevoked {
                current_epoch,
                supplied_epoch,
            },
            ArbiterError::HumanTakeoverActive { domain, reason } => {
                Self::HumanTakeoverActive { domain, reason }
            }
            ArbiterError::NotPermitted { reason } => Self::NotPermitted { reason },
        }
    }
}

impl From<divekit_screen_wire::StreamFrameError> for DeviceError {
    fn from(err: divekit_screen_wire::StreamFrameError) -> Self {
        Self::InvalidRequest {
            message: err.to_string(),
        }
    }
}

pub use divekit_contract::now_unix_ms;

#[test]
fn fusion_remote_refs_require_a_usable_resolver_and_write_permission() {
    let env = ActionEnvelope {
        binding: Binding {
            runtime_instance: uuid::Uuid::nil(),
            key: "v42:a:desktop".into(),
            connection_generation: 1,
            geometry_rev: 1,
        },
        lease_epoch: 1,
        lease_id: None,
        owner_id: "a".into(),
        frame_ref: None,
        call_id: "click-type".into(),
        coordinate_mode: CoordinateMode::ImagePixels,
        steps: serde_json::from_value(serde_json::json!([
            {"kind":"click_ref", "ref_id":"opaque:2"},
            {"kind":"type_ref", "ref_id":"opaque:1", "text":"字"}
        ]))
        .unwrap(),
        observe_after: false,
        override_human_takeover: None,
    };
    let geometry = TargetGeometry {
        rev: 1,
        source_px: (10, 20),
        logical_px: (10, 20),
        origin_px: (0, 0),
        crop: None,
        content_rect: Rect {
            x: 0,
            y: 0,
            width: 10,
            height: 20,
        },
        rotation: 0,
        dpi: 96.,
        display_id: None,
    };
    let run = |caps: &CapabilityState| env.preflight(caps, Some(DeviceKind::V42Desktop), &geometry);
    let mut caps = CapabilityState {
        supported: vec!["semantic_refs".into()],
        usable: vec!["act".into()],
        ..Default::default()
    };
    assert_eq!(run(&caps).unwrap_err().0, "unsupported_step");
    caps.usable.push("semantic_refs".into());
    assert!(run(&caps).unwrap().is_empty()); // Device receives original, unprojected envelope.
    caps.blocked_by
        .insert("semantic_refs".into(), "unavailable".into());
    assert_eq!(run(&caps).unwrap_err().0, "unsupported_step");
    caps.blocked_by.clear();
    caps.usable.remove(0);
    assert_eq!(run(&caps).unwrap_err().0, "unsupported_capability");
}
