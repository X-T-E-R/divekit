//! Shared input feedback, cursor and media configuration.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub use crate::settings::{
    ConfigLayer, MAX_FIXED_REFRESH_HZ, MIN_FIXED_REFRESH_HZ, MediaTransformConfig,
    MediaTransformOverrides, RefreshMode, ResolvedConfig,
};

/// Bounds for keystroke/input bubble hold duration in milliseconds (`1.0..=6.0 s`).
pub const MIN_FEEDBACK_HOLD_MS: u32 = 1_000;
pub const MAX_FEEDBACK_HOLD_MS: u32 = 6_000;

/// Bounds for feedback bubble fade-out duration in milliseconds.
pub const MIN_FEEDBACK_FADE_MS: u32 = 100;
pub const MAX_FEEDBACK_FADE_MS: u32 = 1_500;

/// Maximum unmasked feedback text preview length.
pub const MAX_TEXT_PREVIEW_CHARS: usize = 28;

/// Normalized axis-aligned rectangle in `[0.0, 1.0]` screen space.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct NormRect {
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

/// 14 semantic cursor shapes (aligned with `donors/cua/cursor-overlay` presence cursors).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorSemantic {
    #[default]
    Arrow,
    Pointer,
    IBeam,
    Wait,
    Grab,
    Grabbing,
    Crosshair,
    Move,
    ResizeNs,
    ResizeEw,
    ResizeNesw,
    ResizeNwse,
    NotAllowed,
    Zoom,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PointerButtonPhase {
    Down,
    Up,
    Click,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DragPhase {
    Start,
    Move,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObserveKind {
    Frame,
    Zoom,
    Inspect,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverlaySessionState {
    #[default]
    Idle,
    Working,
    Confirming,
    Takeover,
    Stopped,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeystrokeMode {
    HotkeysOnly,
    #[default]
    AllKeys,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeystrokeAnimation {
    None,
    Fade,
    Zoom,
    #[default]
    Float,
    Slide,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorStyle {
    #[default]
    SkydiveDart,
    CuaCyan,
    RippleOnly,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FeedbackAnchor {
    TopLeft,
    TopCenter,
    TopRight,
    BottomLeft,
    BottomCenter,
    #[default]
    BottomRight,
    FollowCursor,
    Custom,
}

/// Full runtime input visualization configuration (12 independent toggles +
/// tunable parameters, zero hardcoded unchangeable visual constants).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct InputFeedbackConfig {
    // --- 12 independent feedback toggles ---
    pub pointer_cursor: bool,
    pub pointer_trail: bool,
    pub pointer_clicks: bool,
    pub pointer_drag: bool,
    pub pointer_scroll: bool,
    pub keystrokes: bool,
    pub text_input: bool,
    pub mask_sensitive_text: bool,
    pub wait_and_observe: bool,
    pub browser_steps: bool,
    pub annotations: bool,
    pub edge_glow: bool,

    // --- Tunable visual & timing parameters ---
    pub cursor_style: CursorStyle,
    pub cursor_size_px: u16,
    pub trail_lifetime_ms: u32,
    pub keystroke_mode: KeystrokeMode,
    pub keystroke_animation: KeystrokeAnimation,
    /// Hold time for keystroke/input bubbles in milliseconds (`1000..=6000`).
    pub hold_ms: u32,
    pub fade_ms: u32,
    pub max_visible_pills: u8,
    pub anchor: FeedbackAnchor,
    pub offset_x_px: i32,
    pub offset_y_px: i32,
    pub scale: f32,
    pub ink_speed_multiplier: f32,
    pub edge_glow_px: u16,
    pub refresh_mode: RefreshMode,
    /// Show feedback in place: no trails, and nothing slides, grows or springs.
    /// Fading out stays.
    pub reduced_motion: bool,
    /// Process / application names where keystroke & text bubbles stay muted.
    pub muted_apps: Vec<String>,
    /// Optional per-channel or per-scene overrides (`skydive`, `byok`, `ego`, etc.).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scene_overrides: BTreeMap<String, InputFeedbackOverrides>,
}

impl Default for InputFeedbackConfig {
    fn default() -> Self {
        Self {
            pointer_cursor: true,
            pointer_trail: true,
            pointer_clicks: true,
            pointer_drag: true,
            pointer_scroll: true,
            keystrokes: true,
            text_input: true,
            mask_sensitive_text: false,
            wait_and_observe: true,
            browser_steps: true,
            annotations: true,
            edge_glow: false,
            cursor_style: CursorStyle::SkydiveDart,
            cursor_size_px: 24,
            trail_lifetime_ms: 340,
            keystroke_mode: KeystrokeMode::AllKeys,
            keystroke_animation: KeystrokeAnimation::Float,
            hold_ms: 2_500,
            fade_ms: 350,
            max_visible_pills: 1,
            anchor: FeedbackAnchor::BottomCenter,
            offset_x_px: 24,
            offset_y_px: 24,
            scale: 1.0,
            ink_speed_multiplier: 1.0,
            edge_glow_px: 3,
            refresh_mode: RefreshMode::Auto,
            reduced_motion: false,
            muted_apps: vec![
                "1Password".to_owned(),
                "Bitwarden".to_owned(),
                "KeePassXC".to_owned(),
            ],
            scene_overrides: BTreeMap::new(),
        }
    }
}

impl InputFeedbackConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.refresh_mode.validate()?;
        if !self.scale.is_finite() || self.scale < 0.0 {
            return Err("scale must be a finite non-negative number (0 for auto)".into());
        }
        if !self.ink_speed_multiplier.is_finite() || self.ink_speed_multiplier < 0.0 {
            return Err(
                "ink_speed_multiplier must be a finite non-negative number (0 for auto)".into(),
            );
        }
        for app in &self.muted_apps {
            if app.contains(['\0', '\r', '\n']) {
                return Err("muted_apps contains invalid control characters".into());
            }
        }
        for (scene, patch) in &self.scene_overrides {
            if scene.trim().is_empty() {
                return Err("scene_overrides key must not be empty".into());
            }
            patch.validate()?;
        }
        Ok(())
    }

    /// Return whether an app name matches the sensitive mute list (case-insensitive,
    /// normalizing optional `.exe` / `.app` filename suffixes so Windows process names
    /// like `1Password.exe` match default entries like `1Password`).
    #[must_use]
    pub fn is_app_muted(&self, app_name: Option<&str>) -> bool {
        fn normalize_app_token(raw: &str) -> &str {
            let trimmed = raw.trim();
            let base = trimmed
                .rsplit(['\\', '/'])
                .next()
                .unwrap_or(trimmed);
            for suffix in [".exe", ".app"] {
                if base.len() > suffix.len() {
                    let split = base.len() - suffix.len();
                    if base.is_char_boundary(split) && base[split..].eq_ignore_ascii_case(suffix) {
                        return &base[..split];
                    }
                }
            }
            base
        }
        let Some(name) = app_name.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        let norm_name = normalize_app_token(name);
        self.muted_apps.iter().any(|muted| {
            muted.eq_ignore_ascii_case(name)
                || normalize_app_token(muted).eq_ignore_ascii_case(norm_name)
        })
    }

    /// Apply a partial override patch onto a cloned config.
    #[must_use]
    pub fn apply_overrides(&self, patch: &InputFeedbackOverrides) -> Self {
        let mut out = self.clone();
        if let Some(v) = patch.pointer_cursor {
            out.pointer_cursor = v;
        }
        if let Some(v) = patch.pointer_trail {
            out.pointer_trail = v;
        }
        if let Some(v) = patch.pointer_clicks {
            out.pointer_clicks = v;
        }
        if let Some(v) = patch.pointer_drag {
            out.pointer_drag = v;
        }
        if let Some(v) = patch.pointer_scroll {
            out.pointer_scroll = v;
        }
        if let Some(v) = patch.keystrokes {
            out.keystrokes = v;
        }
        if let Some(v) = patch.text_input {
            out.text_input = v;
        }
        if let Some(v) = patch.mask_sensitive_text {
            out.mask_sensitive_text = v;
        }
        if let Some(v) = patch.wait_and_observe {
            out.wait_and_observe = v;
        }
        if let Some(v) = patch.browser_steps {
            out.browser_steps = v;
        }
        if let Some(v) = patch.annotations {
            out.annotations = v;
        }
        if let Some(v) = patch.edge_glow {
            out.edge_glow = v;
        }
        if let Some(v) = patch.cursor_style {
            out.cursor_style = v;
        }
        if let Some(v) = patch.cursor_size_px {
            out.cursor_size_px = v;
        }
        if let Some(v) = patch.trail_lifetime_ms {
            out.trail_lifetime_ms = v;
        }
        if let Some(v) = patch.keystroke_mode {
            out.keystroke_mode = v;
        }
        if let Some(v) = patch.keystroke_animation {
            out.keystroke_animation = v;
        }
        if let Some(v) = patch.hold_ms {
            out.hold_ms = v;
        }
        if let Some(v) = patch.fade_ms {
            out.fade_ms = v;
        }
        if let Some(v) = patch.max_visible_pills {
            out.max_visible_pills = v;
        }
        if let Some(v) = patch.anchor {
            out.anchor = v;
        }
        if let Some(v) = patch.offset_x_px {
            out.offset_x_px = v;
        }
        if let Some(v) = patch.offset_y_px {
            out.offset_y_px = v;
        }
        if let Some(v) = patch.scale {
            out.scale = v;
        }
        if let Some(v) = patch.ink_speed_multiplier {
            out.ink_speed_multiplier = v;
        }
        if let Some(v) = patch.edge_glow_px {
            out.edge_glow_px = v;
        }
        if let Some(v) = patch.refresh_mode {
            out.refresh_mode = v;
        }
        if let Some(ref v) = patch.muted_apps {
            out.muted_apps = v.clone();
        }
        out
    }
}

/// Partial `Option<T>` override layer for [`InputFeedbackConfig`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct InputFeedbackOverrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer_cursor: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer_trail: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer_clicks: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer_drag: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer_scroll: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keystrokes: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text_input: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mask_sensitive_text: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_and_observe: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub browser_steps: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub annotations: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edge_glow: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_style: Option<CursorStyle>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_size_px: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trail_lifetime_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keystroke_mode: Option<KeystrokeMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keystroke_animation: Option<KeystrokeAnimation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hold_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fade_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_visible_pills: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anchor: Option<FeedbackAnchor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset_x_px: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset_y_px: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scale: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ink_speed_multiplier: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edge_glow_px: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_mode: Option<RefreshMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub muted_apps: Option<Vec<String>>,
}

impl InputFeedbackOverrides {
    pub fn validate(&self) -> Result<(), String> {
        InputFeedbackConfig::default()
            .apply_overrides(self)
            .validate()
    }
}

/// 4-layer configuration resolver (`Default -> Global -> Channel/Scene -> Per-Request`).
///
/// Media resolution delegates directly to [`crate::settings::ConfigResolver::resolve_media_transform`]
/// so the workspace maintains one canonical resolver implementation.
pub struct LayeredConfigResolver;

impl LayeredConfigResolver {
    /// Resolve [`InputFeedbackConfig`] across Defaults -> Global -> named scene -> per-request patch.
    #[must_use]
    pub fn resolve_feedback(
        global: &InputFeedbackConfig,
        scene: Option<&str>,
        request: Option<&InputFeedbackOverrides>,
    ) -> ResolvedConfig<InputFeedbackConfig> {
        let defaults = InputFeedbackConfig::default();
        let mut provenance = BTreeMap::new();
        let mut mark = |key: &str, changed: bool, layer: ConfigLayer| {
            if changed {
                provenance.insert(key.to_owned(), layer);
            } else {
                provenance.entry(key.to_owned()).or_insert(ConfigLayer::Default);
            }
        };

        mark("hold_ms", global.hold_ms != defaults.hold_ms, ConfigLayer::Global);
        mark("fade_ms", global.fade_ms != defaults.fade_ms, ConfigLayer::Global);
        mark("scale", (global.scale - defaults.scale).abs() > f32::EPSILON, ConfigLayer::Global);
        mark("cursor_size_px", global.cursor_size_px != defaults.cursor_size_px, ConfigLayer::Global);
        mark("trail_lifetime_ms", global.trail_lifetime_ms != defaults.trail_lifetime_ms, ConfigLayer::Global);
        mark("ink_speed_multiplier", (global.ink_speed_multiplier - defaults.ink_speed_multiplier).abs() > f32::EPSILON, ConfigLayer::Global);
        mark("edge_glow_px", global.edge_glow_px != defaults.edge_glow_px, ConfigLayer::Global);
        mark("refresh_mode", global.refresh_mode != defaults.refresh_mode, ConfigLayer::Global);
        mark("reduced_motion", global.reduced_motion != defaults.reduced_motion, ConfigLayer::Global);
        mark("anchor", global.anchor != defaults.anchor, ConfigLayer::Global);
        mark("keystroke_mode", global.keystroke_mode != defaults.keystroke_mode, ConfigLayer::Global);
        mark("keystroke_animation", global.keystroke_animation != defaults.keystroke_animation, ConfigLayer::Global);

        let mut effective = global.clone();
        if let Some(scene_patch) = scene.and_then(|name| global.scene_overrides.get(name)) {
            effective = effective.apply_overrides(scene_patch);
            Self::record_feedback_patch(&mut provenance, scene_patch, ConfigLayer::Channel);
        }
        if let Some(req_patch) = request {
            effective = effective.apply_overrides(req_patch);
            Self::record_feedback_patch(&mut provenance, req_patch, ConfigLayer::Request);
        }
        ResolvedConfig {
            effective,
            provenance,
        }
    }

    fn record_feedback_patch(
        provenance: &mut BTreeMap<String, ConfigLayer>,
        patch: &InputFeedbackOverrides,
        layer: ConfigLayer,
    ) {
        if patch.hold_ms.is_some() {
            provenance.insert("hold_ms".into(), layer);
        }
        if patch.fade_ms.is_some() {
            provenance.insert("fade_ms".into(), layer);
        }
        if patch.scale.is_some() {
            provenance.insert("scale".into(), layer);
        }
        if patch.cursor_size_px.is_some() {
            provenance.insert("cursor_size_px".into(), layer);
        }
        if patch.trail_lifetime_ms.is_some() {
            provenance.insert("trail_lifetime_ms".into(), layer);
        }
        if patch.ink_speed_multiplier.is_some() {
            provenance.insert("ink_speed_multiplier".into(), layer);
        }
        if patch.edge_glow_px.is_some() {
            provenance.insert("edge_glow_px".into(), layer);
        }
        if patch.refresh_mode.is_some() {
            provenance.insert("refresh_mode".into(), layer);
        }
        if patch.anchor.is_some() {
            provenance.insert("anchor".into(), layer);
        }
        if patch.keystroke_mode.is_some() {
            provenance.insert("keystroke_mode".into(), layer);
        }
        if patch.keystroke_animation.is_some() {
            provenance.insert("keystroke_animation".into(), layer);
        }
    }

    /// Resolve [`MediaTransformConfig`] across Defaults -> Global -> named channel -> per-request patch.
    #[must_use]
    pub fn resolve_media(
        global: &MediaTransformConfig,
        channel: Option<&str>,
        request: Option<&MediaTransformOverrides>,
    ) -> ResolvedConfig<MediaTransformConfig> {
        crate::settings::ConfigResolver::resolve_media_transform(global, channel, request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layered_feedback_resolver_merges_all_four_layers_with_provenance() {
        let mut global = InputFeedbackConfig::default();
        global.hold_ms = 3_200;
        global.scene_overrides.insert(
            "skydive".into(),
            InputFeedbackOverrides {
                hold_ms: Some(4_000),
                refresh_mode: Some(RefreshMode::Fixed { hz: 90 }),
                ..Default::default()
            },
        );
        let req = InputFeedbackOverrides {
            hold_ms: Some(1_500),
            scale: Some(1.25),
            ..Default::default()
        };

        let resolved = LayeredConfigResolver::resolve_feedback(&global, Some("skydive"), Some(&req));
        assert_eq!(resolved.effective.hold_ms, 1_500);
        assert_eq!(resolved.effective.refresh_mode, RefreshMode::Fixed { hz: 90 });
        assert!((resolved.effective.scale - 1.25).abs() < f32::EPSILON);
        assert_eq!(resolved.provenance.get("hold_ms"), Some(&ConfigLayer::Request));
        assert_eq!(resolved.provenance.get("refresh_mode"), Some(&ConfigLayer::Channel));
        assert_eq!(resolved.provenance.get("fade_ms"), Some(&ConfigLayer::Default));
    }

    #[test]
    fn layered_media_resolver_merges_and_clears_optional_bounds() {
        let mut global = MediaTransformConfig::default();
        global.max_edge_px = 1600;
        global.max_width = Some(1440);
        global.channel_overrides.insert(
            "ego".into(),
            MediaTransformOverrides {
                max_width: Some(None), // Explicitly clear back to auto
                jpeg_quality: Some(90),
                target_fps: Some(Some(30)),
                ..Default::default()
            },
        );
        let req = MediaTransformOverrides {
            jpeg_quality: Some(75),
            ..Default::default()
        };

        let resolved = LayeredConfigResolver::resolve_media(&global, Some("ego"), Some(&req));
        assert_eq!(resolved.effective.max_edge_px, 1600);
        assert_eq!(resolved.effective.max_width, None);
        assert_eq!(resolved.effective.jpeg_quality, 75);
        assert_eq!(resolved.effective.target_fps, Some(30));
        assert_eq!(resolved.provenance.get("max_edge_px"), Some(&ConfigLayer::Global));
        assert_eq!(resolved.provenance.get("max_width"), Some(&ConfigLayer::Channel));
        assert_eq!(resolved.provenance.get("jpeg_quality"), Some(&ConfigLayer::Request));
    }

    #[test]
    fn reduced_motion_is_off_unless_the_stored_settings_say_so() {
        let old: InputFeedbackConfig = serde_json::from_str(r#"{"pointer_trail": true}"#).unwrap();
        assert!(!old.reduced_motion);
        let mut chosen = old;
        chosen.reduced_motion = true;
        let stored = serde_json::to_string(&chosen).unwrap();
        assert_eq!(serde_json::from_str::<InputFeedbackConfig>(&stored).unwrap(), chosen);
    }

    #[test]
    fn refresh_mode_defaults_to_auto_and_validates_bounds() {
        assert_eq!(InputFeedbackConfig::default().refresh_mode, RefreshMode::Auto);
        assert!(RefreshMode::Fixed { hz: 60 }.validate().is_ok());
        assert!(RefreshMode::Fixed { hz: 0 }.validate().is_ok(), "0 means auto");
        assert!(RefreshMode::Fixed { hz: 1 }.validate().is_ok());
        assert!(RefreshMode::Fixed { hz: 1000 }.validate().is_ok());
        assert!(RefreshMode::Fixed { hz: 1001 }.validate().is_ok());

        let mut wide = InputFeedbackConfig::default();
        wide.hold_ms = 10;
        wide.fade_ms = 5;
        wide.cursor_size_px = 0;
        wide.trail_lifetime_ms = 1;
        wide.max_visible_pills = 0;
        wide.scale = 4.5;
        wide.ink_speed_multiplier = 16.0;
        wide.edge_glow_px = 500;
        assert!(wide.validate().is_ok(), "wide/zero input feedback params must pass");

        let mut nan_scale = InputFeedbackConfig::default();
        nan_scale.scale = f32::NAN;
        assert!(nan_scale.validate().is_err(), "NaN scale must still be rejected");

        let mut neg_speed = InputFeedbackConfig::default();
        neg_speed.ink_speed_multiplier = -0.1;
        assert!(neg_speed.validate().is_err(), "negative ink_speed must still be rejected");
    }

    #[test]
    fn r2_h01_is_app_muted_handles_cjk_entries_and_exe_app_suffixes_without_panic() {
        let mut cfg = InputFeedbackConfig::default();
        cfg.muted_apps.push("微信".into());
        assert!(cfg.validate().is_ok());
        // Querying an unmatched ASCII app while "微信" (6 UTF-8 bytes) is in muted_apps must NEVER panic!
        assert!(!cfg.is_app_muted(Some("notepad.exe")));
        assert!(cfg.is_app_muted(Some("微信")));
        assert!(cfg.is_app_muted(Some("微信.exe")));
        assert!(cfg.is_app_muted(Some(r"C:\Program Files\WeChat\微信.EXE")));
        assert!(cfg.is_app_muted(Some("1password.ExE")));
        assert!(cfg.is_app_muted(Some("1PASSWORD.aPp")));
        assert!(cfg.is_app_muted(Some("C:/dir/1password.EXE")));
    }
}

/// Text-free projection of a confirmed write. Points are source pixels,
/// independent of ROI, preview scale or virtual desktop origin.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActionTraceStep {
    Move { point: (i32, i32) },
    Click { point: (i32, i32) },
    Drag { from: (i32, i32), to: (i32, i32) },
    Scroll { point: (i32, i32) },
    Down { point: Option<(i32, i32)> },
    Up { point: Option<(i32, i32)> },
    LongPress { point: (i32, i32) },
    Keyboard,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ActionTraceEvent<B> {
    pub binding: B,
    pub actor: crate::ActorOrigin,
    pub at_ms: u64,
    pub steps: Vec<ActionTraceStep>,
    /// Never include arbitrary backend diagnostics or typed content in a trace.
    pub cleanup_unconfirmed: bool,
}
