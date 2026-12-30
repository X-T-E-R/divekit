//! JSON response boundary for the negotiated `desktop control` operations.
use divekit_contract::Rect;
use serde::Deserialize;
use serde_json::{Map, Value};

pub(super) fn fields(op: &str) -> Option<&'static [&'static str]> {
    Some(match op {
        "act" => &[
            "steps",
            "coord_mode",
            "shot_id",
            "target_generation",
            "call_id",
            "context_id",
            "observe_after",
            "observe_options",
            "override_soft_yield",
        ],
        "observe" => &[
            "context_id",
            "include_image",
            "include_a11y",
            "format",
            "jpeg_quality",
            "roi",
            "roi_coord_mode",
            "max_long_edge",
            "overlay",
            "a11y_max_depth",
            "a11y_unlimited_depth",
            "a11y_max_nodes",
            "a11y_unlimited_nodes",
            "a11y_timeout_ms",
            "register_shot",
        ],
        "control_state" => &["context_id"],
        "handoff" => &["action", "soft_yield_ms", "reason"],
        _ => return None,
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Owner {
    None,
    Agent,
    RemoteHuman,
    LocalHuman,
    Emergency,
}

#[derive(Debug, Deserialize)]
pub struct ControlState {
    pub owner_kind: Owner,
    pub owner_id: Option<String>,
    pub epoch: u64,
    pub manual_lock: bool,
    pub active_gesture: bool,
    pub soft_yield_remaining_ms: u64,
    pub soft_yield_window_ms: u64,
    pub physical_watch_active: bool,
    pub emergency_cooldown_remaining_ms: u64,
}

#[derive(Debug, Deserialize)]
pub struct Handoff {
    pub revoked_owners: Vec<String>,
    pub control_state: ControlState,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    Display,
    Window,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Window {
    Win32Hwnd { hwnd: isize },
    MacCgWindow { window_id: u32 },
    X11Window { xid: u32 },
    WaylandToplevel { id: String },
}

#[derive(Debug, Deserialize)]
pub struct Geometry {
    pub kind: Target,
    pub display_id: Option<u32>,
    pub window_id: Option<u32>,
    pub window_key: Option<Window>,
    pub pid: Option<u32>,
    pub origin_x: i32,
    pub origin_y: i32,
    pub width: u32,
    pub height: u32,
    pub scale_percent: u16,
    pub rotation_deg: u16,
    pub content_rect: Option<Rect>,
    pub crop_bounds: Option<Rect>,
    pub delivered_width: Option<u32>,
    pub delivered_height: Option<u32>,
    pub source_kind: Option<String>,
    pub occluded: bool,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Png,
    Jpeg,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefEvidence {
    Retained,
    ProofOnly,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordSpace {
    TargetPixels,
    ImagePixels,
    CropPixels,
    #[serde(rename = "target_normalized_1000")]
    TargetNormalized1000,
    #[serde(rename = "roi_normalized_1000")]
    RoiNormalized1000,
}

#[derive(Debug, Deserialize)]
pub struct Node {
    pub ref_id: String,
    pub parent_index: Option<u32>,
    pub role: String,
    pub name: Option<String>,
    pub bounds: Option<Rect>,
    pub enabled: bool,
    pub focused: bool,
    pub evidence: RefEvidence,
}

#[derive(Debug, Deserialize)]
pub struct Tree {
    pub nodes: Vec<Node>,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub coord_space: CoordSpace,
    pub total_visited: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct Observation {
    pub shot_id: Option<String>,
    pub context_id: String,
    pub target_generation: u64,
    pub geometry_rev: u64,
    pub captured_at_ms: u64,
    pub geometry: Geometry,
    pub format: Option<Format>,
    pub image_base64: Option<String>,
    pub image_bytes: Option<u32>,
    pub a11y: Option<Tree>,
    pub control_state: ControlState,
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "Map<String, Value>")]
pub struct CuaError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub detail: Option<Value>,
}

impl TryFrom<Map<String, Value>> for CuaError {
    type Error = &'static str;

    fn try_from(mut fields: Map<String, Value>) -> Result<Self, Self::Error> {
        let Some(Value::String(code)) = fields.remove("code") else {
            return Err("expected string error code");
        };
        let Some(Value::String(message)) = fields.remove("message") else {
            return Err("expected string error message");
        };
        // Step errors are flat; v42-cli wraps the same metadata in `details`.
        let mut retryable = fields.remove("retryable");
        let mut detail = fields.remove("detail");
        match fields.remove("details") {
            Some(Value::Object(mut nested))
                if nested.contains_key("retryable") || nested.contains_key("detail") =>
            {
                retryable = retryable.or_else(|| nested.remove("retryable"));
                detail = detail.or_else(|| nested.remove("detail"));
            }
            other => detail = detail.or(other),
        }
        Ok(Self {
            code,
            message,
            retryable: match retryable {
                Some(Value::Bool(flag)) => flag,
                None => false,
                _ => return Err("expected boolean retryable"),
            },
            detail: detail.filter(|value| !value.is_null()),
        })
    }
}

#[derive(Debug, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    NotDispatched,
    Accepted,
    ExecutedWithEvidence,
    Unknown,
}

#[derive(Debug, Deserialize)]
pub struct StepResult {
    pub index: u32,
    pub op: String,
    pub delivery_status: Delivery,
    pub resolved_x: Option<i32>,
    pub resolved_y: Option<i32>,
    pub ref_evidence: Option<RefEvidence>,
    pub error: Option<CuaError>,
}

#[derive(Debug, Deserialize)]
pub struct Receipt {
    pub call_id: String,
    pub context_id: String,
    pub deduplicated: bool,
    pub delivery_status: Delivery,
    pub completed_steps: u32,
    pub total_steps: u32,
    pub first_uncertain_step: Option<u32>,
    pub step_results: Vec<StepResult>,
    pub cleanup_unconfirmed: bool,
    pub revoked_by: Option<String>,
    pub observation: Option<Observation>,
    pub control_state: ControlState,
}

type Request = Map<String, Value>;
fn correlate(req: &Request, key: &str, actual: &str) -> Result<(), String> {
    if actual.is_empty()
        || req
            .get(key)
            .is_some_and(|expected| !expected.is_null() && expected != actual)
    {
        return Err(format!("missing or mismatched {key}"));
    }
    Ok(())
}

impl Observation {
    pub(super) fn parse(req: &Request, data: &Value) -> Result<Self, String> {
        let obs = Self::deserialize(data).map_err(|err| err.to_string())?;
        correlate(req, "context_id", &obs.context_id)?;
        obs.validate()?;
        Ok(obs)
    }

    fn validate(&self) -> Result<(), String> {
        if self.geometry.width == 0 || self.geometry.height == 0 || self.geometry.scale_percent == 0
        {
            return Err("invalid target geometry".into());
        }
        if let Some(tree) = &self.a11y {
            for (i, node) in tree.nodes.iter().enumerate() {
                if node.ref_id.is_empty()
                    || node
                        .parent_index
                        .is_some_and(|p| p as usize == i || p as usize >= tree.nodes.len())
                {
                    return Err(format!("invalid accessibility node {i}"));
                }
            }
        }
        Ok(())
    }
}

impl Receipt {
    pub(super) fn parse(req: &Request, data: &Value) -> Result<Self, String> {
        let receipt = Self::deserialize(data).map_err(|err| err.to_string())?;
        correlate(req, "call_id", &receipt.call_id)?;
        correlate(req, "context_id", &receipt.context_id)?;
        let steps = req
            .get("steps")
            .and_then(Value::as_array)
            .ok_or("missing request steps")?;
        let count = receipt.total_steps;
        let done = receipt.completed_steps;
        let unknown = receipt.first_uncertain_step;
        if steps.len() != count as usize
            || done > count
            || count == 0
            || unknown.is_some_and(|i| i != done || i >= count)
            || match receipt.delivery_status {
                Delivery::NotDispatched => done != 0 || unknown.is_some(),
                Delivery::Accepted | Delivery::ExecutedWithEvidence => {
                    done != count || unknown.is_some()
                }
                Delivery::Unknown => done >= count,
            }
        {
            return Err("contradictory delivery status or step counts".into());
        }
        for (i, result) in receipt.step_results.iter().enumerate() {
            if result.index as usize != i
                || steps.get(i).and_then(|step| step["op"].as_str()) != Some(&result.op)
            {
                return Err(format!("mismatched step result {i}"));
            }
            let accepted = matches!(
                result.delivery_status,
                Delivery::Accepted | Delivery::ExecutedWithEvidence
            );
            if accepted != (result.index < done)
                || (unknown == Some(result.index) && result.delivery_status != Delivery::Unknown)
                || (result.delivery_status == Delivery::Unknown
                    && receipt.delivery_status != Delivery::Unknown)
            {
                return Err(format!("contradictory delivery for step {i}"));
            }
        }
        if receipt.step_results.len() < done as usize {
            return Err("missing completed step results".into());
        }
        if let Some(obs) = &receipt.observation {
            if obs.context_id != receipt.context_id {
                return Err("mismatched observation context".into());
            }
            obs.validate()?;
        }
        Ok(receipt)
    }
}

pub(super) fn validate(op: &str, req: &Request, data: &Value) -> Result<(), String> {
    match op {
        "observe" => Observation::parse(req, data).map(drop),
        "act" => Receipt::parse(req, data).map(drop),
        "control_state" => ControlState::deserialize(data)
            .map(drop)
            .map_err(|err| err.to_string()),
        "handoff" => Handoff::deserialize(data)
            .map(drop)
            .map_err(|err| err.to_string()),
        _ => Ok(()),
    }
}
