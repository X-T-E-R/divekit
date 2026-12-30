//! Four device tool schemas. Hosts compose their own non-device tools.

mod arguments;
mod surface;

pub use arguments::{ToolCoordinates, observe_size};
pub use divekit_core::ActionStep;
use serde_json::{Value, json};
pub use surface::ToolSurface;

/// Generate the 4 pure device tool schemas for the device protocol
/// (3 inline: `dive_targets`, `dive_observe`, `dive_act`; 1 deferred: `dive_windows`).
#[must_use]
pub fn compact_device_four_tool_projection() -> Value {
    Value::Array(vec![
        dive_targets_tool(),
        dive_observe_tool(),
        dive_act_tool(),
        dive_windows_tool(),
    ])
}

/// Measure compact JSON UTF-8 byte length of any composed tool projection.
#[must_use]
pub fn projection_byte_len(projection: &Value) -> usize {
    serde_json::to_string(projection).map_or(0, |s| s.len())
}

fn dive_targets_tool() -> Value {
    json!({
        "schemaVersion": 1,
        "name": "dive_targets",
        "description": "Snapshot, refresh, select, manage device lifecycle (pair/connect/disconnect/reconnect/forget/bind/open_client), or toggle takeover across local displays/windows, Android phones, and remote desktops (uu-device:*, uu:*, pve:*, vnc:*, v42:*).",
        "parameters": {
            "type": "object",
            "additionalProperties": false,
            "required": [],
            "properties": {
                "action": {
                    "type": "string",
                    "enum": [
                        "list",
                        "refresh",
                        "select",
                        "takeover",
                        "pair",
                        "connect",
                        "disconnect",
                        "reconnect",
                        "forget",
                        "bind",
                        "open_client"
                    ],
                    "default": "list",
                    "description": "list returns cached L0 snapshot; refresh probes sources; select sets scope target; lifecycle ops manage device connection."
                },
                "targetId": {
                    "type": "string",
                    "description": "Canonical target key (local:primary, local:monitor-N, local:window:<hwnd>, phone:<serial>, uu-device:<id>, pve:<ssh>:<vmid>, vnc:<host>:<port>, v42:<computer>:desktop)."
                },
                "takeoverActive": {
                    "type": "boolean",
                    "description": "For takeover: true sets agent pause; false releases agent pause (human locks release from Dive Preview)."
                },
                "reason": {
                    "type": "string",
                    "description": "Short reason note recorded with takeover or lifecycle calls."
                },
                "address": {
                    "type": "string",
                    "description": "Endpoint address for wireless pair/connect."
                },
                "sshHost": {
                    "type": "string",
                    "description": "SSH host alias for tunneled VNC routes."
                },
                "credentialRef": {
                    "type": "string",
                    "description": "One-time host-issued reference for transient credentials (never raw secrets)."
                },
                "sessionId": {
                    "type": "string",
                    "description": "Enumerated live window/session instance reference for bind."
                },
                "requestId": {
                    "type": "string",
                    "description": "Caller idempotency call ID for deduplication."
                }
            }
        },
        "accesses": [{ "kind": "all" }],
        "disclosure": "inline"
    })
}

fn dive_observe_tool() -> Value {
    json!({
        "schemaVersion": 1,
        "name": "dive_observe",
        "description": "Capture a single frame, pointer/foreground/power metadata, screenshotId geometry guard, and optional bounded accessibility controls from the selected or specified target.",
        "parameters": {
            "type": "object",
            "additionalProperties": false,
            "required": [],
            "properties": {
                "targetId": {
                    "type": "string",
                    "description": "Optional canonical target key; defaults to selected target."
                },
                "maxWidth": {
                    "type": "integer",
                    "minimum": 0,
                    "default": 1280,
                    "description": "Optional max output width in pixels (0 = native unscaled)."
                },
                "maxHeight": {
                    "type": "integer",
                    "minimum": 0,
                    "default": 900,
                    "description": "Optional max output height in pixels (0 = native unscaled)."
                },
                "zoom": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["x", "y", "width", "height"],
                    "properties": {
                        "x": { "type": "number" },
                        "y": { "type": "number" },
                        "width": { "type": "number" },
                        "height": { "type": "number" }
                    }
                },
                "coordinateMode": {
                    "type": "string",
                    "enum": ["normalized_1000", "normalized_01", "target_pixels", "image_pixels"],
                    "default": "normalized_1000"
                },
                "overlay": {
                    "type": "string",
                    "enum": ["none", "grid", "som"],
                    "default": "none"
                },
                "includeAccessibility": {
                    "type": "boolean",
                    "default": false,
                    "description": "Explicitly request bounded accessibility nodes (never enabled implicitly; forbidden on Tier S vision-only targets)."
                },
                "format": {
                    "type": "string",
                    "enum": ["png", "jpeg"]
                },
                "quality": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 100
                },
                "maxAccessibilityNodes": {
                    "type": "integer",
                    "minimum": 0
                },
                "maxAccessibilityDepth": {
                    "type": "integer",
                    "minimum": 0
                }
            }
        },
        "accesses": [{ "kind": "all" }],
        "concurrencySafe": true,
        "disclosure": "inline"
    })
}

fn dive_act_action_item_schema() -> Value {
    let kinds = [
        "click",
        "move",
        "mouse_down",
        "mouse_up",
        "drag",
        "scroll",
        "type",
        "key",
        "hold_key",
        "wait",
        "clipboard_get",
        "clipboard_set",
        "long_press",
        "wake",
        "sleep",
        "ime",
        "launch",
        "open_url",
        "shell",
        "rotate",
        "shade",
        "appearance",
    ];
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["kind"],
        "properties": {
            "kind": { "type": "string", "enum": kinds },
            "x": { "type": "number" },
            "y": { "type": "number" },
            "startX": { "type": "number" },
            "startY": { "type": "number" },
            "endX": { "type": "number" },
            "endY": { "type": "number" },
            "box": {
                "type": "array",
                "items": { "type": "number" },
                "minItems": 4,
                "maxItems": 4,
                "description": "[x, y, width, height] in coordinateMode."
            },
            "button": { "type": "string", "enum": ["left", "right", "middle"] },
            "count": { "type": "integer", "minimum": 0 },
            "modifiers": { "type": "array", "items": { "type": "string" } },
            "deltaX": { "type": "number" },
            "deltaY": { "type": "number" },
            "text": { "type": "string" },
            "submit": { "type": "boolean" },
            "mode": { "type": "string", "enum": ["auto", "unicode", "clipboard"] },
            "key": { "type": "string" },
            "keys": { "type": "array", "items": { "type": "string" } },
            "value": { "type": "string" },
            "argv": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
            "root": { "type": "boolean" },
            "raw": { "type": "boolean" },
            "durationMs": { "type": "integer", "minimum": 0 },
            "label": { "type": "string" }
        }
    })
}

fn dive_act_tool() -> Value {
    let action_item = dive_act_action_item_schema();
    let max_steps = divekit_core::MAX_ACTION_BATCH_STEPS;
    json!({
        "schemaVersion": 1,
        "name": "dive_act",
        "description": format!("Execute 1..{max_steps} ordered deterministic micro-actions on one bound device target under physical input-domain arbitration, geometry guard, and optional post-action observation."),
        "parameters": {
            "type": "object",
            "additionalProperties": false,
            "required": ["actions"],
            "properties": {
                "targetId": { "type": "string" },
                "requestId": {
                    "type": "string",
                    "description": "Caller idempotency call ID; prevents replay of unknown/executed writes."
                },
                "coordinateMode": {
                    "type": "string",
                    "enum": ["normalized_1000", "normalized_01", "target_pixels", "image_pixels"],
                    "default": "normalized_1000"
                },
                "zoomRelative": {
                    "type": "boolean",
                    "default": false
                },
                "screenshotId": {
                    "anyOf": [{ "type": "string" }, { "type": "integer" }]
                },
                "observationId": {
                    "anyOf": [{ "type": "integer" }, { "type": "string" }]
                },
                "actions": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": max_steps,
                    "items": action_item
                },
                "observeAfter": {
                    "type": "boolean",
                    "default": true
                },
                "settleMs": {
                    "type": "integer",
                    "minimum": 0
                },
                "overrideHumanTakeover": {
                    "type": "boolean",
                    "description": "When explicitly true, may reclaim soft phone touch takeover; never overrides manual locks or emergency stop."
                }
            }
        },
        "accesses": [{ "kind": "all" }],
        "disclosure": "inline"
    })
}

fn dive_windows_tool() -> Value {
    json!({
        "schemaVersion": 1,
        "name": "dive_windows",
        "description": "List visible desktop windows or focus/restore/rescue a specific local, UU, or V42 desktop window.",
        "parameters": {
            "type": "object",
            "additionalProperties": false,
            "required": [],
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["list", "focus", "restore", "rescue"],
                    "default": "list"
                },
                "targetId": { "type": "string" },
                "hwnd": { "type": "string" },
                "windowId": { "type": "string" },
                "query": { "type": "string" },
                "pinTarget": { "type": "boolean", "default": false }
            }
        },
        "accesses": [{ "kind": "all" }],
        "disclosure": "deferred"
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_four_tools_remove_3840_clamp_and_stay_compact() {
        let tools = compact_device_four_tool_projection();
        let arr = tools.as_array().expect("tools array");
        assert_eq!(arr.len(), 4);
        let observe = &arr[1];
        assert_eq!(observe["name"], "dive_observe");
        assert!(
            observe["parameters"]["properties"]["maxWidth"]
                .get("maximum")
                .is_none()
        );
        assert_eq!(
            observe["parameters"]["properties"]["maxWidth"]["minimum"],
            0
        );
    }
}
