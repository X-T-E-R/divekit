use crate::{dive_act_tool, dive_observe_tool, dive_targets_tool, dive_windows_tool};
use divekit_core::CapabilityState;
use serde_json::{Value, json};

/// Host-negotiated subset for one real target. The prefix is literal, e.g.
/// `"desk_"` or `""`. Empty action/window lists suppress the corresponding tool.
#[derive(Default, Clone, Copy)]
pub struct ToolSurface<'a> {
    pub prefix: &'a str,
    pub actions: &'a [&'a str],
    pub lifecycle: &'a [&'a str],
    pub windows: &'a [&'a str],
}

impl ToolSurface<'_> {
    /// Embedded calls have no wire step limit. Device hosts pass their protocol limit.
    pub fn project(&self, key: &str, caps: &CapabilityState, max_steps: Option<usize>) -> Value {
        let usable = |name: &str| {
            caps.usable.iter().any(|c| c == name) && !caps.blocked_by.contains_key(name)
        };
        let mut tools = Vec::new();
        let mut push = |mut tool: Value, name: &str| {
            tool["name"] = json!(format!("{}{name}", self.prefix));
            tool["parameters"]["properties"]["targetId"] = json!({"type": "string", "enum": [key]});
            tools.push(tool);
        };
        let mut targets = dive_targets_tool();
        targets["description"] =
            json!("Inspect the attached target and its available lifecycle operations.");
        let props = &mut targets["parameters"]["properties"];
        let ops = &mut props["action"]["enum"];
        ops.as_array_mut()
            .unwrap()
            .retain(|op| op == "list" || op.as_str().is_some_and(|s| self.lifecycle.contains(&s)));
        props["action"]
            .as_object_mut()
            .unwrap()
            .remove("description");
        let connects = self
            .lifecycle
            .iter()
            .any(|op| matches!(*op, "connect" | "pair" | "reconnect"));
        props
            .as_object_mut()
            .unwrap()
            .retain(|name, _| match name.as_str() {
                "takeoverActive" => self.lifecycle.contains(&"takeover"),
                "address" | "sshHost" | "credentialRef" => connects,
                "sessionId" => self.lifecycle.contains(&"bind"),
                "requestId" | "reason" => !self.lifecycle.is_empty(),
                _ => true,
            });
        push(targets, "targets");
        if usable("observe") {
            let mut observe = dive_observe_tool();
            observe["description"] = json!("Capture a frame and its geometry guard.");
            let props = observe["parameters"]["properties"].as_object_mut().unwrap();
            if !usable("accessibility") {
                for name in [
                    "includeAccessibility",
                    "maxAccessibilityNodes",
                    "maxAccessibilityDepth",
                ] {
                    props.remove(name);
                }
            }
            if !usable("overlay") {
                props.remove("overlay");
            }
            push(observe, "observe");
        }
        if (usable("input") || usable("act"))
            && !caps.blocked_by.contains_key("input")
            && !caps.blocked_by.contains_key("act")
        {
            let mut act = dive_act_tool();
            let actions = &mut act["parameters"]["properties"]["actions"];
            let kinds = actions["items"]["properties"]["kind"]["enum"]
                .as_array_mut()
                .unwrap();
            kinds.retain(|kind| {
                kind.as_str()
                    .is_some_and(|s| self.actions.contains(&s) && (s != "shell" || usable("shell")))
            });
            if !kinds.is_empty() {
                if let Some(limit) = max_steps {
                    actions["maxItems"] = json!(limit);
                } else {
                    actions.as_object_mut().unwrap().remove("maxItems");
                }
                act["description"] = json!("Execute ordered input actions on the bound target.");
                if !usable("observe") {
                    let props = act["parameters"]["properties"].as_object_mut().unwrap();
                    for name in [
                        "observeAfter",
                        "settleMs",
                        "screenshotId",
                        "observationId",
                        "zoomRelative",
                    ] {
                        props.remove(name);
                    }
                    props["coordinateMode"]["enum"] =
                        json!(["normalized_1000", "normalized_01", "target_pixels"]);
                }
                push(act, "act");
            }
        }
        if usable("windows") {
            let mut windows = dive_windows_tool();
            windows["description"] = json!("Inspect or manage windows on the attached target.");
            let action = &mut windows["parameters"]["properties"]["action"];
            let ops = action["enum"].as_array_mut().unwrap();
            ops.retain(|op| op.as_str().is_some_and(|op| self.windows.contains(&op)));
            if !ops.is_empty() {
                if !self.windows.contains(&"list") {
                    action.as_object_mut().unwrap().remove("default");
                    windows["parameters"]["required"] = json!(["action"]);
                }
                push(windows, "windows");
            }
        }
        Value::Array(tools)
    }
}
